package chunkstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// NamedCreateOutcome is the first word of a named create's answer.
type NamedCreateOutcome string

const (
	// NamedCreated: this call's exclusive create of the record was accepted.
	NamedCreated NamedCreateOutcome = "CREATED"
	// NamedExists: a record of another id is there with the birth this call
	// asked for. It is not claimed to be this caller's, nor to be empty.
	NamedExists NamedCreateOutcome = "EXISTS"
	// NamedConflict: a record is there with another birth.
	NamedConflict NamedCreateOutcome = "CONFLICT"
)

// NamedCreateResult reports the record at the name after a create: this
// call's, or the one found there.
type NamedCreateResult struct {
	Outcome  NamedCreateOutcome
	Ref      VolumeRef
	State    string
	Geometry layout.Geometry
	Gen      uint64
}

var (
	// ErrNamedConflict: the name holds a volume of another birth (another
	// geometry, or born of something this create did not ask for).
	ErrNamedConflict = fmt.Errorf("%w: the name holds a named volume of another birth", layout.ErrGeometryMismatch)
	// ErrNamedDeleted: the name's record is Deleting or Deleted.
	ErrNamedDeleted = fmt.Errorf("%w: the named volume is being deleted or is deleted; this create does not create the name again", layout.ErrVolumeDeleting)
)

// newNamedID draws a named volume's id. Tests replace it.
var newNamedID = layout.NewVolumeID

// CreateNamed creates the named volume name with geometry g: ONE exclusive
// create of its record at names/<name> (layout.NamedBirth, with a fresh id),
// and nothing else. No volume object is written and no master is asked.
//
// When the name is taken, nothing is written and the record there answers.
// A record showing the id THIS call drew is this call's create (its accept was
// reported as a refusal by a resent request, or its reply was lost and the
// record was read): NamedCreated. Otherwise, state
// first: Deleting or Deleted is ErrNamedDeleted whatever its birth; then THE
// WHOLE BIRTH this call asked for is compared with the record's, as bytes
// (today the geometry; whatever the birth carries later is compared with it):
// equal is NamedExists, anything else NamedConflict with ErrNamedConflict, the
// result carrying the existing geometry. A rerun no longer knows the id its
// first run drew, so it answers NamedExists for it and never claims the volume.
// The store is asked first whether it syncs the record: without a clear yes
// no answer is given, NamedExists neither (RecordSync).
func (c *BCatalog) CreateNamed(ctx context.Context, name string, g layout.Geometry) (NamedCreateResult, error) {
	entry, err := layout.NamedRecordEntry(name)
	if err != nil {
		return NamedCreateResult{}, err
	}
	if err := c.newRecordSyncs(ctx, entry); err != nil {
		return NamedCreateResult{}, err
	}
	id, err := newNamedID()
	if err != nil {
		return NamedCreateResult{}, err
	}
	h, err := layout.NamedBirth(id, g)
	if err != nil {
		return NamedCreateResult{}, err
	}
	return c.createNamedRecord(ctx, name, entry, h, VolumeRef{Name: name, ID: id, named: true, geo: g})
}

// newRecordSyncs asks the store whether it syncs the record that a create or a
// start from an image is about to make at names/<entry>.
func (c *BCatalog) newRecordSyncs(ctx context.Context, entry string) error {
	return recordSync(ctx, c.f, path.Join(c.base, layout.NamedRecordDir, entry))
}

// createNamedRecord is THE exclusive create of a named volume's first record
// h (a plain create's, or a start from an image's) at names/<name>, and the
// answer when the name is taken or the create's reply is lost: the record
// there answers (see CreateNamed). ref is the volume this call would create.
func (c *BCatalog) createNamedRecord(ctx context.Context, name, entry string, h layout.Head, ref VolumeRef) (NamedCreateResult, error) {
	id, g, base := ref.ID, ref.geo, ref.base // what this call asks for (ref is reused below for the record read back)
	raw, err := h.Encode()
	if err != nil {
		return NamedCreateResult{}, err
	}
	started := time.Now()
	e := layoutEntry(entry, raw)
	e.Extended = map[string][]byte{layoutKind: []byte("head"), layoutGen: []byte("1"), layoutVolume: []byte(id.String())}
	err = c.f.CreateEntry(ctx, path.Join(c.base, layout.NamedRecordDir), e, true)
	if err == nil {
		if s, serr := c.Store(ref); serr == nil {
			s.headWrites.record(layout.CauseCreate)
			s.logHeadWrite(ctx, 0, h, layout.CauseCreate, started)
		}
		return NamedCreateResult{Outcome: NamedCreated, Ref: ref, State: h.State, Geometry: g, Gen: 1}, nil
	}
	// The name is taken, or the create's answer is unknown (its reply was
	// lost): either way the record answers. An unknown create whose record is
	// not there did not land (a record is never removed): its error stands.
	createErr := err
	ref, got, err := c.OpenNamed(ctx, name)
	if err != nil {
		if !errors.Is(createErr, ErrExists) {
			return NamedCreateResult{}, fmt.Errorf("named create of %q: outcome unknown (%w); reading the record: %w", name, createErr, err)
		}
		return NamedCreateResult{}, err
	}
	// THIS CALL's CREATE WAS SENT: a record read back that carries the id
	// this call DREW is its own create (the reply was lost). Said here only,
	// after the send; a record found BEFORE any send is never one's own. A
	// start from an image computes its id: another try has the same one, so
	// for it the record answers like any other's.
	if base.IsZero() && ref.ID == id {
		return NamedCreateResult{Outcome: NamedCreated, Ref: ref, State: got.State, Geometry: ref.geo, Gen: got.Gen}, nil
	}
	return namedRecordAnswer(name, g, base, ref, got)
}

// namedRecordAnswer is THE ONE CLASSIFICATION OF A TAKEN NAME: the answer of a
// create (a plain one: base is zero; or a start from the image base) by
// ANOTHER's record found at its name, ref and got as a cold open read them.
// It is used at every door where a create meets a taken name: a start's read
// of its target before any send, and the readback after an exclusive create
// that did not land (a plain create's and a start's alike). The same record
// gets the same answer at each. It never says CREATED (that is said only
// after this call's own send, by the id it drew):
//
//	Deleting, Deleted          refused: the record is kept
//	Published                  refused: an image is not a volume to attach
//	another birth              CONFLICT
//	the same birth             EXISTS (the record is Live or Detached)
//
// EXISTS says that a volume of the asked birth is at the name. It is never
// said of an image or of a volume being deleted, which no start can open.
// For a LIVE record EXISTS IS NOT PERMISSION TO ATTACH: that volume has its
// holder, and a start of it is decided by the record at the start.
//
// Nothing is read or written here.
func namedRecordAnswer(name string, g layout.Geometry, base layout.VolumeID, ref VolumeRef, got layout.Head) (NamedCreateResult, error) {
	res := NamedCreateResult{Ref: ref, State: got.State, Geometry: ref.geo, Gen: got.Gen}
	// Every refusal shows the record: its state, id and generation.
	switch {
	case got.State == layout.StateDeleting || got.State == layout.StateDeleted:
		return res, fmt.Errorf("%w: %q exists (%s): its record is kept; the record is at (id %s, generation %d), state %s", ErrNamedDeleted, name, got.State, ref.ID, got.Gen, got.State)
	case got.State == layout.StatePublished:
		return res, fmt.Errorf("%w: the name %q holds a published image, which is not a volume to attach; the record is at (id %s, generation %d), state %s", layout.ErrPublished, name, ref.ID, got.Gen, got.State)
	}
	asked, err := layout.NamedBirthDoc(g, base)
	if err != nil {
		return res, err
	}
	there, err := birthBytes(got)
	if err != nil {
		return res, err
	}
	if !bytes.Equal(asked, there) {
		res.Outcome = NamedConflict
		return res, fmt.Errorf("%w: %q has %s, asked %s", ErrNamedConflict, name, there, asked)
	}
	res.Outcome = NamedExists
	return res, nil
}

// birthBytes is a record's birth as it is persisted: the whole of it, so a
// comparison of two births covers every field the birth carries.
func birthBytes(h layout.Head) ([]byte, error) {
	raw, err := h.Encode()
	if err != nil {
		return nil, err
	}
	var doc struct {
		Birth json.RawMessage `json:"birth"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	return doc.Birth, nil
}
