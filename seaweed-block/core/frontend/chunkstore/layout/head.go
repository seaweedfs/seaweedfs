package layout

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"unicode/utf8"
)

// HEAD is the one mutable entry of a volume: who holds it (epoch, holder),
// the open transaction (activity), the current image and the named
// snapshots. Every change to it is one conditional update on its
// generation; nothing else is atomic.

// Activity kinds: no transaction, a snapshot session, a cleaning session.
const (
	ActIdle  = "idle"
	ActSnap  = "snap"
	ActClean = "clean"
)

// MaxSnapshots bounds the named snapshots one HEAD holds.
const MaxSnapshots = 10

// Activity is HEAD's open transaction. Session names it; a session id is
// never reused.
type Activity struct {
	Kind    string `json:"kind"`
	Session string `json:"session,omitempty"`
}

// Dependent is a restore target that still names a snapshot's chunks: the
// target volume's name and id, and the root it was made from. A volume
// created again under the target's name, or a snapshot name reused for
// another root, matches no dependent.
type Dependent struct {
	Target   string
	TargetID VolumeID
	Root     RootName
}

// Snapshot is one named snapshot: its root, the position of the commit
// that named it (the cut LSN of its image), and the restore targets that
// still name its chunks, ordered by target id.
type Snapshot struct {
	Root     RootName
	Position uint64
	// Gen identifies this incarnation of the name: its publishing HEAD
	// generation, immutable after publication. Zero means legacy, not yet
	// stamped by a v1.1 writer; it is never a valid delete target.
	Gen        uint64
	Meta       SnapshotMeta
	Dependents []Dependent
	// ManifestBytes is the size of the snapshot's manifest (its root and
	// every segment the root names), written once by the commit that named
	// it. nil: unknown (a snapshot named before the field, or by a commit
	// that did not know the size); never reported as 0.
	ManifestBytes *uint64
}

// The retention classes of a snapshot.
const (
	ClassSemantic  = "semantic"
	ClassPinned    = "pinned"
	ClassScheduled = "scheduled"
)

// The bounds that keep HEAD inline at its snapshot cap: a snapshot's
// name, its labels, and its dependents.
const (
	MaxSnapshotNameBytes = 64
	MaxSnapshotLabels    = 4
	MaxLabelKeyBytes     = 24
	MaxLabelValueBytes   = 32
	MaxDependents        = 4
	// MaxDependentsPerHead bounds the dependents of all snapshots together.
	MaxDependentsPerHead = 16
	// MaxHeadBytes is the inline limit: Encode refuses a larger HEAD, so a
	// bound missed elsewhere fails the write, never stores it.
	MaxHeadBytes = 64 << 10
)

// ErrHeadTooLarge: an encoded HEAD above MaxHeadBytes.
var ErrHeadTooLarge = errors.New("layout: HEAD above its inline limit")

// SnapshotMeta is what retention decides from: written once by the commit
// that creates the name. The times are wall clock and decide policy only;
// reachability, dependents and removal never read them.
// SnapshotOperationBinding ties a retained operation instance to the exact
// publication. Owner is checked at publication; Instance survives readmission.
type SnapshotOperationBinding struct {
	ID          string `json:"id"`
	Instance    string `json:"instance"`
	Owner       string `json:"owner"`
	Sequence    uint64 `json:"sequence"`
	Fingerprint string `json:"fingerprint"`
	Generation  uint64 `json:"generation"`
	Epoch       uint64 `json:"epoch"`
}

type SnapshotMeta struct {
	Operation *SnapshotOperationBinding
	CreatedNs int64
	Class     string // "", ClassSemantic, ClassPinned or ClassScheduled
	ExpiresNs int64  // pinned until then, when set
	Labels    map[string]string
}

// PinnedAt reports whether the snapshot is an explicit keep at nowNs: class
// pinned, or an expiry not yet passed. An automatic delete refuses it.
func (m SnapshotMeta) PinnedAt(nowNs int64) bool {
	return m.Class == ClassPinned || m.ExpiresNs > 0 && nowNs < m.ExpiresNs
}

// CheckSnapshot refuses a snapshot name or facts the commit would refuse
// (ErrMalformed): the name's bounds and encoding, the class, the times and
// the labels. Callers check before the commit, so a refusal there is never
// confused with a malformed manifest.
func CheckSnapshot(name string, meta SnapshotMeta) error {
	if name == "" {
		return fmt.Errorf("%w: unnamed snapshot", ErrMalformed)
	}
	if err := validName("snapshot", name); err != nil {
		return err
	}
	if len(name) > MaxSnapshotNameBytes {
		return fmt.Errorf("%w: snapshot name %q is %d bytes, at most %d", ErrMalformed, name, len(name), MaxSnapshotNameBytes)
	}
	return meta.check(name)
}

func (m SnapshotMeta) check(name string) error {
	switch m.Class {
	case "", ClassSemantic, ClassPinned, ClassScheduled:
	default:
		return fmt.Errorf("%w: snapshot %q class %q", ErrMalformed, name, m.Class)
	}
	if m.Operation != nil {
		b := m.Operation
		owner, err := ParseVolumeID(b.Owner)
		if err != nil || owner.IsZero() {
			return fmt.Errorf("%w: invalid operation owner", ErrMalformed)
		}
		instance, err := ParseVolumeID(b.Instance)
		if err != nil || instance.IsZero() || b.ID == "" || len(b.ID) > 128 {
			return fmt.Errorf("%w: invalid operation binding", ErrMalformed)
		}
		fingerprint, err := hex.DecodeString(b.Fingerprint)
		if err != nil || len(fingerprint) != 32 || b.Sequence == 0 {
			return fmt.Errorf("%w: invalid operation sequence or fingerprint", ErrMalformed)
		}
	}
	if m.CreatedNs < 0 || m.ExpiresNs < 0 {
		return fmt.Errorf("%w: snapshot %q has a negative time", ErrMalformed, name)
	}
	if len(m.Labels) > MaxSnapshotLabels {
		return fmt.Errorf("%w: snapshot %q has %d labels, at most %d", ErrMalformed, name, len(m.Labels), MaxSnapshotLabels)
	}
	for k, v := range m.Labels {
		if k == "" || len(k) > MaxLabelKeyBytes || len(v) > MaxLabelValueBytes {
			return fmt.Errorf("%w: snapshot %q label %q: keys 1-%d bytes, values at most %d", ErrMalformed, name, k, MaxLabelKeyBytes, MaxLabelValueBytes)
		}
		if err := validName("label", k); err != nil {
			return err
		}
		if err := validName("label", v); err != nil {
			return err
		}
	}
	return nil
}

// Head is the decoded HEAD. Gen is the generation the store holds it at;
// it is not part of the encoding. VolumeID is the volume's id (its VOLUME
// record's); ClaimID is the id the current holder's claim wrote, which
// with the epoch identifies the holder's local data (the holder's name
// repeats across restarts and same-host moves).
//
// A named record (read from NamedRecordDir) carries its birth: the geometry
// the create wrote with its id, changed by no later write. The record's
// geometry at birth is the size at create; an image or a snapshot with no size
// means that size. A later format level may add a size to an image.
type Head struct {
	// List is the single admitted list continuation. A producer must finish
	// or settle it before publishing another; HEAD stays bounded.
	List *ListCursor `json:",omitempty"`
	// Lists reserves three further ProducerSeam slots. This binary preserves
	// them but never publishes or consumes them. Empty is omitted on write.
	Lists []ListCursor `json:",omitempty"`

	Gen       uint64
	VolumeID  VolumeID
	Epoch     uint64
	Holder    string
	ClaimID   string
	Activity  Activity
	Current   *RootName // nil: no image committed yet
	Position  uint64
	Snapshots map[string]Snapshot
	State     string // StateLive, StateDetached, StateDeleting or StateDeleted
	// CurrentBytes is the manifest size of Current (its root and every
	// segment it names), kept by each commit (nil: unknown). A commit by
	// change updates it from the objects it replaces, with no lookups.
	CurrentBytes *uint64
	// Version is HEAD's format version: 0 (absent in the bytes) is the v1.0
	// format, decoded strictly; HeadVersion1 is v1.1, whose own fields are
	// all v1.1 fields explicitly. Ext carries only later additive facts. A writer keeps the version and Ext it read.
	Version int
	// Ext is a v1.1 HEAD's extension object, kept as raw bytes and written
	// back verbatim (the ext contract: only additive facts that a writer
	// keeping them verbatim while it changes the known fields cannot make
	// wrong; anything an older writer could break bumps Version instead).
	// Omitted when empty in Head's own JSON (status and CLI output), so a
	// HEAD without ext reads back without one, never as the bytes null.
	Ext json.RawMessage `json:",omitempty"`
	// birth is a named record's birth as read, written back verbatim; nil on
	// an unnamed record. Only NamedBirth sets it.
	birth json.RawMessage
	// endpoint is a named record's serving addresses (zero: none). Only an
	// opening write (Claim, Restart) sets it; a detach and a publish clear
	// it; nothing decides from it (runTransition guards it).
	endpoint Endpoint
	// history is a named record's history number h (0 at birth). No
	// transition changes it (runTransition guards it) but the operator's
	// restore, its one writer, which adds one (recover_at.go).
	history uint64
}

// Endpoint is the holder's addresses in a named record: the data address a
// guest connects to and the control address a command asks. An address,
// never authority: a stale one is refused by identity at the target.
type Endpoint struct {
	Data    string `json:"data"`
	Control string `json:"control"`
}

// Endpoint returns the serving addresses (zero: none).
func (h Head) Endpoint() Endpoint { return h.endpoint }

// History returns the history number h; a caller recognises a history by
// (VolumeID, h).
func (h Head) History() uint64 { return h.history }

// ErrEndpointChanged refuses a write other than an opening one that changes
// the endpoint (a detach and a publish may clear it).
var ErrEndpointChanged = fmt.Errorf("%w: a record write changes its endpoint", ErrMalformed)

// ErrHistoryChanged refuses a write that changes the history number.
var ErrHistoryChanged = fmt.Errorf("%w: a record write changes its history number", ErrMalformed)

func (e Endpoint) check() error {
	if e == (Endpoint{}) {
		return nil
	}
	for _, a := range []string{e.Data, e.Control} {
		if _, _, err := net.SplitHostPort(a); err != nil || a == "" {
			return fmt.Errorf("%w: endpoint address %q", ErrMalformed, a)
		}
	}
	return nil
}

// birthDoc is a named record's birth: the geometry its create wrote and, for
// a volume started from a published image, that image's id (absent for a
// plain create).
type birthDoc struct {
	SizeBytes  uint64 `json:"size_bytes"`
	BlockSize  uint32 `json:"block_size"`
	ChunkBytes uint64 `json:"chunk_bytes"`
	Base       string `json:"base,omitempty"`
}

// NamedIdentity is what opening a named record fixes: its id and its birth.
// Base is the zero id for a plain create.
type NamedIdentity struct {
	ID       VolumeID
	Geometry Geometry
	Base     VolumeID
}

// ErrPublished refuses any change of a published record: nothing leaves
// Published.
var ErrPublished = errors.New("layout: the record is published; no write changes it")

// ErrStalePublish refuses a publish of a record that changed since the
// command read it (a claim and a detach landed in between).
var ErrStalePublish = errors.New("layout: the record changed since the publish read it")

// ErrBirthChanged refuses a record write that changes, drops or adds the
// birth: no transition may express a change of it.
var ErrBirthChanged = fmt.Errorf("%w: a record write changes its birth", ErrMalformed)

// parseBirth decodes a birth strictly: known fields, canonical bytes, a
// valid geometry.
func parseBirth(b json.RawMessage) (Geometry, VolumeID, error) {
	var d birthDoc
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil {
		return Geometry{}, VolumeID{}, fmt.Errorf("%w: birth: %v", ErrMalformed, err)
	}
	g := Geometry{SizeBytes: d.SizeBytes, BlockSize: d.BlockSize, ChunkBytes: d.ChunkBytes}
	if again, err := json.Marshal(d); err != nil || !bytes.Equal(again, b) {
		return Geometry{}, VolumeID{}, fmt.Errorf("%w: birth bytes are not canonical", ErrMalformed)
	}
	var base VolumeID
	if d.Base != "" {
		var err error
		if base, err = ParseVolumeID(d.Base); err != nil {
			return Geometry{}, VolumeID{}, fmt.Errorf("birth base: %w", err)
		}
	}
	return g, base, g.Check()
}

// EmptyRoot is the canonical empty root: the name of the empty image's root
// bytes, with no object behind it. A named volume's first record names it as
// its image. Reader.Open derives it, and only there: nothing writes or
// fetches it. Its content is fixed by its hash, so the derivation is exact.
var EmptyRoot = func() RootName {
	b, err := Root{}.Encode()
	if err != nil {
		panic(err)
	}
	return RootName{Hash: Sum(b)}
}()

// NamedBirth is a named volume's first record, exactly as the create writes
// it: unclaimed, Detached with the canonical empty root as its image (so a
// delete or a first claim needs no earlier write), version 1, with its birth.
// Nothing else builds a birth, and nothing patches this record afterwards.
func NamedBirth(id VolumeID, g Geometry) (Head, error) {
	return NamedBirthFrom(id, g, VolumeID{})
}

// NamedBirthFrom is NamedBirth for a volume started from the published image
// base (the zero id: a plain create), on the canonical empty root. The base
// is written here only and never changes.
func NamedBirthFrom(id VolumeID, g Geometry, base VolumeID) (Head, error) {
	// Its manifest size is the encoded empty root's (no segment): the
	// field is the encoded size (CurrentBytes), so every later delta is
	// exact. Nothing is stored for it.
	rb, err := Root{}.Encode()
	if err != nil {
		return Head{}, err
	}
	return namedBirth(id, g, base, EmptyRoot, 0, uint64(len(rb)))
}

// NamedBirthOfImage is the first record of a volume STARTED FROM THE
// PUBLISHED IMAGE base: its birth carries the image's id and geometry, and
// its image is root, the root the start wrote UNDER THE NEW ID (an object,
// named by the start's generation), at the image's position; rootBytes is
// the encoded size of that root and its segments. Everything else is a plain
// create's record: Detached, idle, unclaimed, version 1.
func NamedBirthOfImage(id VolumeID, g Geometry, base VolumeID, root RootName, position, rootBytes uint64) (Head, error) {
	if base.IsZero() {
		return Head{}, fmt.Errorf("%w: a volume started from an image names the image's id", ErrMalformed)
	}
	if root.SessionGen == 0 { // the derived empty root has none: an image's start always names an object
		return Head{}, fmt.Errorf("%w: a volume started from an image names a root written under its own id, not %s", ErrMalformed, root)
	}
	return namedBirth(id, g, base, root, position, rootBytes)
}

// NamedBirthDoc is a named volume's birth as it is persisted: the geometry
// and, for a volume started from an image, the image's id (the zero id: a
// plain create). The one builder of these bytes: a record's birth is compared
// with what a create asks for by comparing them whole.
func NamedBirthDoc(g Geometry, base VolumeID) ([]byte, error) {
	if err := g.Check(); err != nil {
		return nil, err
	}
	d := birthDoc{SizeBytes: g.SizeBytes, BlockSize: g.BlockSize, ChunkBytes: g.ChunkBytes}
	if !base.IsZero() {
		d.Base = base.String()
	}
	return json.Marshal(d)
}

// namedBirth builds every named volume's first record. Nothing else builds a
// birth, and nothing patches this record afterwards.
func namedBirth(id VolumeID, g Geometry, base VolumeID, root RootName, position, rootBytes uint64) (Head, error) {
	b, err := NamedBirthDoc(g, base)
	if err != nil {
		return Head{}, err
	}
	h := Unclaimed(id, &root)
	h.State, h.Version, h.birth, h.CurrentBytes, h.Position = StateDetached, HeadVersion1, b, &rootBytes, position
	return h, h.check()
}

// CarriesBirth reports whether the record carries a birth: the test the
// decoders make (DecodeHead refuses one outside the named directory,
// DecodeNamedHead requires one). A record that carries a birth is named; one
// that does not is a master-leased volume's. Unlike Birth's second result, it
// is true for a named record whose birth does not parse.
func (h Head) CarriesBirth() bool { return h.birth != nil }

// Birth returns a named record's birth geometry; false on an unnamed one.
func (h Head) Birth() (Geometry, bool) {
	if h.birth == nil {
		return Geometry{}, false
	}
	g, _, err := parseBirth(h.birth)
	return g, err == nil
}

// BirthBase returns the published image a named volume was started from;
// false on an unnamed record or a plain create.
func (h Head) BirthBase() (VolumeID, bool) {
	if h.birth == nil {
		return VolumeID{}, false
	}
	_, base, err := parseBirth(h.birth)
	return base, err == nil && !base.IsZero()
}

// HeadVersion1 is the v1.1 HEAD format; MaxHeadVersion the newest this
// binary reads.
const (
	HeadVersion1   = 1
	MaxHeadVersion = HeadVersion1
)

// ErrHeadNewerVersion refuses a HEAD written by a newer format version: a
// binary too old to read it, not damage. It wraps ErrMalformed, so every
// caller that refuses a malformed HEAD for good (Start among them) refuses
// this one the same way; its text names the cure.
var ErrHeadNewerVersion = fmt.Errorf("%w: HEAD written by a newer version: use a newer binary", ErrMalformed)

type headDoc struct {
	Version      int                `json:"version,omitempty"`
	VolumeID     string             `json:"volume_id"`
	Epoch        uint64             `json:"epoch"`
	Holder       string             `json:"holder"`
	ClaimID      string             `json:"claim_id,omitempty"`
	Activity     Activity           `json:"activity"`
	Current      string             `json:"current,omitempty"`
	Position     uint64             `json:"position"`
	Snapshots    map[string]snapDoc `json:"snapshots,omitempty"`
	State        string             `json:"state,omitempty"`
	CurrentBytes *uint64            `json:"current_bytes,omitempty"`
	List         *ListCursor        `json:"list,omitempty"`
	Lists        []ListCursor       `json:"lists,omitempty"`
	Ext          json.RawMessage    `json:"ext,omitempty"`
	Birth        json.RawMessage    `json:"birth,omitempty"`
	Endpoint     *Endpoint          `json:"endpoint,omitempty"`
	History      uint64             `json:"history,omitempty"`
}

type snapDoc struct {
	Operation     *SnapshotOperationBinding `json:"operation,omitempty"`
	Root          string                    `json:"root"`
	Position      uint64                    `json:"position,omitempty"`
	Gen           *uint64                   `json:"gen,omitempty"`
	CreatedNs     int64                     `json:"created_ns,omitempty"`
	Class         string                    `json:"class,omitempty"`
	ExpiresNs     int64                     `json:"expires_ns,omitempty"`
	Labels        map[string]string         `json:"labels,omitempty"`
	Dependents    []depDoc                  `json:"dependents,omitempty"`
	ManifestBytes *uint64                   `json:"manifest_bytes,omitempty"`
}

type depDoc struct {
	Target   string `json:"target"`
	TargetID string `json:"target_id"`
	Root     string `json:"root"`
}

// validName refuses a string the JSON encoding would not keep byte for
// byte: invalid UTF-8 is written as an escaped U+FFFD, which DecodeHead's
// canonical check then refuses.
func validName(field, v string) error {
	if !utf8.ValidString(v) {
		return fmt.Errorf("%w: %s %q is not valid UTF-8", ErrMalformed, field, v)
	}
	return nil
}

// checkExt refuses an ext that is not a JSON object in its canonical bytes
// (what Encode writes: compact, HTML-escaped), or one on a v1.0 HEAD. Ext
// is carried as raw bytes and written back unchanged, so only canonical
// bytes round-trip byte for byte.
func checkExt(version int, ext json.RawMessage) error {
	if ext == nil {
		return nil
	}
	if version == 0 {
		return fmt.Errorf("%w: a v1.0 HEAD carries ext", ErrMalformed)
	}
	if len(ext) == 0 || ext[0] != '{' || !json.Valid(ext) {
		return fmt.Errorf("%w: HEAD ext is not a JSON object", ErrMalformed)
	}
	if canon, err := json.Marshal(ext); err != nil || !bytes.Equal(canon, ext) {
		return fmt.Errorf("%w: HEAD ext is not in its canonical bytes", ErrMalformed)
	}
	return nil
}

// carriesManifestSizes reports whether h carries a v1.1 manifest size: its
// CurrentBytes or any snapshot's ManifestBytes.
func (h Head) carriesManifestSizes() bool {
	if h.CurrentBytes != nil {
		return true
	}
	for _, s := range h.Snapshots {
		if s.ManifestBytes != nil {
			return true
		}
	}
	return false
}

// ErrNoNextPosition: a HEAD position with no room for a next LSN. No
// commit produces it (Commit refuses); a HEAD that already carries one (an
// older or broken writer) is still read, written by every other
// transition (so it can be deleted), and Start refuses to seed from it.
var ErrNoNextPosition = fmt.Errorf("%w: HEAD position leaves no room for a next LSN", ErrMalformed)

func (h Head) check() error {
	if h.birth != nil {
		_, base, err := parseBirth(h.birth)
		if err != nil {
			return err
		}
		if !base.IsZero() && base == h.VolumeID {
			return fmt.Errorf("%w: a volume's birth names itself as its base", ErrMalformed)
		}
		if h.Current == nil { // born on the empty root: a named record always has an image
			return fmt.Errorf("%w: a record with a birth has no current root", ErrMalformed)
		}
		if err := h.endpoint.check(); err != nil {
			return err
		}
	} else if h.endpoint != (Endpoint{}) || h.history != 0 {
		return fmt.Errorf("%w: an unnamed record carries an endpoint or a history number", ErrMalformed)
	}
	if len(h.Lists) > 3 || len(h.Lists) != 0 && h.Version != HeadVersion1 {
		return fmt.Errorf("%w: reserved lists require version 1 and at most three entries", ErrMalformed)
	}
	refs := make(map[ListRef]bool, len(h.Lists)+1)
	if h.List != nil {
		refs[h.List.Ref] = true
	}
	for _, c := range h.Lists {
		if err := c.check(); err != nil {
			return err
		}
		if refs[c.Ref] {
			return fmt.Errorf("%w: repeated list reference", ErrMalformed)
		}
		refs[c.Ref] = true
	}

	if h.List != nil {
		if h.Version != HeadVersion1 {
			return fmt.Errorf("%w: legacy HEAD carries a list", ErrMalformed)
		}
		if err := h.List.check(); err != nil {
			return err
		}
	}

	if h.VolumeID.IsZero() {
		return fmt.Errorf("%w: HEAD without a volume id", ErrMalformed)
	}
	if err := checkExt(h.Version, h.Ext); err != nil {
		return err
	}
	if h.Version == 0 && h.carriesManifestSizes() {
		return fmt.Errorf("%w: a v1.0 HEAD carries v1.1 manifest sizes", ErrMalformed)
	}
	switch h.State {
	case StateLive, StateDetached, StateDeleting, StateDeleted:
	case StatePublished:
		// Only a named record is published; it has no holder, remembered or
		// serving, and an idle, committed image.
		if h.birth == nil || h.Holder != "" || h.Activity.Kind != ActIdle || h.Current == nil {
			return fmt.Errorf("%w: a published record needs its birth, no holder and an idle, committed image", ErrMalformed)
		}
	default:
		return fmt.Errorf("%w: HEAD state %q", ErrMalformed, h.State)
	}
	for field, v := range map[string]string{"holder": h.Holder, "session": h.Activity.Session, "claim id": h.ClaimID} {
		if err := validName(field, v); err != nil {
			return err
		}
	}
	switch h.Activity.Kind {
	case ActIdle:
		if h.Activity.Session != "" {
			return fmt.Errorf("%w: idle activity names session %q", ErrMalformed, h.Activity.Session)
		}
	case ActSnap, ActClean:
		if h.Activity.Session == "" {
			return fmt.Errorf("%w: %s activity without a session", ErrMalformed, h.Activity.Kind)
		}
	default:
		return fmt.Errorf("%w: activity %q", ErrMalformed, h.Activity.Kind)
	}
	if h.State == StateDetached && (h.Activity.Kind != ActIdle || h.Current == nil) {
		return fmt.Errorf("%w: detached HEAD needs an idle, committed image", ErrMalformed)
	}
	// A HEAD no one has claimed yet (a new volume or restore target, or a
	// tombstone) has epoch 0, no holder, no claim id and no activity; a
	// claimed HEAD has an epoch, a holder and the claim id of its claim.
	if h.Holder == "" {
		if h.Epoch != 0 || h.ClaimID != "" || h.Activity.Kind != ActIdle {
			return fmt.Errorf("%w: HEAD without a holder has epoch %d, claim id %q, activity %s", ErrMalformed, h.Epoch, h.ClaimID, h.Activity.Kind)
		}
	} else {
		if h.Epoch == 0 {
			return fmt.Errorf("%w: HEAD holder %q without an epoch", ErrMalformed, h.Holder)
		}
		if h.ClaimID == "" {
			return fmt.Errorf("%w: HEAD holder %q without a claim id", ErrMalformed, h.Holder)
		}
	}
	if len(h.Snapshots) > MaxSnapshots {
		return fmt.Errorf("%w: %d snapshots, at most %d", ErrMalformed, len(h.Snapshots), MaxSnapshots)
	}
	if n := h.dependents(); n > MaxDependentsPerHead {
		return fmt.Errorf("%w: %d dependents in HEAD, at most %d", ErrMalformed, n, MaxDependentsPerHead)
	}
	for n, s := range h.Snapshots {
		if s.Gen != 0 && h.Version == 0 {
			return fmt.Errorf("%w: v1.0 snapshot %q carries a publishing generation", ErrMalformed, n)
		}
		if n == "" {
			return fmt.Errorf("%w: unnamed snapshot", ErrMalformed)
		}
		if err := validName("snapshot", n); err != nil {
			return err
		}
		if len(n) > MaxSnapshotNameBytes {
			return fmt.Errorf("%w: snapshot name %q is %d bytes, at most %d", ErrMalformed, n, len(n), MaxSnapshotNameBytes)
		}
		if len(s.Dependents) > MaxDependents {
			return fmt.Errorf("%w: snapshot %q has %d dependents, at most %d", ErrMalformed, n, len(s.Dependents), MaxDependents)
		}
		if err := s.Meta.check(n); err != nil {
			return err
		}
		if b := s.Meta.Operation; b != nil && (h.Version != 1 || b.Generation == 0 || b.Epoch == 0) {
			return fmt.Errorf("%w: invalid persisted operation publication", ErrMalformed)
		}
		// A bound snapshot's publishing generation is its operation's: the
		// write that published it stamped both (an unstamped entry is still
		// read tolerantly, #925; its next write stamps it).
		if b := s.Meta.Operation; b != nil && s.Gen != 0 && s.Gen != b.Generation {
			return fmt.Errorf("%w: snapshot %q publishing generation %d is not its operation's %d", ErrMalformed, n, s.Gen, b.Generation)
		}
		if s.Position > h.Position {
			// a snapshot is a past moment of this volume; HEAD's position
			// only rises (Commit)
			return fmt.Errorf("%w: snapshot %q at position %d, past HEAD's %d", ErrMalformed, n, s.Position, h.Position)
		}
		for i, d := range s.Dependents {
			if err := validName("dependent", d.Target); err != nil {
				return err
			}
			if err := checkOwner(d.Target); err != nil {
				return err
			}
			if d.TargetID.IsZero() {
				return fmt.Errorf("%w: snapshot %q dependent %q without its volume id", ErrMalformed, n, d.Target)
			}
			if d.Root != s.Root {
				return fmt.Errorf("%w: snapshot %q dependent %q records root %s, not the snapshot's %s", ErrMalformed, n, d.Target, d.Root, s.Root)
			}
			if i > 0 && bytes.Compare(s.Dependents[i-1].TargetID[:], d.TargetID[:]) >= 0 {
				return fmt.Errorf("%w: snapshot %q dependents not ordered and unique by target id", ErrMalformed, n)
			}
		}
	}
	return nil
}

// Encode returns HEAD's canonical bytes (JSON, keys in a fixed order).
func (h Head) Encode() ([]byte, error) {
	if err := h.check(); err != nil {
		return nil, err
	}
	d := headDoc{Lists: h.Lists, List: h.List, Version: h.Version, VolumeID: h.VolumeID.String(), Epoch: h.Epoch, Holder: h.Holder, ClaimID: h.ClaimID, Activity: h.Activity, Position: h.Position, State: h.State, CurrentBytes: h.CurrentBytes, Ext: h.Ext, Birth: h.birth, History: h.history}
	if h.endpoint != (Endpoint{}) {
		ep := h.endpoint
		d.Endpoint = &ep
	}
	if h.Current != nil {
		d.Current = h.Current.String()
	}
	if len(h.Snapshots) > 0 {
		d.Snapshots = map[string]snapDoc{}
		for n, s := range h.Snapshots {
			sd := snapDoc{Root: s.Root.String(), Position: s.Position, CreatedNs: s.Meta.CreatedNs, Class: s.Meta.Class, ExpiresNs: s.Meta.ExpiresNs, ManifestBytes: s.ManifestBytes, Operation: s.Meta.Operation}
			if s.Gen != 0 {
				gen := s.Gen
				sd.Gen = &gen
			}
			if len(s.Meta.Labels) > 0 {
				sd.Labels = s.Meta.Labels
			}
			for _, dep := range s.Dependents {
				sd.Dependents = append(sd.Dependents, depDoc{Target: dep.Target, TargetID: dep.TargetID.String(), Root: dep.Root.String()})
			}
			d.Snapshots[n] = sd
		}
	}
	b, err := json.Marshal(d)
	if err == nil && len(b) > MaxHeadBytes {
		return nil, fmt.Errorf("%w: %d bytes, at most %d", ErrHeadTooLarge, len(b), MaxHeadBytes)
	}
	return b, err
}

// DecodeHead parses canonical HEAD bytes for the volume whose VOLUME
// record carries volume; unknown fields and non-canonical bytes are
// refused, and so is a HEAD of another volume id (ErrIdentity): one left
// by an interrupted delete, or created late by an old restore, under a
// name since given to another volume. Every reader of HEAD decodes here.
func DecodeHead(b []byte, gen uint64, volume VolumeID) (Head, error) {
	if volume.IsZero() {
		return Head{}, errors.New("layout: DecodeHead needs the volume's id from its VOLUME")
	}
	h, err := decodeHead(b, gen)
	if err != nil {
		return Head{}, err
	}
	if h.birth != nil {
		return Head{}, fmt.Errorf("%w: a record outside %s carries a birth", ErrMalformed, NamedRecordDir)
	}
	if h.VolumeID != volume {
		return Head{}, fmt.Errorf("%w: HEAD carries volume id %s, VOLUME has %s", ErrIdentity, h.VolumeID, volume)
	}
	return h, nil
}

// DecodeNamedHead parses a record read from NamedRecordDir: version 1 or
// later with its birth, else malformed. It returns the identity the record
// fixes; with opened set (the identity this opener fixed at its first read),
// a record of another id or birth is refused (ErrIdentity).
func DecodeNamedHead(b []byte, gen uint64, opened *NamedIdentity) (Head, NamedIdentity, error) {
	h, err := decodeHead(b, gen)
	if err != nil {
		return Head{}, NamedIdentity{}, err
	}
	if h.Version < HeadVersion1 || h.birth == nil {
		return Head{}, NamedIdentity{}, fmt.Errorf("%w: a record in %s needs version 1 and its birth", ErrMalformed, NamedRecordDir)
	}
	g, base, _ := parseBirth(h.birth) // checked by decodeHead's re-encoding
	for n, sn := range h.Snapshots {
		if len(sn.Dependents) > 0 { // named volumes never use the dependents list
			return Head{}, NamedIdentity{}, fmt.Errorf("%w: snapshot %q of a record in %s carries dependents", ErrMalformed, n, NamedRecordDir)
		}
	}
	id := NamedIdentity{ID: h.VolumeID, Geometry: g, Base: base}
	if opened != nil && *opened != id {
		return Head{}, NamedIdentity{}, fmt.Errorf("%w: record is %+v, opened as %+v", ErrIdentity, id, *opened)
	}
	return h, id, nil
}

// decodeHead is the strict decoding every reader of a record shares.
func decodeHead(b []byte, gen uint64) (Head, error) {
	// The version first, read leniently: a newer version is refused as
	// newer, never as malformed. Every known version is then decoded
	// strictly (unknown top-level fields refused; v1.1's later fields live
	// in ext, kept raw).
	var probe struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(b, &probe); err != nil {
		return Head{}, fmt.Errorf("%w: HEAD: %v", ErrMalformed, err)
	}
	if probe.Version > MaxHeadVersion {
		return Head{}, fmt.Errorf("%w: version %d, this binary reads up to %d", ErrHeadNewerVersion, probe.Version, MaxHeadVersion)
	}
	if probe.Version < 0 {
		return Head{}, fmt.Errorf("%w: HEAD version %d", ErrMalformed, probe.Version)
	}
	var d headDoc
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil {
		return Head{}, fmt.Errorf("%w: HEAD: %v", ErrMalformed, err)
	}
	if d.Version == 0 && (d.Lists != nil || d.List != nil || d.CurrentBytes != nil || d.Ext != nil || snapshotsSized(d.Snapshots) || snapshotsOperated(d.Snapshots)) {
		return Head{}, fmt.Errorf("%w: HEAD of the v1.0 format carries v1.1 fields", ErrMalformed)
	}
	vid, err := ParseVolumeID(d.VolumeID)
	if err != nil {
		return Head{}, err
	}
	h := Head{birth: d.Birth, Lists: d.Lists, List: d.List, Gen: gen, VolumeID: vid, Epoch: d.Epoch, Holder: d.Holder, ClaimID: d.ClaimID, Activity: d.Activity, Position: d.Position, State: d.State, CurrentBytes: d.CurrentBytes, Version: d.Version, Ext: d.Ext, history: d.History}
	if d.Endpoint != nil {
		h.endpoint = *d.Endpoint
	}
	if d.Current != "" {
		rn, err := ParseRootName(d.Current)
		if err != nil {
			return Head{}, err
		}
		h.Current = &rn
	}
	if len(d.Snapshots) > 0 {
		h.Snapshots = map[string]Snapshot{}
		for n, s := range d.Snapshots {
			if s.Gen != nil && *s.Gen == 0 {
				return Head{}, fmt.Errorf("%w: snapshot %q explicitly carries generation zero", ErrMalformed, n)
			}
			rn, err := ParseRootName(s.Root)
			if err != nil {
				return Head{}, err
			}
			snap := Snapshot{Root: rn, Position: s.Position, Meta: SnapshotMeta{CreatedNs: s.CreatedNs, Class: s.Class, ExpiresNs: s.ExpiresNs, Labels: s.Labels, Operation: s.Operation}, ManifestBytes: s.ManifestBytes}
			if s.Gen != nil {
				snap.Gen = *s.Gen
			}
			for _, dep := range s.Dependents {
				tid, err := ParseVolumeID(dep.TargetID)
				if err != nil {
					return Head{}, err
				}
				drn, err := ParseRootName(dep.Root)
				if err != nil {
					return Head{}, err
				}
				snap.Dependents = append(snap.Dependents, Dependent{Target: dep.Target, TargetID: tid, Root: drn})
			}
			h.Snapshots[n] = snap
		}
	}
	again, err := h.Encode()
	if err != nil {
		return Head{}, err
	}
	if !bytes.Equal(again, b) {
		return Head{}, fmt.Errorf("%w: HEAD bytes are not canonical", ErrMalformed)
	}
	return h, nil
}

// Refusals of a transition's guard. A refusal changes nothing.
var (
	ErrHeadAbsent = errors.New("layout: HEAD absent")
	ErrNotHolder  = errors.New("layout: not the holder at HEAD's epoch")
	ErrBusy       = errors.New("layout: another transaction is open")
	ErrNoSession  = errors.New("layout: the session is not open")
	ErrDetached   = errors.New("layout: detached; a new grant is needed")
)

// HolderID is the identity a transition acts as: the epoch of the line it
// was granted, its server, and the claim id its claim wrote into HEAD. The
// server's name repeats (a restart, a same-host move); a decision never
// rests on it alone.
type HolderID struct {
	Epoch   uint64
	Holder  string
	ClaimID string
	// Endpoint is what this holder's opening write publishes; no identity
	// check compares it.
	Endpoint Endpoint
}

func (h Head) heldBy(me HolderID) bool {
	return h.Holder != "" && h.Epoch == me.Epoch && h.Holder == me.Holder && h.ClaimID == me.ClaimID
}

// DetachedBy is the one detached proof: HEAD h is a committed, idle detach
// of exactly me (this epoch, holder and claim id). Missing or foreign
// evidence never proves a detach. A predicate, not a holder transition.
func DetachedBy(h Head, me HolderID) bool {
	return h.Gen != 0 && h.State == StateDetached && h.Activity.Kind == ActIdle && h.heldBy(me)
}

// holderErr is the refusal of a holder transition: the volume is being
// deleted or is deleted (ErrVolumeDeleting), or the caller is not the
// holder at HEAD's epoch (ErrNotHolder); nil when it may act.
func (h Head) holderErr(me HolderID) error {
	if h.State == StateDetached {
		return ErrDetached
	}
	if h.State != StateLive {
		return fmt.Errorf("%w: HEAD is %s", ErrVolumeDeleting, h.State)
	}
	if !h.heldBy(me) {
		return fmt.Errorf("%w: HEAD epoch %d holder %q claim %q, caller epoch %d holder %q claim %q", ErrNotHolder, h.Epoch, h.Holder, h.ClaimID, me.Epoch, me.Holder, me.ClaimID)
	}
	return nil
}

// ErrSessionName: a named record's session is named by the record, never by
// its caller.
var ErrSessionName = errors.New("layout: a named volume's session is named for the generation its begin produces, never by its caller")

// SessionName is the name of a named volume's session whose begin produced
// generation gen.
func SessionName(gen uint64) string { return "s-" + strconv.FormatUint(gen, 10) }

// Begin is transition 2: activity idle -> snap(session), by the holder at
// HEAD's epoch. Begin of the session already open is a replay: it returns
// HEAD unchanged and changed=false. Any other open activity is ErrBusy.
//
// A NAMED record names its own session: the generation this begin produces,
// taken from the very record the step is applied to (the one the conditional
// write is built on), so a session's number is never below a generation any
// earlier reader of the record saw. Its caller gives no name (ErrSessionName,
// the right one included), and any open activity is ErrBusy: there is no
// replay here (a write whose reply was lost is settled by the binding's
// resend of that write).
func (h Head) Begin(me HolderID, session string) (next Head, changed bool, err error) {
	if h.birth != nil {
		if err := h.holderErr(me); err != nil {
			return Head{}, false, err
		}
		if session != "" {
			return Head{}, false, fmt.Errorf("%w: %q given at generation %d", ErrSessionName, session, h.Gen)
		}
		if h.Activity.Kind != ActIdle {
			return Head{}, false, fmt.Errorf("%w: %s(%s)", ErrBusy, h.Activity.Kind, h.Activity.Session)
		}
		next = h.clone()
		next.Activity = Activity{Kind: ActSnap, Session: SessionName(h.Gen + 1)}
		return next, true, nil
	}
	if session == "" {
		return Head{}, false, errors.New("layout: Begin needs a session id")
	}
	if err := h.holderErr(me); err != nil {
		return Head{}, false, err
	}
	switch {
	case h.Activity == Activity{Kind: ActSnap, Session: session}:
		return h, false, nil
	case h.Activity.Kind != ActIdle:
		return Head{}, false, fmt.Errorf("%w: %s(%s)", ErrBusy, h.Activity.Kind, h.Activity.Session)
	}
	next = h.clone()
	next.Activity = Activity{Kind: ActSnap, Session: session}
	return next, true, nil
}

func (h Head) clone() Head {
	c := h
	if h.List != nil {
		c.List = h.List.clone()
	}
	if h.Lists != nil {
		c.Lists = make([]ListCursor, len(h.Lists))
		for i, cursor := range h.Lists {
			c.Lists[i] = *cursor.clone()
		}
	}
	if h.Current != nil {
		rn := *h.Current
		c.Current = &rn
	}
	c.CurrentBytes = cloneSize(h.CurrentBytes)
	if h.Ext != nil {
		c.Ext = append(json.RawMessage(nil), h.Ext...)
	}
	if h.birth != nil {
		c.birth = append(json.RawMessage(nil), h.birth...)
	}
	if h.Snapshots != nil {
		c.Snapshots = make(map[string]Snapshot, len(h.Snapshots))
		for n, s := range h.Snapshots {
			c.Snapshots[n] = Snapshot{Root: s.Root, Position: s.Position, Gen: s.Gen, Meta: s.Meta.clone(), Dependents: append([]Dependent(nil), s.Dependents...), ManifestBytes: cloneSize(s.ManifestBytes)}
		}
	}
	return c
}

func snapshotsSized(snaps map[string]snapDoc) bool {
	for _, s := range snaps {
		if s.ManifestBytes != nil {
			return true
		}
	}
	return false
}

func cloneSize(p *uint64) *uint64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// ErrPrecondition is returned by HeadStore.Update when HEAD is not at the
// expected generation.
var ErrPrecondition = errors.New("layout: HEAD generation moved")

// HeadStore is the one entry a volume's transitions write: a read, and a
// conditional update on the generation (the store's only all-or-nothing
// unit). An absent HEAD reads as found=false.
type HeadStore interface {
	ReadHead(ctx context.Context) (h Head, found bool, err error)
	UpdateHead(ctx context.Context, expectedGen uint64, next Head, cause HeadWriteCause) error
}

// RunBegin reads HEAD, applies Begin and commits it by one conditional
// update; an absent HEAD refuses. NOT named: a lost reply is resolved by a
// re-run with the same session (it finds snap(session), writes nothing).
// NAMED: session is empty, the accepted record names the session and its
// caller uses no other; a re-run finds it busy (no replay, no adoption).
func RunBegin(ctx context.Context, st HeadStore, me HolderID, session string) (Head, error) {
	return runTransition(ctx, st, CauseSessionBegin, func(h Head) (Head, bool, error) { return h.Begin(me, session) })
}

// Abort is transition 5: activity snap(session) -> idle, by the holder at
// HEAD's epoch. Nothing it prepared is reachable, so nothing else changes.
// After its own crash a holder rolls back the session HEAD names by
// aborting it. Abort when HEAD is already idle succeeds and writes
// nothing: it means only that no activity remains (the session may have
// been aborted, committed, or never begun); whether its work was committed
// is read from HEAD's current root, never from Abort's result. Another
// open session or a cleaning is ErrNoSession.
func (h Head) Abort(me HolderID, session string) (next Head, changed bool, err error) {
	if session == "" {
		return Head{}, false, errors.New("layout: Abort needs a session id")
	}
	if err := h.holderErr(me); err != nil {
		return Head{}, false, err
	}
	switch {
	case h.Activity.Kind == ActIdle:
		return h, false, nil
	case h.Activity != Activity{Kind: ActSnap, Session: session}:
		return Head{}, false, fmt.Errorf("%w: HEAD has %s(%s), not snap(%s)", ErrNoSession, h.Activity.Kind, h.Activity.Session, session)
	}
	next = h.clone()
	next.Activity = Activity{Kind: ActIdle}
	return next, true, nil
}

// Restart is a same-disk restart of the holder on a HEAD held by me (live
// at my epoch with my claim id): it ends whatever activity the previous
// process left open (its session rolled back, its cleaning ended) and is
// ALWAYS a change, so its one conditional update advances the generation
// and binds this process: each later write of this process is conditional
// on the generation this write produced, and any write of the previous
// process carries an older one and fails.
//
// The record naming this host and this very copy (holder and claim id) at
// a higher epoch the master handed out is the same restart (rule 4): the
// write carries that epoch, holder and copy unchanged; it is not a claim.
func (h Head) Restart(me HolderID) (next Head, changed bool, err error) {
	renumbered := h.State == StateLive && h.Holder == me.Holder && h.ClaimID == me.ClaimID && me.Epoch > h.Epoch
	if !renumbered {
		if err := h.holderErr(me); err != nil {
			return Head{}, false, err
		}
	}
	next = h.clone()
	next.Epoch = me.Epoch
	next.Activity = Activity{Kind: ActIdle}
	next.endpoint = me.Endpoint
	return next, true, nil
}

// RunRestart reads HEAD, re-checks it with pre (the local root against the
// very HEAD it updates), applies Restart and commits it by one conditional
// update (CauseStartRestart). An absent HEAD refuses.
func RunRestart(ctx context.Context, st HeadStore, me HolderID, pre ...func(Head) error) (Head, error) {
	return runTransition(ctx, st, CauseStartRestart, func(h Head) (Head, bool, error) {
		for _, check := range pre {
			if err := check(h); err != nil {
				return Head{}, false, err
			}
		}
		return h.Restart(me)
	})
}

// RunAbort reads HEAD, applies Abort and commits it by one conditional
// update, as cause (its census row). An absent HEAD refuses.
func RunAbort(ctx context.Context, st HeadStore, me HolderID, session string, cause HeadWriteCause) (Head, error) {
	return runTransition(ctx, st, cause, func(h Head) (Head, bool, error) { return h.Abort(me, session) })
}

// runTransition is read HEAD, apply t, and one conditional update when t
// changed it, written as cause. An absent HEAD is refused: no transition
// creates one.
func runTransition(ctx context.Context, st HeadStore, cause HeadWriteCause, t func(Head) (Head, bool, error)) (Head, error) {
	// Optional process-local scheduling covers the entire one-shot proposal,
	// including its HEAD read. Waiting only at CAS would stale its generation.
	// This hook supplies no authority and never retries or refreshes a proposal.
	if admission, ok := st.(interface {
		BeginHeadPublication(context.Context) (func(), error)
	}); ok {
		done, err := admission.BeginHeadPublication(ctx)
		if err != nil {
			return Head{}, err
		}
		defer done()
	}
	h, found, err := st.ReadHead(ctx)
	if err != nil {
		return Head{}, err
	}
	if !found {
		return Head{}, ErrHeadAbsent
	}
	birth := append(json.RawMessage(nil), h.birth...) // by value: t may share h's bytes
	endpoint, history := h.endpoint, h.history
	published := h.State == StatePublished
	next, changed, err := t(h)
	if err != nil || !changed {
		return next, err
	}
	if published {
		return Head{}, ErrPublished
	}
	if !bytes.Equal(birth, next.birth) {
		return Head{}, ErrBirthChanged
	}
	if next.endpoint != endpoint && cause != CauseClaim && cause != CauseStartRestart && cause != CauseRecover && (next.endpoint != (Endpoint{}) || next.State == StateLive) {
		return Head{}, ErrEndpointChanged
	}
	if next.history != history+historyStep(cause) {
		return Head{}, ErrHistoryChanged
	}
	// The format level guard judges the write first (it refuses only a raise
	// of HEAD from version 0 to 1 below level 1; stamping never changes the
	// version), so a refused write is never stamped. Then every write that
	// leaves a version-1 HEAD stamps its unstamped snapshots here, once for
	// every writer: a legacy snapshot of an upgraded volume and one this
	// write creates both get this write's generation.
	if err := checkFormatLevel(ctx, h, next); err != nil {
		return Head{}, err
	}
	if next, err = next.stampedForWriteOver(h); err != nil {
		return Head{}, err
	}
	if err := next.checkWriteOver(h); err != nil {
		return Head{}, err
	}
	// Bound snapshots cannot be published or removed by a store that omits
	// their receipt guard. The guard observes this exact HEAD before reading
	// the receipt; UpdateHead remains conditional on this generation.
	if headHasSnapshotOperations(h) || headHasSnapshotOperations(next) {
		guard, ok := st.(interface {
			GuardSnapshotOperations(context.Context, Head, Head) error
		})
		if !ok {
			return Head{}, errors.New("layout: snapshot operation guard unavailable")
		}
		if err := guard.GuardSnapshotOperations(ctx, h, next); err != nil {
			return Head{}, err
		}
	}
	// Preserve the observed session for logging when the transition closes it.
	// This metadata is never used to authorize or persist a transition.
	ctx = context.WithValue(ctx, headWriteObservationKey{}, headWriteObservation{h.Gen, h.Activity.Session})
	if err := st.UpdateHead(ctx, h.Gen, next, cause); err != nil {
		return Head{}, err
	}
	next.Gen = h.Gen + 1
	return next, nil
}

// dependents counts the dependents of every snapshot.
func (h Head) dependents() int {
	n := 0
	for _, s := range h.Snapshots {
		n += len(s.Dependents)
	}
	return n
}

func snapshotsOperated(snaps map[string]snapDoc) bool {
	for _, s := range snaps {
		if s.Operation != nil {
			return true
		}
	}
	return false
}

func headHasSnapshotOperations(h Head) bool {
	for _, sn := range h.Snapshots {
		if sn.Meta.Operation != nil {
			return true
		}
	}
	return false
}
