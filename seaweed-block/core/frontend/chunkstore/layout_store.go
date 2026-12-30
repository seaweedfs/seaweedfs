package chunkstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

const (
	layoutGen     = "swb.layout.gen"
	layoutVolume  = "swb.layout.volume"
	layoutSession = "swb.layout.session"
	layoutMark    = "swb.layout.mark"
	layoutKind    = "swb.layout.kind"
)

// ErrLegacyStore refuses the removed key/intent format rather than converting it.
var ErrLegacyStore = errors.New("chunkstore: legacy store format; recreate the volume")

// LayoutStore maps the kernel's single-entry writes to ordinary filer files.
// Objects carry their immutable bytes as file chunks; metadata updates preserve
// those chunks, and deletion delegates their reclamation to the filer.
type LayoutStore struct {
	publicationAdmission *cleanAdmission // only catalog publishing-step views
	headWrites           *headWriteCounters
	f                    Filer
	b                    Blobs
	root                 string
	id                   layout.VolumeID
	// chunkGuard: the filer enforces IF_CHUNKS_EQUAL (the startup probe said
	// so), and metadata changes send the looked-up entry's chunk fids with it.
	chunkGuard bool
	// bind finds this process's binding to the volume's record, if any
	// (Block 1.2 rule 1): HEAD is then read from it and written on its g.
	bind func() *layout.Binding
	// liveGuard: a non-holder process's store: refuses any HEAD write leaving
	// a Live, held record that carries a birth (a named volume's).
	liveGuard   bool
	recordLeave func() bool // BCatalog.AskBeforeRecordWrite
	// rec: a named volume's store (Block 1.2). Its record is the entry
	// rec.name of rec.dir (names/), not HEAD under root, and every read and
	// conditional write of it is checked against the identity it was opened
	// with. nil for an unnamed volume.
	rec *namedRecord
}

// namedRecord is where a named volume's record is and the identity its open
// fixed.
type namedRecord struct {
	dir, name string
	opened    layout.NamedIdentity
}

// headAt is the directory and entry name of the volume's record.
func (s *LayoutStore) headAt() (dir, name string) {
	if s.rec != nil {
		return s.rec.dir, s.rec.name
	}
	return s.root, layout.HeadName
}

// decodeHeadEntry decodes the record's entry as this store reads it.
func (s *LayoutStore) decodeHeadEntry(e *filerpb.Entry) (layout.Head, error) {
	if s.rec != nil {
		h, _, err := decodeNamedHeadEntry(e, &s.rec.opened)
		return h, err
	}
	return DecodeLayoutHeadEntry(e, s.id)
}

// settlingKey marks a write made inside its binding's settlement (which holds
// the serialised point already).
type settlingKey struct{}

func (s *LayoutStore) binding() *layout.Binding {
	if s.bind == nil {
		return nil
	}
	return s.bind()
}

func NewLayoutStore(f Filer, b Blobs, root string, id layout.VolumeID) (*LayoutStore, error) {
	if f == nil || b == nil || id.IsZero() || !path.IsAbs(root) || path.Clean(root) != root || root == "/" {
		return nil, errors.New("chunkstore: layout store needs filer, blobs, a clean volume root and volume id")
	}
	return &LayoutStore{f: f, b: b, root: root, id: id, headWrites: &headWriteCounters{}}, nil
}

var _ layout.HeadStore = (*LayoutStore)(nil)
var _ layout.ObjectStore = (*LayoutStore)(nil)

func (s *LayoutStore) ReadHead(ctx context.Context) (layout.Head, bool, error) {
	if b := s.binding(); b != nil { // this process's own last accepted HEAD, never a re-read
		if b.Pending() { // a reply is lost: this read is rule 2's read of the store
			unlock := b.LockSettle() // one settlement at a time (rule 3)
			defer unlock()
			if !b.Pending() { // settled meanwhile by another reader: send nothing
				h, err := b.Head()
				return h, err == nil, err
			}
			raw, _, found, rerr := s.ReadHeadObserved(ctx)
			h, err := b.Settle(raw, found, rerr)
			if err == nil && b.Pending() {
				// Not landed: settle it before any new decision by sending the
				// same write again at the same generation (rule 2).
				if gen, next, cause, ok := b.PendingWrite(); ok {
					if err := s.resendPending(context.WithValue(ctx, settlingKey{}, true), b, gen, next, cause); err != nil {
						return layout.Head{}, false, err
					}
					h, err = b.Head()
				}
			}
			return h, err == nil, err
		}
		h, err := b.Head()
		return h, err == nil, err
	}
	h, _, found, err := s.ReadHeadObserved(ctx)
	return h, found, err
}

// ReadHeadObserved is ReadHead with the HEAD entry's modification time as
// the filer reports it on the same lookup (seconds resolution; the commit
// that wrote HEAD set it), in nanoseconds; 0 when the entry carries none.
func (s *LayoutStore) ReadHeadObserved(ctx context.Context) (h layout.Head, mtimeNS int64, found bool, err error) {
	dir, headName := s.headAt()
	e, err := s.f.LookupEntry(ctx, dir, headName)
	if errors.Is(err, ErrNotFound) {
		return layout.Head{}, 0, false, nil
	}
	if err != nil {
		return layout.Head{}, 0, false, err
	}
	h, err = s.decodeHeadEntry(e)
	if err != nil {
		return layout.Head{}, 0, false, err
	}
	// A time not representable in nanoseconds (past 2262) is unknown, as is
	// none: it never wraps to a wrong value.
	if sec := e.GetAttributes().GetMtime(); sec > 0 && sec <= math.MaxInt64/int64(1e9) {
		mtimeNS = sec * int64(1e9)
	}
	return h, mtimeNS, true, nil
}

// DecodeLayoutHeadEntry validates the inline entry as one observation: its
// generation and volume attributes must describe the canonical HEAD content.
// Every HEAD reader (the holder's and the master's) uses this boundary.
func DecodeLayoutHeadEntry(e *filerpb.Entry, id layout.VolumeID) (layout.Head, error) {
	gen, err := headEntryGen(e)
	if err != nil {
		return layout.Head{}, err
	}
	if id.IsZero() || string(e.Extended[layoutVolume]) != id.String() {
		return layout.Head{}, layout.ErrIdentity
	}
	return layout.DecodeHead(e.Content, gen, id)
}

// headEntryGen checks a record entry's shape and returns its generation.
func headEntryGen(e *filerpb.Entry) (uint64, error) {
	if e == nil || e.IsDirectory {
		return 0, fmt.Errorf("%w: HEAD is not a file", layout.ErrCorrupt)
	}
	if len(e.Content) > layout.MaxHeadBytes {
		return 0, layout.ErrHeadTooLarge
	}
	if string(e.Extended[layoutKind]) != "head" {
		return 0, ErrLegacyStore
	}
	gen, err := strconv.ParseUint(string(e.Extended[layoutGen]), 10, 64)
	if err != nil || gen == 0 || strconv.FormatUint(gen, 10) != string(e.Extended[layoutGen]) || len(e.Chunks) != 0 {
		return 0, fmt.Errorf("%w: invalid HEAD entry", layout.ErrCorrupt)
	}
	return gen, nil
}

// decodeNamedHeadEntry is DecodeLayoutHeadEntry for a record read from
// names/: opened nil is the cold first open, which fixes the identity it
// returns; otherwise a record of another id or birth is layout.ErrIdentity.
// The entry's volume attribute must name the record's own id.
func decodeNamedHeadEntry(e *filerpb.Entry, opened *layout.NamedIdentity) (layout.Head, layout.NamedIdentity, error) {
	gen, err := headEntryGen(e)
	if err != nil {
		return layout.Head{}, layout.NamedIdentity{}, err
	}
	h, got, err := layout.DecodeNamedHead(e.Content, gen, opened)
	if err != nil {
		return layout.Head{}, layout.NamedIdentity{}, err
	}
	if string(e.Extended[layoutVolume]) != got.ID.String() {
		return layout.Head{}, layout.NamedIdentity{}, layout.ErrIdentity
	}
	return h, got, nil
}

func (s *LayoutStore) UpdateHead(ctx context.Context, expectedGen uint64, next layout.Head, cause layout.HeadWriteCause) error {
	if s.liveGuard && next.State == layout.StateLive && next.Holder != "" && next.CarriesBirth() {
		return fmt.Errorf("%w: volume record is live, held by %q at epoch %d: only its holder writes it; detach it first", layout.ErrHolderActive, next.Holder, next.Epoch)
	}
	b := s.binding()
	if b == nil {
		return s.updateHead(ctx, expectedGen, next, cause)
	}
	return s.updateBound(ctx, b, expectedGen, next, cause)
}

// updateBound is a record write through binding b (rules 1 and 2). A
// settlement's resend passes its own binding here, never a lookup: a binding
// forgotten meanwhile still refuses the send (Before, once released).
func (s *LayoutStore) updateBound(ctx context.Context, b *layout.Binding, expectedGen uint64, next layout.Head, cause layout.HeadWriteCause) error {
	if ctx.Value(settlingKey{}) == nil { // not already inside this binding's settlement
		unlock := b.LockSettle()
		defer unlock()
	}
	resend, err := b.Before(expectedGen, next)
	if err != nil {
		return err
	}
	// A write that fails before any request is issued (its cause, identity,
	// generation or encoding) is no unknown result: nothing is in flight, so
	// nothing is recorded as pending and the caller gets the error.
	e, err := s.headEntry(ctx, expectedGen, next, cause)
	if err != nil {
		return err
	}
	err = s.sendHead(ctx, expectedGen, next, cause, e, time.Now())
	if err == nil {
		b.Accepted(expectedGen, next)
		return nil
	}
	// A refusal is an answer (the store's precondition); anything else is no
	// answer, which concludes nothing (rule 2).
	readNow, out := b.Failed(expectedGen, next, cause, err, errors.Is(err, layout.ErrPrecondition), resend)
	if b.Pending() {
		s.settleSoon(b) // rule 2: the unknown result reads the record first
	}
	if !readNow {
		if out != nil && out != err {
			return fmt.Errorf("%w (the refused write: %s, store: %v)", out, cause, err)
		}
		return out
	}
	h, _, found, rerr := s.ReadHeadObserved(ctx) // rule 2: one read, after a refused resend
	return b.Resolve(expectedGen, next, err, h, found, rerr)
}

// resendPending sends again, as it is, the record write whose reply was lost
// (rule 2), with that write's own cause.
func (s *LayoutStore) resendPending(ctx context.Context, b *layout.Binding, gen uint64, next layout.Head, cause layout.HeadWriteCause) error {
	return s.updateBound(ctx, b, gen, next, cause)
}

func (s *LayoutStore) updateHead(ctx context.Context, expectedGen uint64, next layout.Head, cause layout.HeadWriteCause) error {
	started := time.Now()
	e, err := s.headEntry(ctx, expectedGen, next, cause)
	if err != nil {
		return err // nothing was sent
	}
	err = s.sendHead(ctx, expectedGen, next, cause, e, started)
	if err != nil && !errors.Is(err, layout.ErrPrecondition) {
		// Sent, and neither applied nor refused as far as this process
		// knows: the answer is unknown (the write may have landed).
		return fmt.Errorf("%w: %w", layout.ErrWriteUnknown, err)
	}
	return err
}

// headEntry checks a HEAD write and builds its entry: everything that can
// fail before a request is issued. A claim and a restore of a named volume
// ask the store last whether it syncs the record; a resend asks again.
func (s *LayoutStore) headEntry(ctx context.Context, expectedGen uint64, next layout.Head, cause layout.HeadWriteCause) (*filerpb.Entry, error) {
	if !cause.Known() {
		return nil, fmt.Errorf("chunkstore: HEAD update with cause %q, not a census row", cause)
	}
	if next.VolumeID != s.id {
		return nil, layout.ErrIdentity
	}
	if s.rec != nil { // every conditional write is checked against the opened identity
		if g, ok := next.Birth(); !ok || g != s.rec.opened.Geometry {
			return nil, fmt.Errorf("%w: a write of %s does not carry the birth it was opened with", layout.ErrIdentity, s.rec.name)
		}
	}
	if expectedGen == ^uint64(0) {
		return nil, errors.New("chunkstore: HEAD generation exhausted")
	}
	raw, err := next.Encode()
	if err != nil {
		return nil, err
	}
	_, name := s.headAt()
	e := layoutEntry(name, raw)
	e.Extended = map[string][]byte{layoutKind: []byte("head"), layoutGen: []byte(strconv.FormatUint(expectedGen+1, 10)), layoutVolume: []byte(s.id.String())}
	if s.rec != nil && (cause == layout.CauseClaim || cause == layout.CauseRecover) {
		if err := recordSync(ctx, s.f, path.Join(s.rec.dir, s.rec.name)); err != nil {
			return nil, err
		}
	}
	if s.recordLeave != nil && !s.recordLeave() { // the last thing before each sending: what took its leave may land
		return nil, layout.ErrNotSent
	}
	return e, nil
}

// sendHead issues the conditional HEAD write e (headEntry's) and records it.
func (s *LayoutStore) sendHead(ctx context.Context, expectedGen uint64, next layout.Head, cause layout.HeadWriteCause, e *filerpb.Entry, started time.Time) error {
	var err error
	dir, _ := s.headAt()
	if expectedGen == 0 {
		if s.rec != nil {
			return errors.New("chunkstore: a named record is created by the named create only")
		}
		err = s.f.CreateEntry(ctx, dir, e, true)
	} else {
		err = s.f.UpdateEntry(ctx, dir, e, map[string][]byte{layoutGen: []byte(strconv.FormatUint(expectedGen, 10)), layoutVolume: []byte(s.id.String())})
	}
	if err == nil {
		s.headWrites.record(cause)
		s.logHeadWrite(ctx, expectedGen, next, cause, started)
	} else {
		s.observeUnknownHeadWrite(ctx, expectedGen, next, cause, started, err)
	}
	return layoutError(err)
}

// Fetch reads a normal filer file, including a source volume's file reached by
// a restore root. The layout Reader validates the referenced volume identity.
func (s *LayoutStore) Fetch(ctx context.Context, p string) ([]byte, bool, error) {
	if !path.IsAbs(p) || path.Clean(p) != p || !strings.HasPrefix(p, path.Dir(s.root)+"/") {
		return nil, false, errors.New("chunkstore: object path outside the store base")
	}
	e, err := s.f.LookupEntry(ctx, path.Dir(p), path.Base(p))
	if errors.Is(err, ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if e.IsDirectory {
		return nil, false, fmt.Errorf("%w: %s is a directory", layout.ErrCorrupt, p)
	}
	if len(e.Chunks) == 0 {
		return append([]byte(nil), e.Content...), true, nil
	}
	if len(e.Content) != 0 || len(e.Chunks) != 1 || e.Chunks[0].Offset != 0 || e.Chunks[0].FileId == "" {
		return nil, false, fmt.Errorf("%w: invalid file chunks for %s", layout.ErrCorrupt, p)
	}
	raw, err := s.b.Get(ctx, e.Chunks[0].FileId)
	if err != nil {
		return nil, false, err
	}
	if uint64(len(raw)) != e.Chunks[0].Size || e.GetAttributes().GetFileSize() != uint64(len(raw)) {
		return nil, false, fmt.Errorf("%w: short file %s", layout.ErrCorrupt, p)
	}
	return raw, true, nil
}

func (s *LayoutStore) object(rel string) (string, string, error) {
	if rel == "" || path.IsAbs(rel) || path.Clean(rel) != rel || strings.Contains(rel, "\\") {
		return "", "", layout.ErrMalformed
	}
	parts := strings.Split(rel, "/")
	valid := false
	switch {
	case len(parts) == 3 && parts[0] == layout.PoolDir:
		n, err := layout.ParseChunkName(parts[2])
		valid = err == nil && n.Path() == rel
	case len(parts) == 2 && parts[0] == layout.SegDir:
		n, err := layout.ParseSegName(parts[1])
		valid = err == nil && n.Path() == rel
	case len(parts) == 2 && parts[0] == layout.RootDir:
		n, err := layout.ParseRootName(parts[1])
		valid = err == nil && n.Path() == rel
	case len(parts) == 2 && parts[0] == layout.ListDir:
		p, err := (layout.ListRef{Hash: parts[1], Pages: 1}).Path()
		valid = err == nil && p == rel
	}
	if !valid {
		return "", "", layout.ErrMalformed
	}
	p := path.Join(s.root, rel)
	return path.Dir(p), path.Base(p), nil
}

// ListChunkCandidates reads one bounded page of a pool shard, in filer name
// order. These are candidates only: RemoveUnreachable must read their tags and
// then validate HEAD before marking or deleting any of them. A concurrent new
// file missed by a page is left for the next cleaning pass.
func (s *LayoutStore) ListChunkCandidates(ctx context.Context, shard uint64, startAfter string, limit uint32) ([]layout.ChunkName, error) {
	if limit == 0 {
		return nil, fmt.Errorf("%w: a pool page needs a positive limit", layout.ErrMalformed)
	}
	if startAfter != "" {
		n, err := layout.ParseChunkName(startAfter)
		if err != nil || layout.Shard(n.Index) != shard {
			return nil, fmt.Errorf("%w: invalid pool cursor %q", layout.ErrMalformed, startAfter)
		}
	}
	dir := path.Join(s.root, layout.PoolDir, strconv.FormatUint(shard, 10))
	entries, err := s.f.ListEntries(ctx, dir, "", startAfter, limit)
	if err != nil {
		return nil, err
	}
	if uint64(len(entries)) > uint64(limit) {
		return nil, fmt.Errorf("%w: oversized pool page", layout.ErrCorrupt)
	}
	var out []layout.ChunkName
	for _, e := range entries {
		if e == nil {
			return nil, fmt.Errorf("%w: nil pool entry", layout.ErrCorrupt)
		}
		n, err := layout.ParseChunkName(e.Name)
		if err != nil || e.IsDirectory || layout.Shard(n.Index) != shard || e.Name <= startAfter {
			return nil, fmt.Errorf("%w: invalid pool entry %q", layout.ErrCorrupt, e.Name)
		}
		out = append(out, n)
		startAfter = e.Name
	}
	return out, nil
}

func (s *LayoutStore) Stat(ctx context.Context, rel string) (layout.ObjectMeta, bool, error) {
	dir, name, err := s.object(rel)
	if err != nil {
		return layout.ObjectMeta{}, false, err
	}
	e, err := s.f.LookupEntry(ctx, dir, name)
	if errors.Is(err, ErrNotFound) {
		return layout.ObjectMeta{}, false, nil
	}
	if err != nil {
		return layout.ObjectMeta{}, false, err
	}
	id, err := layout.ParseVolumeID(string(e.Extended[layoutVolume]))
	if err != nil || id != s.id {
		return layout.ObjectMeta{}, false, layout.ErrIdentity
	}
	if e.IsDirectory || string(e.Extended[layoutKind]) != "object" || len(e.Extended[layoutSession]) == 0 {
		return layout.ObjectMeta{}, false, layout.ErrCorrupt
	}
	return layout.ObjectMeta{Volume: id, Session: string(e.Extended[layoutSession]), Mark: string(e.Extended[layoutMark])}, true, nil
}

func (s *LayoutStore) Create(ctx context.Context, rel string, raw []byte, session string) error {
	dir, name, err := s.object(rel)
	if err != nil {
		return err
	}
	if session == "" {
		return errors.New("chunkstore: object needs a writer session")
	}
	// Data names bind their bytes' SHA-256; list names additionally bind
	// the page domain. Refuse bytes not authenticated by their typed name.
	if strings.HasPrefix(rel, layout.ListDir+"/") {
		if len(raw) > layout.MaxListPageBytes {
			return layout.ErrMalformed
		}
		var count struct {
			Pages uint32 `json:"pages"`
		}
		if err := json.Unmarshal(raw, &count); err != nil {
			return layout.ErrMalformed
		}
		if _, err := layout.DecodeListPage(raw, layout.ListRef{Hash: name, Pages: count.Pages}, s.id); err != nil {
			return err
		}
	} else if base, _, err := layout.CutSessionGen(name); err != nil || !strings.HasSuffix(base, layout.Sum(raw).String()) {
		return layout.ErrCorrupt
	}
	fid, err := s.b.Put(ctx, raw)
	if err != nil {
		return err
	}
	if fid == "" {
		return errors.New("chunkstore: empty uploaded file id")
	}
	e := layoutEntry(name, nil)
	e.Attributes.FileSize = uint64(len(raw))
	e.Chunks = []*filerpb.FileChunk{{FileId: fid, Offset: 0, Size: uint64(len(raw))}}
	e.Extended = map[string][]byte{layoutKind: []byte("object"), layoutVolume: []byte(s.id.String()), layoutSession: []byte(session), layoutMark: []byte("")}
	err = s.f.CreateEntry(ctx, dir, e, true)
	if errors.Is(err, ErrExists) {
		// Exclusive refusal proves this new fid was not linked. Unknown
		// outcomes retain it: the entry may already reference its data.
		if d, ok := s.b.(interface {
			DeleteBlob(context.Context, string) error
		}); ok {
			_ = d.DeleteBlob(ctx, fid)
		}
		return layout.ErrExists
	}
	return err
}

// ReadListPage checks the declared bound and identity before fetching a blob.
// The codec checks the returned bytes/hash/count before any consumer effect.
func (s *LayoutStore) ReadListPage(ctx context.Context, ref layout.ListRef) ([]byte, bool, error) {
	rel, err := ref.Path()
	if err != nil {
		return nil, false, err
	}
	dir, name, err := s.object(rel)
	if err != nil {
		return nil, false, err
	}
	e, err := s.f.LookupEntry(ctx, dir, name)
	if errors.Is(err, ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if e.IsDirectory || string(e.Extended[layoutVolume]) != s.id.String() || string(e.Extended[layoutKind]) != "object" || len(e.Extended[layoutSession]) == 0 {
		return nil, false, layout.ErrCorrupt
	}
	if len(e.Content) > layout.MaxListPageBytes || e.GetAttributes().GetFileSize() > layout.MaxListPageBytes {
		return nil, false, layout.ErrMalformed
	}
	if len(e.Chunks) == 0 {
		return append([]byte(nil), e.Content...), true, nil
	}
	if len(e.Content) != 0 || len(e.Chunks) != 1 || e.Chunks[0].Offset != 0 || e.Chunks[0].FileId == "" || e.Chunks[0].Size > layout.MaxListPageBytes || e.GetAttributes().GetFileSize() != e.Chunks[0].Size {
		return nil, false, layout.ErrCorrupt
	}
	raw, err := s.b.Get(ctx, e.Chunks[0].FileId)
	if err != nil {
		return nil, false, err
	}
	if uint64(len(raw)) != e.Chunks[0].Size {
		return nil, false, layout.ErrCorrupt
	}
	return raw, true, nil
}

func objectExpected(meta layout.ObjectMeta) map[string][]byte {
	return map[string][]byte{layoutVolume: []byte(meta.Volume.String()), layoutSession: []byte(meta.Session), layoutMark: []byte(meta.Mark)}
}

func (s *LayoutStore) changeMeta(ctx context.Context, rel string, expect layout.ObjectMeta, session, mark string) error {
	if expect.Volume != s.id {
		return layout.ErrIdentity
	}
	dir, name, err := s.object(rel)
	if err != nil {
		return err
	}
	e, err := s.f.LookupEntry(ctx, dir, name)
	if err != nil {
		return layoutError(err)
	}
	if !extendedMatch(e, objectExpected(expect)) || string(e.Extended[layoutKind]) != "object" {
		return layout.ErrPrecondition
	}
	e.Extended[layoutSession] = []byte(session)
	e.Extended[layoutMark] = []byte(mark)
	// Preserve the original FileChunks: an UpdateEntry dropping them
	// would tell the filer to delete the object's immutable data.
	//
	// The update writes the whole looked-up entry back, chunks included, and
	// its tags alone do not tell this object from one deleted and created
	// again with the same tags since the lookup: written over that one, the
	// update would put the deleted object's chunks on it and the filer would
	// free the new chunks. A re-created object always has new chunks, so the
	// filer's chunk condition refuses that write. Without it (a filer that
	// does not enforce the condition), delete intent publication re-reads
	// each adopted page instead (layout.RunDeleteSnapshotWithIntent).
	if cf, ok := s.chunkCondition(); ok {
		return layoutError(cf.UpdateEntryIfChunks(ctx, dir, e, objectExpected(expect), entryFids(e)))
	}
	return layoutError(s.f.UpdateEntry(ctx, dir, e, objectExpected(expect)))
}

// SetChunkGuard turns the filer chunk condition on or off for this store's
// metadata changes; BCatalog sets it from its startup probe.
func (s *LayoutStore) SetChunkGuard(on bool) { s.chunkGuard = on }

// ChunkGuard reports whether metadata changes send the chunk condition.
func (s *LayoutStore) ChunkGuard() bool {
	_, ok := s.chunkCondition()
	return ok
}

// chunkCondition is the filer metadata changes send the chunk condition
// through: the guard is on and the filer can carry it.
func (s *LayoutStore) chunkCondition() (ChunkConditionFiler, bool) {
	cf, ok := s.f.(ChunkConditionFiler)
	return cf, ok && s.chunkGuard
}

func (s *LayoutStore) Reuse(ctx context.Context, rel string, expect layout.ObjectMeta, session string) error {
	if session == "" {
		return errors.New("chunkstore: reuse needs a session")
	}
	return s.changeMeta(ctx, rel, expect, session, "")
}

func (s *LayoutStore) Mark(ctx context.Context, rel string, expect layout.ObjectMeta, mark string) error {
	if mark == "" {
		return layout.ErrPrecondition
	}
	return s.changeMeta(ctx, rel, expect, expect.Session, mark)
}

func (s *LayoutStore) deleteObject(ctx context.Context, rel string, expected map[string][]byte) error {
	dir, name, err := s.object(rel)
	if err != nil {
		return err
	}
	err = s.f.DeleteEntry(ctx, dir, name, expected)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if errors.Is(err, ErrPrecondition) {
		if _, lookupErr := s.f.LookupEntry(ctx, dir, name); errors.Is(lookupErr, ErrNotFound) {
			return nil
		}
	}
	return layoutError(err)
}

func (s *LayoutStore) DeleteMarked(ctx context.Context, rel, mark string) error {
	if mark == "" {
		return layout.ErrPrecondition
	}
	return s.deleteObject(ctx, rel, map[string][]byte{layoutVolume: []byte(s.id.String()), layoutMark: []byte(mark)})
}

func (s *LayoutStore) DeleteOfVolume(ctx context.Context, rel string, id layout.VolumeID) error {
	if id != s.id {
		return layout.ErrIdentity
	}
	return s.deleteObject(ctx, rel, map[string][]byte{layoutVolume: []byte(id.String())})
}

func layoutEntry(name string, raw []byte) *filerpb.Entry {
	now := time.Now().Unix()
	return &filerpb.Entry{Name: name, Content: raw, Attributes: &filerpb.FuseAttributes{FileSize: uint64(len(raw)), FileMode: 0644, Mtime: now, Crtime: now}}
}

func layoutError(err error) error {
	if errors.Is(err, ErrPrecondition) || errors.Is(err, ErrExists) || errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: %v", layout.ErrPrecondition, err)
	}
	return err
}
