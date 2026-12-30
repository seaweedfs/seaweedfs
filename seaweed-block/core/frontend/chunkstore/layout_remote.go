package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// LayoutRemote is the chunk engine's remote (storage.ChunkRemote) on the
// content-named layout, for the holder me of one volume. The engine keeps
// its view at H, its copy-on-write and its base + dirty record; this maps
// its remote calls onto the kernel's snapshot transaction:
//   - the first upload of a cut opens a session (Begin; a fresh id, never
//     reused); every upload is EnsureObject of the content-named chunk;
//   - CASHead is the Commit (current root, position, state, and the
//     snapshot named by SetSnapshot), conditional on the generation the
//     engine read: the one before this session's Begin;
//   - a session of this holder found open with no session in memory (a
//     crash) is rolled back before anything else.
//
// Keys are layout:<owner>:<owner id>:<chunk name> (ChunkKey), so a key
// alone resolves the owner's directory and is verified by name.
// sessionStore is what the remote writes through: HEAD and the objects.
type sessionStore interface {
	layout.ListChainStore
}

type LayoutRemote struct {
	// sends counts the objects this remote created (segments, roots),
	// each counted before its create (storage.ChunkObjectSends).
	sends atomic.Uint64

	admission *cleanAdmission
	st        sessionStore
	r         *layout.Reader
	vol       VolumeRef
	me        layout.HolderID

	// headV11: commits write a v1.1 HEAD (SetHeadFormat, at attach), at
	// the format level headLevel (the HEAD write guard's input);
	// readV11: the HEAD last read is version 1 (HeadV11).
	headV11, readV11 atomic.Bool
	headLevel        atomic.Uint32
	levelSource      atomic.Pointer[func() uint8] // the holder's live format level (SetFormatLevelSource)

	mu      sync.Mutex
	session string
	// named: the volume was opened by name (the ref's path is the mark), settled
	// once with kindKnown; its sessions' keys and objects carry the session's g.
	named, kindKnown bool
	// snapshotOnlySession names a session used only to name the unchanged
	// committed image. Losing its answer does not invalidate engine staging
	// unless a payload was uploaded in it or the observed image changed.
	snapshotOnlySession string
	// visible is the HEAD generation the engine sees: it moves with this
	// remote's commits and with writes of anyone else, never with this
	// remote's own Begin, Abort or cleaning; ownGen is HEAD's generation
	// after this remote's last own write.
	visible, ownGen uint64
	// seen is the image HEAD named when visible was last set: a write of
	// anyone else that leaves it equal (a snapshot delete, retention, a
	// dependent added) does not move visible.
	seen imageTuple
	// forceView moves visible at the next HEAD read even when the image is
	// unchanged: this remote's session ended without its commit, so what
	// the engine staged in it is void and must be dropped.
	forceView bool
	// abandoned is set by the engine when a cut ends without a commit
	// (Abort): the next call drops the session and the pending name.
	abandoned atomic.Bool
	// dropped is set by the engine's Abort: it dropped its staged uploads,
	// so none of them waits for a commit any more (uncommitted).
	dropped atomic.Bool
	// checked is the commit whose object check passed (CheckCommit), in
	// that open session: the expected version and next HEAD it was asked
	// for, and its prepared request (manifests, root and segments written,
	// plan). CASHead reuses that preparation and skips the lookups only for
	// a call of exactly that session, version and next HEAD, on every
	// attempt of that session. A new session has a new id, so it never
	// matches.
	checked struct {
		session  string
		expected storage.ChunkHeadVersion
		next     storage.ChunkHead
		delta    bool
		changes  map[uint64]*storage.ChunkRef // a commit by change's changes
		req      layout.CommitRequest
	}
	pending *pendingSnapshot
	// snapErr is why the last commit could not name its snapshot (the cut
	// itself committed unnamed); TakeSnapshotErr hands it to the request.
	snapErr error
	// cleaning is this process's open cleaning: its session and the way to
	// end it early, so a cut or a stop never waits on it or fails busy.
	cleaning    string
	cleanCancel context.CancelFunc
	cleanDone   chan struct{}
	lastCommit  layout.Head
	// uncommitted: an upload since the last cut's commit. The cleaning waits
	// for that commit: between two requests of one long cut HEAD is idle, and
	// a staged upload no root names yet must stay for the commit to adopt.
	uncommitted bool
	cat         *BCatalog // for BindHead
}

type pendingSnapshot struct {
	name string
	meta layout.SnapshotMeta
	// from is the log position of the last write acknowledged when the
	// name was set: only a commit at or past it may record the name.
	from uint64
}

// ProbeSnapshots reads only the snapshot names for maintenance scheduling. A
// nil set means skipped: never wait behind a runtime call or probe inside an
// open cut/cleaning. Holding mu across the read keeps a new local activity from
// opening between the idle check and the read. This neither rolls back activity
// nor changes the engine view; the cleaning kernel remains the safety gate.
func (l *LayoutRemote) ProbeSnapshots(ctx context.Context) (map[string]struct{}, error) {
	if !l.mu.TryLock() {
		return nil, nil
	}
	defer l.mu.Unlock()
	if l.session != "" || l.cleaning != "" {
		return nil, nil
	}
	h, found, err := l.st.ReadHead(ctx)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, layout.ErrHeadAbsent
	}
	names := make(map[string]struct{}, len(h.Snapshots))
	for name := range h.Snapshots {
		names[name] = struct{}{}
	}
	return names, nil
}

var (
	_ storage.ChunkRemote          = (*LayoutRemote)(nil)
	_ storage.ChunkKeyer           = (*LayoutRemote)(nil)
	_ storage.ChunkCommitChecker   = (*LayoutRemote)(nil)
	_ storage.ChunkHeadStepBounder = (*LayoutRemote)(nil)
	_ storage.ChunkHeadRootReader  = (*LayoutRemote)(nil)
)

// NewLayoutRemote returns the remote of volume v for the holder me (the
// line its Start claimed).
// The layout remote implements the whole seam, the commit by change
// included (a required method, never an optional capability).
var (
	_ storage.ChunkRemote        = (*LayoutRemote)(nil)
	_ storage.ChunkCommitChecker = (*LayoutRemote)(nil)
)

func NewLayoutRemote(cat *BCatalog, v VolumeRef, me layout.HolderID) (*LayoutRemote, error) {
	if me.Epoch == 0 || me.Holder == "" || me.ClaimID == "" {
		return nil, errors.New("chunkstore: layout remote needs the holder's epoch, holder and claim id")
	}
	st, r, err := cat.open(v)
	if err != nil {
		return nil, err
	}
	return &LayoutRemote{st: st, r: r, vol: v, me: me, admission: &cat.cleaningCursor(v).admission, cat: cat}, nil
}

// activityName names a session or clean batch by the generation its begin
// write produces (Block 1.2): no drawn id.
func activityName(prefix string, gen uint64) string { return prefix + strconv.FormatUint(gen, 10) }

// BindHead binds this process to the record at h, the HEAD its own accepted
// claim or restart write produced (Block 1.2 rule 1); it returns the unbind.
func (l *LayoutRemote) BindHead(h layout.Head) func() { return l.cat.BindVolume(l.vol, h) }

// BindHeadLost is BindHead that also returns the binding's own loss; the
// release reports when the binding's settlement has ended.
func (l *LayoutRemote) BindHeadLost(h layout.Head) (release func() <-chan struct{}, lost func() error) {
	return l.cat.BindVolumeLost(l.vol, h)
}

// SetSnapshot names the snapshot the next commit at or past position from
// records, with its retention facts: from is the last written log position
// when the attempt ran (the caller's NextLSN()-1), so every write up to it
// is in the image. It is held in memory only: a holder crash drops it, and
// the resumed attempt passes the position it finds after recovery. A commit
// before it (a cut already past its barrier) commits unnamed and leaves the
// name pending for the request's own cut; the commit that records it
// consumes it.
func (l *LayoutRemote) SetSnapshot(name string, meta layout.SnapshotMeta, from uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pending = &pendingSnapshot{name: name, meta: meta, from: from}
}

// DropSnapshot withdraws a pending snapshot name whose request gave up (its
// cut failed): the name never rides onto a later cut, which would name an
// image the requester was told was not taken. A cut that keeps its session
// for a retry does not drop it by itself.
func (l *LayoutRemote) DropSnapshot() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pending = nil
}

// layoutKeyPrefix marks a key that is a layout reference.
const layoutKeyPrefix = "layout:"

// LayoutKey is the engine key of a layout reference.
func LayoutKey(ref layout.Ref) string {
	return layoutKeyPrefix + ref.Owner + ":" + ref.OwnerID.String() + ":" + ref.Chunk.String()
}

// ParseLayoutKey parses LayoutKey's form.
func ParseLayoutKey(key string) (layout.Ref, error) {
	rest, ok := strings.CutPrefix(key, layoutKeyPrefix)
	parts := strings.Split(rest, ":")
	if !ok || len(parts) != 3 {
		return layout.Ref{}, fmt.Errorf("%w: %q is not a layout key", storage.ErrChunkKeyInvalid, key)
	}
	id, err := layout.ParseVolumeID(parts[1])
	if err != nil {
		return layout.Ref{}, fmt.Errorf("%w: %q: %w", storage.ErrChunkKeyInvalid, key, err)
	}
	name, err := layout.ParseChunkName(parts[2])
	if err != nil {
		return layout.Ref{}, fmt.Errorf("%w: %q: %w", storage.ErrChunkKeyInvalid, key, err)
	}
	ref := layout.Ref{Owner: parts[0], OwnerID: id, Chunk: name}
	// One key per reference: a key that does not round-trip (an uppercase
	// id, a padded index, ...) or names no volume is not a layout key.
	if id.IsZero() || parts[0] == "" || LayoutKey(ref) != key {
		return layout.Ref{}, fmt.Errorf("%w: %q is not a canonical layout key", storage.ErrChunkKeyInvalid, key)
	}
	return ref, nil
}

// ChunkKey names the key of this volume's chunk idx whose bytes hash to sum.
// On an object-named volume the key carries the open session's g: it is
// made only after that session's begin was accepted (none open: no g, and
// the upload is refused).
func (l *LayoutRemote) ChunkKey(idx uint64, sum [32]byte) string {
	ref := l.own(idx, sum)
	l.mu.Lock()
	if l.named {
		ref.Chunk.SessionGen = keyGen(l.session)
	}
	l.mu.Unlock()
	return LayoutKey(ref)
}

// KeyInSession reports whether a key the engine staged may be committed in
// the open session: always on an unnamed volume; on an object-named one only
// a key naming the open session (an ended session's object is uploaded
// again, never adopted).
func (l *LayoutRemote) KeyInSession(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.takeAbandonLocked() // an abandoned session is ended for its keys too
	if !l.named {
		return true
	}
	ref, err := ParseLayoutKey(key)
	g, gerr := sessionGen(l.session)
	return err == nil && gerr == nil && ref.Chunk.SessionGen == g
}

// SessionsNeedNoYield is storage.ChunkSessionKeeper: on an object-named
// volume cleaning never waits for a session, so the maintenance streak never
// yields one to it.
func (l *LayoutRemote) SessionsNeedNoYield() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.named
}

// sessionGen is the g a session's name carries (s-<g>, g >= 1). Any other
// name (none, malformed, g 0) is an error, never a default: a g names
// objects (chunk keys, segments, roots) and 0 would name the unnamed form or
// the birth's empty image.
func sessionGen(session string) (uint64, error) {
	g, ok := strings.CutPrefix(session, "s-")
	n, err := strconv.ParseUint(g, 10, 64)
	if !ok || err != nil || n == 0 || activityName("s-", n) != session {
		return 0, fmt.Errorf("%w: session %q names no generation", layout.ErrMalformed, session)
	}
	return n, nil
}

// keyGen is the g a chunk key of session carries: 0 (the unnamed form, which
// an object-named volume's upload refuses before any write) when the
// session names none.
func keyGen(session string) uint64 {
	g, _ := sessionGen(session)
	return g
}

// volumeKindLocked settles, once, whether the volume is named: it is if its
// ref was opened by name (the path is the mark). A volume object of the old
// named layout (format 2) under an unnamed ref is refused.
func (l *LayoutRemote) volumeKindLocked(ctx context.Context) error {
	if l.kindKnown {
		return nil
	}
	if l.vol.named {
		l.named, l.kindKnown = true, true
		return nil
	}
	vs, ok := l.st.(interface {
		ReadVolumeRecord(context.Context) (layout.Volume, bool, error)
	})
	if !ok { // a store without a VOLUME record (tests): unnamed
		l.kindKnown = true
		return nil
	}
	v, found, err := vs.ReadVolumeRecord(ctx)
	if err != nil {
		return layoutRemoteErr(err)
	}
	if found && v.Named() {
		return fmt.Errorf("%w: %s holds a volume object of the old named layout", ErrNamedVolume, l.vol.Name)
	}
	l.kindKnown = true
	return nil
}

func (l *LayoutRemote) own(idx uint64, sum [32]byte) layout.Ref {
	return layout.Ref{Owner: l.vol.Name, OwnerID: l.vol.ID, Chunk: layout.ChunkName{Index: idx, Hash: sum}}
}

// openSessionLocked opens this cut's session if none is open: a session of
// this holder left open by a crash is rolled back first.
func (l *LayoutRemote) openSessionLocked(ctx context.Context) error {
	if l.session != "" {
		return nil
	}
	_, err := l.beginSessionLocked(ctx)
	return err
}

// beginAfterReadHook, tests only: after the cut's read of the record, before
// its begin's transition.
var beginAfterReadHook func()

// beginSessionLocked opens a new session (no session is open) and returns
// the HEAD its begin wrote.
func (l *LayoutRemote) beginSessionLocked(ctx context.Context) (layout.Head, error) {
	// Preserve own-cleaner cancellation/join before waiting on another batch.
	// Its cancellation prevents that pass from re-entering while we join it.
	if err := l.stopCleaningLocked(ctx); err != nil {
		return layout.Head{}, err
	}
	if l.admission != nil {
		done, err := l.admission.publisher(ctx)
		if err != nil {
			return layout.Head{}, layoutRemoteErr(err)
		}
		defer done()
	}
	if err := l.volumeKindLocked(ctx); err != nil {
		return layout.Head{}, err
	}
	// A session this holder finds open on the record is rolled back, whoever
	// opened it (a begin of this process whose reply was lost included: the
	// binding settled that write; nothing here takes its session up).
	h0, err := l.rollBackLocked(ctx)
	if err != nil {
		return layout.Head{}, err
	}
	if hook := beginAfterReadHook; hook != nil {
		hook()
	}
	// Block 1.2: a session draws no id; its name is the generation its
	// begin produces. On a named volume its objects carry that number and the
	// cleaning judges them by it, so the name is the kernel's: derived from the
	// record the begin's conditional write is built on, never from the reading
	// above (another write of this holder may land between the two).
	s := ""
	if !l.named {
		s = activityName("s-", h0.Gen+1)
	}
	write, cancel, err := sessionHeadWrite(ctx)
	if err != nil {
		return layout.Head{}, err
	}
	h, err := layout.RunBegin(write, l.st, l.me, s)
	cancel()
	if err != nil {
		return layout.Head{}, layoutRemoteErr(err)
	}
	l.session, l.ownGen = h.Activity.Session, h.Gen // the ACCEPTED record's session, and no other
	return h, nil
}

// rollBackLocked rolls back a session of this holder that HEAD shows open
// but this process does not hold (it died with the process, its begin's
// reply was lost, or the engine dropped it), and returns HEAD. It never
// takes such a session up: the session a cut works in is the one its own
// begin's accepted record names.
func (l *LayoutRemote) rollBackLocked(ctx context.Context) (layout.Head, error) {
	// Within an attach every object call here (the HEAD read, a rollback's
	// writes) carries its own bound, as each manifest fetch does.
	rctx, cancel := attachFetchBound(ctx)
	h, found, err := l.st.ReadHead(rctx)
	cancel()
	if err != nil {
		return layout.Head{}, err
	}
	if !found {
		return layout.Head{}, layout.ErrHeadAbsent
	}
	l.viewLocked(h)
	mine := h.Epoch == l.me.Epoch && h.Holder == l.me.Holder && h.ClaimID == l.me.ClaimID
	switch {
	case mine && h.Activity.Kind == layout.ActSnap && h.Activity.Session != l.session:
		actx, cancel := attachFetchBound(ctx)
		h, err = layout.RunAbort(actx, l.st, l.me, h.Activity.Session, layout.CauseSessionRollback)
		cancel()
		if err != nil {
			return layout.Head{}, layoutRemoteErr(err)
		}
		l.ownGen = h.Gen
	case mine && h.Activity.Kind == layout.ActClean && h.Activity.Session != l.cleaning:
		actx, cancel := attachFetchBound(ctx)
		h, err = layout.RunEndClean(actx, l.st, l.me, h.Activity.Session, layout.CauseSessionRollback)
		cancel()
		if err != nil {
			return layout.Head{}, layoutRemoteErr(err)
		}
		l.ownGen = h.Gen
	}
	return h, nil
}

// Put stores the chunk under its content name in this cut's session; it
// returns only once the object entry exists.
func (l *LayoutRemote) Put(ctx context.Context, key string, data []byte) error {
	return l.PutPaced(ctx, key, data, nil)
}

// PutPaced is Put that calls beforeSend with the chunk's size only when the
// bytes are sent (the object is absent), not for a chunk already stored.
func (l *LayoutRemote) PutPaced(ctx context.Context, key string, data []byte, beforeSend func(context.Context, int) error) error {
	ref, err := ParseLayoutKey(key)
	if err != nil {
		return err
	}
	l.mu.Lock()
	l.takeAbandonLocked()
	if err := l.volumeKindLocked(ctx); err != nil {
		l.mu.Unlock()
		return err
	}
	named := l.named
	content := layout.NameChunk(ref.Chunk.Index, data)
	content.SessionGen = ref.Chunk.SessionGen
	if ref.OwnerID != l.vol.ID || ref.Chunk != content || named != (ref.Chunk.SessionGen != 0) {
		l.mu.Unlock()
		return fmt.Errorf("%w: %q is not this volume's name for these bytes", storage.ErrChunkKeyInvalid, key)
	}
	if g, gerr := sessionGen(l.session); named && (gerr != nil || ref.Chunk.SessionGen != g) {
		// A key is made only after its session's begin was accepted, and
		// names that session: an upload never opens a session for it.
		l.mu.Unlock()
		return fmt.Errorf("%w: %q names session g%d; the open session is %q", storage.ErrChunkKeyInvalid, key, ref.Chunk.SessionGen, l.session)
	}
	if err := l.openSessionLocked(ctx); err != nil {
		l.mu.Unlock()
		return err
	}
	session := l.session
	// An upload of this session starts: the cleaning waits for the commit
	// that names it (or the engine dropping it), even if the session ends
	// during the send.
	l.uncommitted = true
	l.mu.Unlock()
	// Pacing and payload I/O do not serialize the upload workers or HEAD
	// reads. Keep this upload's session even if it ends during the send:
	// the next commit adopts an object of an ended session of this volume
	// (an object-named volume's never does: its objects are created once).
	if named {
		return layoutRemoteErr(layout.WriteObjectOnce(ctx, l.st, ref.Chunk.Path(), data, session, beforeSend))
	}
	return layoutRemoteErr(layout.EnsureObjectPaced(ctx, l.st, ref.Chunk.Path(), data, session, beforeSend))
}

// Get reads a chunk by its key through the volume's reader: the owner's
// directory, its VOLUME id checked, the bytes checked against the name.
func (l *LayoutRemote) Get(ctx context.Context, key string) ([]byte, error) {
	ref, err := ParseLayoutKey(key)
	if err != nil {
		return nil, err
	}
	b, err := l.r.ReadRef(ctx, ref)
	return b, layoutRemoteErr(err)
}

// GetHead reads HEAD as the engine's view: the generation the engine last
// saw (the one before this process's open session), the position, and the
// current root resolved to the chunk map. A session of this holder left
// open by a crash is rolled back first.
func (l *LayoutRemote) GetHead(ctx context.Context) (storage.ChunkHead, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	h, out, err := l.headIdentityLocked(ctx)
	if err != nil || h.Current == nil {
		return out, err
	}
	m, err := l.manifest(ctx, *h.Current)
	if err != nil {
		return storage.ChunkHead{}, err
	}
	// Within an attach the conversion reports its completed entries too.
	af, _ := storage.AttachFetchFrom(ctx)
	var pending uint64
	for idx, ref := range m {
		out.Chunks[idx] = storage.ChunkRef{Key: LayoutKey(ref), SHA256: ref.Chunk.Hash, Encoding: "full"}
		if af.Done != nil {
			if pending++; pending == 256 {
				af.Done(pending)
				pending = 0
			}
		}
	}
	if af.Done != nil && pending > 0 {
		af.Done(pending)
	}
	return out, nil
}

// GetHeadRoot is GetHead without the manifest (storage.ChunkHeadRootReader):
// the same view of HEAD, its generation token, epoch, holder, position and
// state, after the same rollback and refusals, with no chunk listed. It reads
// HEAD only, never a root or a segment, so it does not grow with the volume.
// The token changes whenever HEAD's root does, so a caller that kept the
// chunks of a HEAD with the same token still has them.
func (l *LayoutRemote) GetHeadRoot(ctx context.Context) (storage.ChunkHead, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, out, err := l.headIdentityLocked(ctx)
	out.Chunks = nil
	return out, err
}

// headIdentityLocked reads HEAD as the engine's view, without its manifest:
// the rollback of a session this process does not hold, the deleted and
// other-claim refusals, and HEAD's identity (Chunks empty).
func (l *LayoutRemote) headIdentityLocked(ctx context.Context) (layout.Head, storage.ChunkHead, error) {
	l.takeAbandonLocked()
	h, err := l.rollBackLocked(ctx)
	if err != nil {
		return layout.Head{}, storage.ChunkHead{}, err
	}
	if h.State == layout.StateDeleting || h.State == layout.StateDeleted {
		return layout.Head{}, storage.ChunkHead{}, storage.ErrChunkHeadDeleted
	}
	// Another claim at this holder's own epoch is another owner of HEAD: the
	// head the engine sees carries no claim id, so it must not read as its own.
	if h.Epoch == l.me.Epoch && h.Holder == l.me.Holder && h.ClaimID != l.me.ClaimID {
		return layout.Head{}, storage.ChunkHead{}, fmt.Errorf("%w: HEAD is held by %s at epoch %d (claim %q)", storage.ErrChunkLayerFenced, h.Holder, h.Epoch, h.ClaimID)
	}
	l.readV11.Store(h.Version >= layout.HeadVersion1)
	out := storage.ChunkHead{Gen: l.visible, Epoch: h.Epoch, Holder: h.Holder, RemoteLSN: h.Position, Chunks: map[uint64]storage.ChunkRef{}, State: "active"}
	if h.State == layout.StateDetached {
		out.State = "detached"
		out.DetachedBy = &storage.ChunkDetachedBy{Holder: h.Holder, Epoch: h.Epoch, Gen: h.Gen}
	}
	return h, out, nil
}

// manifest is the chunk map root names. Within an attach (ctx carries
// storage.AttachFetch) it is read fetch by fetch: the root and each segment
// under their own bound, each completed segment reported as progress, and
// no bound on the read as a whole (the segment count grows with the volume).
func (l *LayoutRemote) manifest(ctx context.Context, rn layout.RootName) (map[uint64]layout.Ref, error) {
	defer storage.MeasureCutWork(ctx, storage.CutManifestRead)()
	m := map[uint64]layout.Ref{}
	err := walkSegments(ctx, l.r, rn, func(_ uint64, seg map[uint64]layout.Ref) error {
		for idx, ref := range seg {
			m[idx] = ref
		}
		return nil
	})
	if err != nil {
		return nil, layoutRemoteErr(err)
	}
	return m, nil
}

// walkSegments reads root rn and then each segment it names, one at a time,
// handing each to fn (its shard and its references by chunk index): the
// root and every segment, each read counted; within an attach each fetch is
// bounded by the attach's fetch bound and the completed references are
// reported. Only one segment is held at a time.
func walkSegments(ctx context.Context, r *layout.Reader, rn layout.RootName, fn func(shard uint64, seg map[uint64]layout.Ref) error) error {
	af, attach := storage.AttachFetchFrom(ctx)
	fetchCtx := func() (context.Context, context.CancelFunc) {
		if attach && af.Bound > 0 {
			return context.WithTimeout(ctx, af.Bound)
		}
		return context.WithCancel(ctx)
	}
	c, cancel := fetchCtx()
	img, err := r.Open(c, rn)
	cancel()
	if err != nil {
		return err
	}
	storage.CountCutWork(ctx, storage.CountRootReads, 1)
	for _, sh := range img.Shards() {
		c, cancel := fetchCtx()
		seg, _, err := img.Segment(c, sh)
		cancel()
		if err != nil {
			return err
		}
		storage.CountCutWork(ctx, storage.CountSegmentReads, 1)
		if err := fn(sh, seg.Chunks); err != nil {
			return err
		}
		if attach && af.Done != nil {
			af.Done(uint64(len(seg.Chunks)))
		}
	}
	return nil
}

// boundedManifest is the whole manifest of rn read under an attach's fetch
// bound af (walkSegments within that attach).
func boundedManifest(ctx context.Context, r *layout.Reader, rn layout.RootName, af storage.AttachFetch) (map[uint64]layout.Ref, error) {
	m := map[uint64]layout.Ref{}
	err := walkSegments(storage.WithAttachFetch(ctx, af), r, rn, func(_ uint64, seg map[uint64]layout.Ref) error {
		for idx, ref := range seg {
			m[idx] = ref
		}
		return nil
	})
	return m, err
}

// The layer's v1.1 attach reads HEAD through it segment by segment.
var _ storage.ChunkSegmentReader = (*LayoutRemote)(nil)

// EachSegment is GetHead one segment at a time (storage.ChunkSegmentReader):
// HEAD's identity as GetHead returns it (no chunk listed), and fn called for
// each segment HEAD's root names with its chunk range [first, end) (a
// shard's range: the caller clamps it to its volume) and its references.
// Only one segment is held at a time. A HEAD with no image calls fn never.
func (l *LayoutRemote) EachSegment(ctx context.Context, fn func(first, end uint64, refs map[uint64]storage.ChunkRef) error) (storage.ChunkHead, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	h, out, err := l.headIdentityLocked(ctx)
	out.Chunks = nil
	if err != nil || h.Current == nil {
		return out, err
	}
	err = walkSegments(ctx, l.r, *h.Current, func(shard uint64, seg map[uint64]layout.Ref) error {
		refs := make(map[uint64]storage.ChunkRef, len(seg))
		for idx, ref := range seg {
			refs[idx] = storage.ChunkRef{Key: LayoutKey(ref), SHA256: ref.Chunk.Hash, Encoding: "full"}
		}
		return fn(shard*layout.ShardSize, (shard+1)*layout.ShardSize, refs)
	})
	if err != nil {
		return storage.ChunkHead{}, layoutRemoteErr(err)
	}
	return out, nil
}

// attachFetchBound bounds one object call of an attach's manifest read by
// the AttachFetch bound ctx carries; without one it is ctx unchanged.
func attachFetchBound(ctx context.Context) (context.Context, context.CancelFunc) {
	if af, ok := storage.AttachFetchFrom(ctx); ok && af.Bound > 0 {
		return context.WithTimeout(ctx, af.Bound)
	}
	return context.WithCancel(ctx)
}

// CASHead commits next as this cut's session: the root of next's chunk
// map, position next.RemoteLSN, detached when next is, and the pending
// snapshot name. It uses the engine view from before this session's Begin.
// A concurrent operator-only HEAD update is rebased with a bounded retry;
// a foreign claim or detached/deleted state remains a final refusal.
// prepareCommitLocked reads HEAD and builds next's commit request in the
// open session, its root and segments written (CASHead and CheckCommit).
//
// A commit by change (delta: CASHeadDelta, CheckCommitDelta) reads HEAD's
// current root and the previous segment of each changed shard only, and
// writes the changed shards' new segments and the root; its plan is built
// here and carried in the request.
func (l *LayoutRemote) prepareCommitLocked(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead, delta bool, changes map[uint64]*storage.ChunkRef) (layout.Head, layout.CommitRequest, bool, error) {
	l.takeAbandonLocked()
	if expected.Epoch != l.me.Epoch || next.Epoch != l.me.Epoch {
		return layout.Head{}, layout.CommitRequest{}, false, storage.ErrChunkHeadPrecondition
	}
	h, found, err := l.st.ReadHead(ctx)
	if err != nil {
		return layout.Head{}, layout.CommitRequest{}, false, err
	}
	if !found {
		return layout.Head{}, layout.CommitRequest{}, false, layout.ErrHeadAbsent
	}
	l.viewLocked(h)
	if expected.Gen != l.visible {
		return layout.Head{}, layout.CommitRequest{}, false, storage.ErrChunkHeadPrecondition
	}
	if l.isCheckedLocked(expected, next, delta, changes) {
		// The checked commit, in its still open session: its manifests, root
		// and segments are already prepared and its plan built.
		return h, l.checked.req, true, nil
	}
	if err := l.volumeKindLocked(ctx); err != nil {
		return layout.Head{}, layout.CommitRequest{}, false, err
	}
	if l.named && !delta {
		return layout.Head{}, layout.CommitRequest{}, false, fmt.Errorf("%w: an object-named volume commits by change only", storage.ErrChunkKeyInvalid)
	}
	var prev, nextM map[uint64]layout.Ref
	var d layout.CommitDelta
	if delta {
		d, err = l.deltaLocked(ctx, h, changes)
	} else {
		prev, nextM, err = l.manifests(ctx, h, next)
	}
	if err != nil {
		return layout.Head{}, layout.CommitRequest{}, false, err
	}
	if l.session == "" {
		// No upload of this cut opened its session (every chunk was staged
		// in an earlier one, which a timed-out request aborted): open it
		// here and check the commit against the HEAD the begin wrote. On an
		// object-named volume an ended session's object is never adopted:
		// unless every change is the base's, the commit is refused here,
		// before any write.
		if l.named {
			if err := layout.CheckByPosition(d, 0); err != nil {
				return layout.Head{}, layout.CommitRequest{}, false, err
			}
		}
		if h, err = l.beginSessionLocked(ctx); err != nil {
			return layout.Head{}, layout.CommitRequest{}, false, err
		}
	}
	req := layout.CommitRequest{Session: l.session, Prev: prev, Next: nextM, Position: next.RemoteLSN, State: layout.StateLive, V11: l.manifestSizesV11()}
	if delta {
		if l.named {
			g, err := sessionGen(l.session)
			if err != nil {
				return layout.Head{}, layout.CommitRequest{}, false, err
			}
			d.SessionGen = g
		}
		plan, err := layout.PlanCommit(l.vol.Name, layout.CommitRequest{Delta: &d}, true)
		if err != nil {
			return layout.Head{}, layout.CommitRequest{}, false, layoutRemoteErr(err)
		}
		if err := l.writeDeltaRootLocked(ctx, plan); err != nil {
			return layout.Head{}, layout.CommitRequest{}, false, err
		}
		req.Delta, req.Plan = &d, &plan
		if l.manifestSizesV11() {
			if req.ManifestBytes, err = deltaManifestSize(h.CurrentBytes, d, plan); err != nil {
				return layout.Head{}, layout.CommitRequest{}, false, err
			}
		}
	} else {
		size, err := l.writeRootLocked(ctx, nextM)
		if err != nil {
			return layout.Head{}, layout.CommitRequest{}, false, err
		}
		if l.manifestSizesV11() {
			req.ManifestBytes = &size
		}
	}
	if next.State == "detached" {
		req.State = layout.StateDetached
	}
	return h, req, false, nil
}

// CheckCommit runs the object check of next's commit (every new chunk,
// segment and root written by this session and unmarked) with ctx, the
// cut's budget, before the bounded HEAD update. It runs after the cut's
// last upload, in the same open session; it writes no HEAD. On success
// CASHead skips those lookups for this (session, root). A failed check
// leaves the session open for a retry.
func (l *LayoutRemote) CheckCommit(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead) error {
	return l.checkCommit(ctx, expected, next, false, nil)
}

// CheckCommitDelta is CheckCommit of the commit by change CASHeadDelta
// makes with the same arguments: it reads, writes and looks up only what
// the change touches.
func (l *LayoutRemote) CheckCommitDelta(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead, changes map[uint64]*storage.ChunkRef) error {
	return l.checkCommit(ctx, expected, next, true, changes)
}

func (l *LayoutRemote) checkCommit(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead, delta bool, changes map[uint64]*storage.ChunkRef) error {
	if delta {
		next.Chunks, next.Segments = nil, nil // a commit by change names its identity only
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.takeAbandonLocked()
	if l.isCheckedLocked(expected, next, delta, changes) {
		// Already checked in this open session (a re-proposal after an
		// unknown outcome): the check holds for every attempt of the
		// session, and redoing it would look up every object again.
		return nil
	}
	l.clearCheckedLocked()
	h, req, _, err := l.prepareCommitLocked(ctx, expected, next, delta, changes)
	if err != nil {
		return err
	}
	if req.Plan == nil {
		plan, err := layout.PlanCommit(l.vol.Name, req, true)
		if err != nil {
			return err
		}
		req.Plan = &plan
	}
	if err := layout.CheckCommitObjects(ctx, h, cutVerificationObjects{l.st}, l.vol.Name, l.me, req); err != nil {
		if errors.Is(err, layout.ErrNotPrepared) {
			l.forceView = true // as CASHead: the re-read drops what the ended session staged
			return fmt.Errorf("%w: %w", storage.ErrChunkHeadPrecondition, err)
		}
		return layoutRemoteErr(err)
	}
	l.checked.session, l.checked.expected, l.checked.next, l.checked.req = req.Session, expected, cloneChunkHead(next), req
	l.checked.delta, l.checked.changes = delta, cloneChanges(changes)
	return nil
}

// cloneChanges copies a commit by change's changes, so a later change by
// the caller cannot make another commit compare equal.
func cloneChanges(c map[uint64]*storage.ChunkRef) map[uint64]*storage.ChunkRef {
	if c == nil {
		return nil
	}
	out := make(map[uint64]*storage.ChunkRef, len(c))
	for i, r := range c {
		if r != nil {
			v := *r
			r = &v
		}
		out[i] = r
	}
	return out
}

// cloneChunkHead copies h with its maps and pointer, so a later change by
// the caller to what it passed cannot make another next HEAD compare equal.
func cloneChunkHead(h storage.ChunkHead) storage.ChunkHead {
	if h.Chunks != nil {
		c := make(map[uint64]storage.ChunkRef, len(h.Chunks))
		for i, r := range h.Chunks {
			c[i] = r
		}
		h.Chunks = c
	}
	if h.Segments != nil {
		c := make(map[uint64]storage.ChunkSegment, len(h.Segments))
		for i, sg := range h.Segments {
			c[i] = sg
		}
		h.Segments = c
	}
	if h.DetachedBy != nil {
		d := *h.DetachedBy
		h.DetachedBy = &d
	}
	return h
}

// commitStepLocked runs one attempt of req's commit (its plan built) as one
// HEAD step: the HEAD read, the step and the conditional write, bounded by
// the caller's step budget.
func (l *LayoutRemote) commitStepLocked(ctx context.Context, req layout.CommitRequest) (layout.Head, error) {
	step, cancel, err := sessionHeadWrite(ctx)
	if err != nil {
		return layout.Head{}, err
	}
	defer cancel()
	return layout.RunCommit(l.atFormatLevel(step), l.st, l.st, l.vol.Name, l.me, req, layout.CauseCommit)
}

// isCheckedLocked reports whether expected and next are exactly the checked
// commit, in its still open session.
func (l *LayoutRemote) isCheckedLocked(expected storage.ChunkHeadVersion, next storage.ChunkHead, delta bool, changes map[uint64]*storage.ChunkRef) bool {
	c := &l.checked
	if c.session == "" || c.session != l.session || c.expected != expected || c.delta != delta {
		return false
	}
	if delta {
		// A commit by change: its identity and changes, never the whole map.
		n := next
		n.Chunks, n.Segments = nil, nil
		return reflect.DeepEqual(c.next, n) && reflect.DeepEqual(c.changes, changes)
	}
	return reflect.DeepEqual(c.next, next)
}

// clearCheckedLocked forgets the checked commit.
func (l *LayoutRemote) clearCheckedLocked() {
	l.checked.session, l.checked.expected, l.checked.next, l.checked.req = "", storage.ChunkHeadVersion{}, storage.ChunkHead{}, layout.CommitRequest{}
	l.checked.delta, l.checked.changes = false, nil
}

// BoundsHeadStep: CASHead bounds its own HEAD step by
// storage.ChunkHeadStepBudget (storage.ChunkHeadStepBounder), so its
// preparation runs under the caller's budget.
func (l *LayoutRemote) BoundsHeadStep() bool { return true }

// headStep is the context of one HEAD step: ctx bounded by the step budget
// the caller set, or ctx itself when none is set (the caller bounds the
// whole call).
func headStep(ctx context.Context) (context.Context, context.CancelFunc) {
	if d, ok := storage.ChunkHeadStepBudget(ctx); ok {
		return context.WithTimeout(ctx, d)
	}
	return ctx, func() {}
}

// sessionHeadWrite is the context of one HEAD write of this holder's
// session (its begin or a commit). The caller's cancellation counts only
// before the write is issued, a request boundary; once issued the write is
// never cancelled mid-flight and answers within P, the step budget the
// caller set or storage.ChunkHeadOperationTimeout (CutTime r9).
func sessionHeadWrite(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	d, ok := storage.ChunkHeadStepBudget(ctx)
	if !ok {
		d = storage.ChunkHeadOperationTimeout
	}
	c, cancel := context.WithTimeout(context.WithoutCancel(ctx), d)
	return c, cancel, nil
}

func (l *LayoutRemote) CASHead(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead) (uint64, error) {
	return l.casHead(ctx, expected, next, false, nil)
}

// CASHeadDelta is CASHead by change (storage.ChunkRemote): it reads HEAD's
// current root and the changed shards' previous segments, writes their new
// segments and the root, and looks up the new chunks, the new segments and
// the root. An unchanged segment is not read, written or looked up.
func (l *LayoutRemote) CASHeadDelta(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead, changes map[uint64]*storage.ChunkRef) (uint64, error) {
	next.Chunks, next.Segments = nil, nil // a commit by change names its identity only
	return l.casHead(ctx, expected, next, true, changes)
}

func (l *LayoutRemote) casHead(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead, delta bool, changes map[uint64]*storage.ChunkRef) (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	// The checked commit's preparation is reused on every attempt of this
	// session; any other commit is prepared and planned (with its lookups)
	// here. Either way the preparation runs under ctx, the caller's budget:
	// only each attempt's HEAD step is bounded by the step budget.
	h, req, reused, err := l.prepareCommitLocked(ctx, expected, next, delta, changes)
	if err != nil {
		return 0, err
	}
	if reused {
		req.ObjectsChecked = true
	} else if req.Plan == nil {
		plan, err := layout.PlanCommit(l.vol.Name, req, true)
		if err != nil {
			return 0, layoutRemoteErr(err)
		}
		req.Plan = &plan
	}
	if l.pending != nil && next.RemoteLSN >= l.pending.from {
		if err := layout.CheckSnapshot(l.pending.name, l.pending.meta); err != nil {
			// A name or facts the commit would refuse: the cut commits
			// unnamed and the request gets the refusal.
			l.snapErr, l.pending = err, nil
		} else {
			req.Snapshot, req.Meta = l.pending.name, l.pending.meta
		}
	}
	var got layout.Head
	// An operator may change only HEAD's snapshot/dependent table between
	// Commit's read and conditional write. Re-read and retry that same image
	// with the same session; a different claim is a final fence. The bound
	// keeps a busy operator from starving the holder's cut indefinitely.
	const maxMetadataCommitAttempts = 4
	for attempt := 0; attempt < maxMetadataCommitAttempts; attempt++ {
		got, err = l.commitStepLocked(ctx, req)
		if err != nil && req.Snapshot != "" && snapshotRefusal(err) {
			// This snapshot cannot be named; the cut still commits unnamed and
			// the request gets the typed refusal.
			l.snapErr, l.pending = err, nil
			req.Snapshot, req.Meta = "", layout.SnapshotMeta{}
			got, err = l.commitStepLocked(ctx, req)
		}
		if !errors.Is(err, layout.ErrPrecondition) {
			break
		}
		step, cancel := headStep(ctx)
		cur, found, readErr := l.st.ReadHead(step)
		cancel()
		if readErr != nil {
			return 0, layoutRemoteErr(readErr)
		}
		if !found {
			return 0, storage.ErrChunkHeadDeleted
		}
		if cur.Epoch != l.me.Epoch || cur.Holder != l.me.Holder || cur.ClaimID != l.me.ClaimID {
			return 0, fmt.Errorf("%w: layout HEAD claim changed during commit", storage.ErrChunkLayerFenced)
		}
		if cur.State == layout.StateDetached {
			return 0, storage.ErrChunkLayerFenced
		}
		if cur.State == layout.StateDeleting || cur.State == layout.StateDeleted {
			return 0, storage.ErrChunkHeadDeleted
		}
		if imageOf(cur) != imageOf(h) || cur.Activity != (layout.Activity{Kind: layout.ActSnap, Session: l.session}) {
			return 0, storage.ErrChunkHeadPrecondition
		}
		l.viewLocked(cur)
	}
	if err != nil {
		if errors.Is(err, layout.ErrStaleBase) {
			return 0, storage.ErrChunkHeadPrecondition
		}
		if errors.Is(err, layout.ErrNotPrepared) {
			// An upload of an ended session (a staged pre-copy): forget the
			// engine's view so its re-read finds a newer generation and
			// drops what it staged; the retry uploads again.
			l.forceView = true
			return 0, fmt.Errorf("%w: %w", storage.ErrChunkHeadPrecondition, err)
		}
		// An unknown outcome is decided by the engine's next HEAD read,
		// which also re-derives this session from HEAD (syncSessionLocked).
		return 0, layoutRemoteErr(err)
	}
	l.session, l.snapshotOnlySession, l.lastCommit, l.uncommitted = "", "", got, false
	if req.Snapshot != "" {
		l.pending = nil // recorded; a name this commit was before stays pending
	}
	l.ownGen, l.visible, l.seen = got.Gen, got.Gen, imageOf(got)
	l.clearCheckedLocked() // the session is closed: its check covers nothing more
	return got.Gen, nil
}

// manifests are HEAD's current chunk map and next's, as layout references:
// a key the engine got from HEAD keeps its reference (also another
// volume's); a chunk the engine uploaded is this volume's by name.
func (l *LayoutRemote) manifests(ctx context.Context, h layout.Head, next storage.ChunkHead) (map[uint64]layout.Ref, map[uint64]layout.Ref, error) {
	prev := map[uint64]layout.Ref{}
	if h.Current != nil {
		m, err := l.manifest(ctx, *h.Current)
		if err != nil {
			return nil, nil, err
		}
		prev = m
	}
	nm := make(map[uint64]layout.Ref, len(next.Chunks))
	for idx, c := range next.Chunks {
		if c.Encoding != "full" {
			return nil, nil, fmt.Errorf("%w: chunk %d encoding %q (only full: the stored bytes are the logical bytes)", ErrUnsupportedEncoding, idx, c.Encoding)
		}
		ref, err := ParseLayoutKey(c.Key)
		if err != nil {
			return nil, nil, err
		}
		if ref.Chunk.Index != idx || ref.Chunk.Hash != c.SHA256 {
			return nil, nil, fmt.Errorf("%w: chunk %d key %q does not name its bytes", storage.ErrChunkKeyInvalid, idx, c.Key)
		}
		nm[idx] = ref
	}
	return prev, nm, nil
}

// deltaLocked is a commit by change's base: HEAD's current root (read, not
// its segments), the previous segment of each changed shard it names, and
// the changes as layout references (a key the engine got from HEAD keeps its
// reference; a chunk it uploaded is this volume's by name). It reads one
// root and at most one segment per changed shard.
func (l *LayoutRemote) deltaLocked(ctx context.Context, h layout.Head, changes map[uint64]*storage.ChunkRef) (layout.CommitDelta, error) {
	defer storage.MeasureCutWork(ctx, storage.CutManifestRead)()
	d := layout.CommitDelta{Changes: make(map[uint64]*layout.Ref, len(changes)), Prev: map[uint64]layout.Segment{}}
	for idx, c := range changes {
		if c == nil {
			d.Changes[idx] = nil
			continue
		}
		if c.Encoding != "full" {
			return layout.CommitDelta{}, fmt.Errorf("%w: chunk %d encoding %q (only full: the stored bytes are the logical bytes)", ErrUnsupportedEncoding, idx, c.Encoding)
		}
		ref, err := ParseLayoutKey(c.Key)
		if err != nil {
			return layout.CommitDelta{}, err
		}
		if ref.Chunk.Index != idx || ref.Chunk.Hash != c.SHA256 {
			return layout.CommitDelta{}, fmt.Errorf("%w: chunk %d key %q does not name its bytes", storage.ErrChunkKeyInvalid, idx, c.Key)
		}
		d.Changes[idx] = &ref
	}
	if h.Current == nil {
		return d, nil
	}
	img, err := l.r.Open(ctx, *h.Current)
	if err != nil {
		return layout.CommitDelta{}, layoutRemoteErr(err)
	}
	storage.CountCutWork(ctx, storage.CountRootReads, 1)
	base := *h.Current
	d.Base, d.BaseRoot = &base, img.Root()
	shards, _ := layout.ChangesByShard(d.Changes)
	for _, sh := range shards {
		seg, ok, err := img.Segment(ctx, sh)
		if err != nil {
			return layout.CommitDelta{}, layoutRemoteErr(err)
		}
		if ok {
			storage.CountCutWork(ctx, storage.CountSegmentReads, 1)
			d.Prev[sh] = seg
		}
	}
	return d, nil
}

// writeDeltaRootLocked writes a commit by change's new segments and root in
// this session, so the commit finds them prepared.
func (l *LayoutRemote) writeDeltaRootLocked(ctx context.Context, plan layout.CommitPlan) error {
	defer storage.MeasureCutWork(ctx, storage.CutSegmentWrites)()
	if l.named {
		g, err := sessionGen(l.session)
		if err != nil {
			return err
		}
		_, err = layout.PrepareRootDeltaOnce(ctx, manifestSends{l.st, &l.sends}, plan.RootObject(), plan.Segments(), l.session, g)
		return layoutRemoteErr(err)
	}
	_, err := layout.PrepareRootDelta(ctx, manifestSends{l.st, &l.sends}, plan.RootObject(), plan.Segments(), l.session)
	return layoutRemoteErr(err)
}

// writeRootLocked writes next's segments and root in this session, so the
// commit finds them prepared, and returns the manifest's size (the root and
// every segment it names).
func (l *LayoutRemote) writeRootLocked(ctx context.Context, next map[uint64]layout.Ref) (uint64, error) {
	defer storage.MeasureCutWork(ctx, storage.CutSegmentWrites)()
	root, segs, err := layout.Build(next)
	if err != nil {
		return 0, err
	}
	size, err := manifestSize(root, segs)
	if err != nil {
		return 0, err
	}
	_, err = layout.PrepareRoot(ctx, manifestSends{l.st, &l.sends}, root, segs, l.session)
	return size, layoutRemoteErr(err)
}

// SetHeadFormat is storage.ChunkHeadFormatter: the attaching layer's format
// decides whether this remote's commits write a v1.1 HEAD (version 1, the
// manifest sizes), and its format level is what each commit's HEAD write
// runs at (layout.WithFormatLevel). Set once at attach, before any commit.
func (l *LayoutRemote) SetHeadFormat(v11 bool, level uint8) bool {
	l.headV11.Store(v11)
	l.headLevel.Store(uint32(level))
	return true
}

// SetFormatLevelSource gives the remote its holder's live format level: a
// HEAD write runs at the higher of the attach's level and that one, so a
// holder that adopted a finalized level at a lease renewal writes at it
// without a restart. The attach-time HEAD format is unchanged.
func (l *LayoutRemote) SetFormatLevelSource(level func() uint8) {
	l.levelSource.Store(&level)
}

// atFormatLevel is ctx carrying this remote's format level for a HEAD write:
// the attach's, raised by the holder's live level when that is higher. This
// package's tests that force the v1.1 sizes on (manifestSizesTestOverride)
// write as a level-1 attach would.
func (l *LayoutRemote) atFormatLevel(ctx context.Context) context.Context {
	level := uint8(l.headLevel.Load())
	if src := l.levelSource.Load(); src != nil {
		level = max(level, (*src)())
	}
	if f := manifestSizesTestOverride; f != nil && f() {
		level = 1
	}
	return layout.WithFormatLevel(ctx, level)
}

// HeadV11 is storage.ChunkHeadFormatter: whether the HEAD this remote last
// read is version 1 (a v1.1 HEAD).
func (l *LayoutRemote) HeadV11() bool { return l.readV11.Load() }

// manifestSizesV11 says whether commits write the manifest sizes (v1.1 HEAD
// fields): the attaching layer's format. manifestSizesTestOverride, set by
// this package's tests only, replaces it.
func (l *LayoutRemote) manifestSizesV11() bool {
	if f := manifestSizesTestOverride; f != nil {
		return f()
	}
	return l.headV11.Load()
}

var manifestSizesTestOverride func() bool

// manifestSize is the size of a root and the segments given.
func manifestSize(root layout.Root, segs map[layout.SegName][]byte) (uint64, error) {
	rb, err := root.Encode()
	if err != nil {
		return 0, err
	}
	n := uint64(len(rb))
	for _, b := range segs {
		n += uint64(len(b))
	}
	return n, nil
}

// deltaManifestSize is a commit by change's manifest size, from the size
// HEAD names for its base (prev) with no lookups: the base root and the
// replaced segments it already read come out, the new root and the new
// segments go in. With no base every object is new; with an unknown prev
// the size stays unknown (nil) until a full commit.
func deltaManifestSize(prev *uint64, d layout.CommitDelta, plan layout.CommitPlan) (*uint64, error) {
	added, err := manifestSize(plan.RootObject(), plan.Segments())
	if err != nil {
		return nil, err
	}
	if d.Base == nil {
		return &added, nil
	}
	if prev == nil {
		return nil, nil
	}
	removed, err := manifestSize(d.BaseRoot, nil)
	if err != nil {
		return nil, err
	}
	for shard, seg := range d.Prev {
		// A touched shard whose segment came out unchanged is still named
		// by the new root: it stays in the size (and is not in the plan's
		// new segments either).
		if name, kept := plan.RootObject().Segments[shard]; kept && name == d.BaseRoot.Segments[shard] {
			continue
		}
		b, err := seg.Encode()
		if err != nil {
			return nil, err
		}
		removed += uint64(len(b))
	}
	if removed > *prev {
		return nil, nil // HEAD's size cannot have held these objects: unknown
	}
	size := *prev - removed + added
	return &size, nil
}

// manifestSends counts each root and segment object a commit actually sends
// (an acknowledged Create, with its bytes) as it completes. An object already
// present costs no Create and counts nothing; a Create whose answer is lost
// is not counted (its outcome is unknown).
type manifestSends struct {
	layout.ObjectStore
	sends *atomic.Uint64 // counted before each create: a lost reply is a send
}

// ObjectSendsIssued is the number of objects this remote has created of its
// own (segments, roots), each counted before its create.
func (l *LayoutRemote) ObjectSendsIssued() uint64 { return l.sends.Load() }

func (m manifestSends) Create(ctx context.Context, rel string, data []byte, session string) error {
	m.sends.Add(1)
	err := m.ObjectStore.Create(ctx, rel, data, session)
	if err != nil {
		return err
	}
	switch {
	case strings.HasPrefix(rel, layout.SegDir+"/"):
		storage.CountCutWork(ctx, storage.CountSegmentWrites, 1)
	case strings.HasPrefix(rel, layout.RootDir+"/"):
		storage.CountCutWork(ctx, storage.CountRootWrites, 1)
	default:
		return nil
	}
	storage.CountCutWork(ctx, storage.CountManifestBytesWritten, int64(len(data)))
	return nil
}

// Begin opens the cut's session on HEAD (the kernel's Begin), or goes on in
// the one this remote already holds open, and returns it.
func (l *LayoutRemote) Begin(ctx context.Context) (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	// After an Abort the session it dropped is rolled back first: the begin
	// that follows is under a new generation and is never the dropped session
	// (no begin takes up a session it finds open on the record). A
	// rollback whose outcome is unknown fails the begin and keeps the abort
	// owed, so no cut runs on in the old session.
	abandoned := l.abandoned.Load()
	l.takeAbandonLocked()
	if abandoned {
		if _, err := l.rollBackLocked(ctx); err != nil {
			l.abandoned.Store(true)
			return "", err
		}
	}
	if err := l.openSessionLocked(ctx); err != nil {
		return "", err
	}
	return l.session, nil
}

// Delete is not a removal path on the layout (cleaning removes names).
func (l *LayoutRemote) Delete(context.Context, string) error { return nil }

// ErrRemoteDamaged: the remote image is damaged (an object HEAD names is
// missing or does not hash to its name, or a VOLUME id does not match):
// never retried as unavailable. The block keeps serving locally; its
// backup is degraded and the operator sees the error.
var ErrRemoteDamaged = errors.New("chunkstore: the remote image is damaged")

// ErrUnsupportedEncoding: a chunk encoding other than full (the content
// name hashes the stored bytes, which must be the logical bytes).
var ErrUnsupportedEncoding = errors.New("chunkstore: unsupported chunk encoding on the layout")

// snapshotRefusal reports a commit-time refusal of the snapshot name alone
// (the name's own form is checked before the commit, CheckSnapshot).
func snapshotRefusal(err error) bool {
	return errors.Is(err, layout.ErrTooManySnapshots) || errors.Is(err, layout.ErrSnapshotExists)
}

// kernelRefusals are answers of the store (a condition failed), as opposed
// to the store not answering.
var kernelRefusals = []error{layout.ErrPrecondition, layout.ErrNotHolder, layout.ErrNoSession, layout.ErrBusy, layout.ErrDetached,
	layout.ErrVolumeDeleting, layout.ErrStaleEpoch, layout.ErrNotPrepared, layout.ErrStaleBase, layout.ErrHeadAbsent,
	layout.ErrMalformed, layout.ErrGeometryMismatch, layout.ErrTooManySnapshots, layout.ErrSnapshotExists, layout.ErrPositionBehind}

func isKernelRefusal(err error) bool {
	for _, k := range kernelRefusals {
		if errors.Is(err, k) {
			return true
		}
	}
	return false
}

// CommitPendingSnapshot names HEAD's current image with the snapshot set
// by SetSnapshot when no cut committed it (the engine had nothing to
// publish): one session, the current root and position again, the name.
// Nothing pending is a no-op. A name or facts the kernel refuses is the
// typed refusal.
func (l *LayoutRemote) CommitPendingSnapshot(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.takeAbandonLocked()
	if l.pending == nil {
		return nil
	}
	p := l.pending
	if err := layout.CheckSnapshot(p.name, p.meta); err != nil {
		l.pending = nil
		return err
	}
	if err := l.openSessionLocked(ctx); err != nil {
		return err
	}
	h, found, err := l.st.ReadHead(ctx)
	if err != nil {
		return layoutRemoteErr(err)
	}
	if !found {
		return layout.ErrHeadAbsent
	}
	l.viewLocked(h)
	if h.Position < p.from {
		// HEAD's image is older than the request: naming it would leave out
		// writes acknowledged before the request.
		return fmt.Errorf("%w: HEAD at position %d is before the snapshot request's %d", storage.ErrChunkHeadPrecondition, h.Position, p.from)
	}
	req := layout.CommitRequest{Session: l.session, Position: h.Position, State: layout.StateLive, Snapshot: p.name, Meta: p.meta, V11: l.manifestSizesV11()}
	var plan layout.CommitPlan
	if err := l.volumeKindLocked(ctx); err != nil {
		return err
	}
	if l.named {
		// A snapshot always commits ONE FRESH root written by its own
		// session, with no change or with some, empty or not: it never
		// names an existing root (the birth's empty image included).
		d, err := l.deltaLocked(ctx, h, nil)
		if err != nil {
			return err
		}
		if d.SessionGen, err = sessionGen(l.session); err != nil {
			return err
		}
		req.Delta = &d
		if plan, err = layout.PlanCommit(l.vol.Name, req, true); err != nil {
			return layoutRemoteErr(err)
		}
		if err := l.writeDeltaRootLocked(ctx, plan); err != nil {
			return err
		}
		if l.manifestSizesV11() {
			// HEAD's size for its root stays (unknown stays unknown); the
			// first root's size is its own.
			if d.Base != nil && h.CurrentBytes != nil {
				size := *h.CurrentBytes
				req.ManifestBytes = &size
			} else if d.Base == nil {
				if req.ManifestBytes, err = deltaManifestSize(nil, d, plan); err != nil {
					return err
				}
			}
		}
	} else {
		m := map[uint64]layout.Ref{}
		if h.Current != nil {
			if m, err = l.manifest(ctx, *h.Current); err != nil {
				return err
			}
		}
		size, err := l.writeRootLocked(ctx, m)
		if err != nil {
			return err
		}
		req.Prev, req.Next = m, m
		if l.manifestSizesV11() {
			req.ManifestBytes = &size
		}
		// As for a cut's commit, the plan and the object check run under the
		// caller's budget, before the HEAD step; only that step is bounded by P.
		plan, err = layout.PlanCommit(l.vol.Name, req, true)
	}
	if err == nil {
		req.Plan = &plan
		err = layout.CheckCommitObjects(ctx, h, cutVerificationObjects{l.st}, l.vol.Name, l.me, req)
	}
	var got layout.Head
	if err == nil {
		req.ObjectsChecked = true
		write, cancel, werr := sessionHeadWrite(ctx)
		if werr != nil {
			return werr
		}
		got, err = layout.RunCommit(l.atFormatLevel(write), l.st, l.st, l.vol.Name, l.me, req, layout.CauseSnapshotUnchanged)
		cancel()
	}
	if err != nil {
		if snapshotRefusal(err) {
			l.pending = nil
			return err
		}
		if !l.uncommitted {
			l.snapshotOnlySession = l.session
		}
		return layoutRemoteErr(err)
	}
	// The image is the one the engine already holds (same root and
	// position): an own write that leaves the engine's view where it is.
	// On a volume never cut it is HEAD's first root (the empty image): seen
	// takes it too, so a later write by anyone else that leaves this image
	// in place does not move visible under the engine's base.
	l.session, l.snapshotOnlySession, l.pending, l.lastCommit = "", "", nil, got
	l.ownGen, l.seen = got.Gen, imageOf(got)
	return nil
}

// TakeSnapshotErr returns, and clears, why the last commit could not name
// its snapshot (nil when it did, or none was asked).
func (l *LayoutRemote) TakeSnapshotErr() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	err := l.snapErr
	l.snapErr = nil
	return err
}

// The outcomes of AbortOpenSession.
const (
	SessionDetached = "detached" // HEAD is this holder's detached commit: the stop is done
	SessionAborted  = "aborted"  // an open session of this holder was rolled back
	SessionIdle     = "idle"     // nothing of this holder was open
)

// AbortOpenSession settles this holder's open transaction before a stop
// resumes serving or retries. It takes no lock of the remote, so it never
// waits behind a commit in flight (the very one it may abort) and honours
// ctx; the kernel's conditional writes decide between them: an abort that
// lands first makes the commit's update fail, a commit that lands first is
// what HEAD then reports. A cleaning of this holder that HEAD shows open is
// ended, then a session of this holder is rolled back (held here or left by
// a dead process); the remote drops the session and its pending name at its
// next call. HEAD of another holder, epoch or claim id is a fence, never
// idle.
func (l *LayoutRemote) AbortOpenSession(ctx context.Context) (string, error) {
	for {
		h, found, err := l.st.ReadHead(ctx)
		if err != nil {
			return "", layoutRemoteErr(err)
		}
		if !found {
			return "", layout.ErrHeadAbsent
		}
		if h.Epoch != l.me.Epoch || h.Holder != l.me.Holder || h.ClaimID != l.me.ClaimID {
			return "", fmt.Errorf("%w: HEAD is held by %s at epoch %d (claim %q)", storage.ErrChunkLayerFenced, h.Holder, h.Epoch, h.ClaimID)
		}
		switch {
		case h.State == layout.StateDetached:
			return SessionDetached, nil
		case h.State != layout.StateLive:
			return "", layoutRemoteErr(fmt.Errorf("%w: HEAD is %s", layout.ErrVolumeDeleting, h.State))
		case h.Activity.Kind == layout.ActClean:
			if _, err := layout.RunEndClean(ctx, l.st, l.me, h.Activity.Session, layout.CauseStopAbort); err != nil && !errors.Is(err, layout.ErrPrecondition) {
				return "", layoutRemoteErr(err)
			}
			continue // read HEAD again: a session may follow
		case h.Activity.Kind == layout.ActSnap:
			if _, err := layout.RunAbort(ctx, l.st, l.me, h.Activity.Session, layout.CauseStopAbort); err != nil {
				if errors.Is(err, layout.ErrPrecondition) {
					continue // HEAD moved (the commit landed): read it again
				}
				return "", layoutRemoteErr(err)
			}
			l.abandoned.Store(true)
			return SessionAborted, nil
		}
		return SessionIdle, nil
	}
}

// ReadHead reads the volume's HEAD as the kernel holds it (a stop's
// unknown outcome is decided from it: detached at my epoch and position).
func (l *LayoutRemote) ReadHead(ctx context.Context) (layout.Head, error) {
	h, found, err := l.st.ReadHead(ctx)
	if err != nil {
		return layout.Head{}, err
	}
	if !found {
		return layout.Head{}, layout.ErrHeadAbsent
	}
	return h, nil
}

// LastCommit is HEAD as this remote's last commit left it (for a stop's
// unknown outcome, read HEAD again).
func (l *LayoutRemote) LastCommit() layout.Head {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lastCommit
}

// Clean first resumes a persisted snapshot-delete intent between sessions,
// using the same cancellation/join as the subsequent compatibility sweep.
// The attached holder is checked before intent effects; the intent itself
// remains receipt-independent authority under its live-root guards.
// Then clean(c) opens
// HEAD, run removes unreachable names under session c, and clean(c) ends.
// A cut or a stop that needs HEAD meanwhile cancels run's context and
// waits for it to end: neither waits on a cleaning nor fails busy. A pass
// cancelled between its mark and its delete leaves a mark the next
// cleaning takes over (the removal plans every found name).
func (l *LayoutRemote) Clean(ctx context.Context, run func(ctx context.Context, me layout.HolderID, session string) error) error {
	l.mu.Lock()
	l.takeAbandonLocked()
	// A named volume is cleaned by CleanNamed (no clean activity, no record
	// write): this batch refuses it before its first record write.
	if err := l.volumeKindLocked(ctx); err != nil {
		l.mu.Unlock()
		return err
	}
	if l.named {
		l.mu.Unlock()
		return fmt.Errorf("%w: this cleaning batch does not clean an object-named volume", ErrNamedVolume)
	}
	// An upload not yet named by a commit (a cut over several requests,
	// HEAD idle between them) holds the cleaning until that commit.
	if l.session != "" || l.cleaning != "" || l.uncommitted {
		l.mu.Unlock()
		return layout.ErrBusy
	}
	h, err := l.rollBackLocked(ctx)
	if err != nil {
		l.mu.Unlock()
		return err
	}
	c := activityName("c-", h.Gen+1) // named by the generation its begin produces
	// Validate the attached holder before applying offline intent effects. The
	// pure transition performs the same guard without opening clean activity:
	// the persisted intent consumer requires HEAD to remain idle.
	if _, _, err := h.BeginClean(l.me, c); err != nil {
		l.mu.Unlock()
		return layoutRemoteErr(err)
	}
	cctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	l.cleaning, l.cleanCancel, l.cleanDone = c, cancel, done
	l.mu.Unlock()
	defer func() {
		cancel()
		l.mu.Lock()
		l.cleaning, l.cleanCancel = "", nil
		close(done)
		l.mu.Unlock()
	}()

	// Resume only the dedicated delete intent. A generic list is consumed by
	// its own protocol; membership alone must not grant delete authority.
	var intentPage uint64
	for h.List != nil && h.List.Kind == layout.ListSnapshotDeleteIntent {
		if err := cctx.Err(); err != nil {
			return err
		}
		intentPage++
		// Intent consumption publishes a cursor; it is publisher interest,
		// not a clean activity, and never nests a clean-batch admission.
		var releaseIntent func()
		if l.admission != nil {
			releaseIntent, err = l.admission.publisher(cctx)
			if err != nil {
				return layoutRemoteErr(err)
			}
		}
		h, err = layout.RunConsumeSnapshotDeleteIntent(layout.WithMaintenanceIntentPage(cctx, intentPage), l.st, l.r)
		if releaseIntent != nil {
			releaseIntent()
		}
		if err != nil {
			return layoutRemoteErr(err)
		}
	}
	// Acquire outside l.mu: a cut may need that mutex to cancel/join us.
	// The catalog releases this lease at its initial durable close, before
	// acquiring any per-page lease; defer covers non-catalog/error callbacks.
	if l.admission != nil {
		release, err := l.admission.batch(cctx)
		if err != nil {
			return layoutRemoteErr(err)
		}
		initial := &cleanAdmissionLease{done: release, gate: l.admission}
		defer initial.release()
		cctx = context.WithValue(cctx, initialCleanAdmissionKey{}, initial)
		cctx = context.WithValue(cctx, heldCleanAdmissionKey{}, initial)
	}
	bh, err := layout.RunBeginClean(cctx, l.st, l.me, c)
	if err != nil {
		return layoutRemoteErr(err)
	}
	l.mu.Lock()
	l.ownGen = bh.Gen
	l.mu.Unlock()

	runErr := run(cctx, l.me, c)
	// Bounded by the caller's context: a stop on a hung filer does not
	// wait for the close; a cleaning left open is ended by the next cut
	// (rollBackLocked) or the holder's next claim.
	eh, endErr := layout.RunEndClean(ctx, l.st, l.me, c, layout.CauseCleanEnd)
	cancel()

	l.mu.Lock()
	if endErr == nil {
		l.ownGen = eh.Gen
	}
	l.mu.Unlock()
	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		return runErr
	}
	return layoutRemoteErr(endErr)
}

// syncSessionLocked drops the in-memory session unless HEAD still shows it
// open: a commit that applied and then lost its reply, or a session another
// actor ended, never leaves a stale session behind.
func (l *LayoutRemote) syncSessionLocked(h layout.Head) {
	if l.session != "" && h.Activity != (layout.Activity{Kind: layout.ActSnap, Session: l.session}) {
		if l.snapshotOnlySession != l.session || l.uncommitted {
			l.forceView = true
		}
		l.session, l.snapshotOnlySession = "", ""
	}
}

// viewLocked takes HEAD h as read: a generation this remote did not write
// itself (someone else's write, or the first read) becomes the engine's
// view; the session is re-derived from h.
func (l *LayoutRemote) viewLocked(h layout.Head) {
	l.syncSessionLocked(h)
	// head-generation-cache-exception: imageOf controls view changes
	if h.Gen != l.ownGen || l.forceView {
		if t := imageOf(h); l.forceView || l.visible == 0 || t != l.seen {
			l.visible, l.seen = h.Gen, t
		}
		l.ownGen, l.forceView = h.Gen, false
	}
}

// imageTuple is what the engine's view of HEAD depends on: the image and
// who holds it, not the snapshot table.
type imageTuple struct {
	current  layout.RootName
	hasRoot  bool
	position uint64
	state    string
	epoch    uint64
	holder   string
	claimID  string
}

func imageOf(h layout.Head) imageTuple {
	t := imageTuple{position: h.Position, state: h.State, epoch: h.Epoch, holder: h.Holder, claimID: h.ClaimID}
	if h.Current != nil {
		t.current, t.hasRoot = *h.Current, true
	}
	return t
}

// Abort is the engine's notice that a cut ended without a commit and its
// staged uploads are dropped. It never blocks: the next call drops the
// session (the next Begin or HEAD read rolls it back, never adopting it)
// and releases the cleaning's hold on those uploads. A pending snapshot
// name stays until its request records or withdraws it.
func (l *LayoutRemote) Abort() {
	l.dropped.Store(true)
	l.abandoned.Store(true)
}

func (l *LayoutRemote) takeAbandonLocked() {
	abandoned, dropped := l.abandoned.Swap(false), l.dropped.Swap(false)
	if abandoned {
		// After the engine's Abort the pending name stays: its request
		// withdraws it when it gives up (DropSnapshot), and a later attempt
		// of that request may still record it. A stop's settlement
		// (AbortOpenSession, no engine Abort) drops it with the session.
		l.session = ""
		if !dropped {
			l.pending = nil
		}
	}
	if dropped {
		l.uncommitted = false // the engine dropped what it staged: nothing waits for a commit
	}
}

// stopCleaningLocked cancels this process's open cleaning and waits for
// it to end, at most until ctx ends (it releases mu while waiting).
func (l *LayoutRemote) stopCleaningLocked(ctx context.Context) error {
	for l.cleaning != "" {
		cancel, done := l.cleanCancel, l.cleanDone
		cancel()
		l.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			l.mu.Lock()
			return fmt.Errorf("%w: waiting for this process's cleaning to end: %w", storage.ErrChunkRemoteUnavailable, ctx.Err())
		}
		l.mu.Lock()
	}
	return nil
}

// layoutRemoteErr maps a kernel result to the engine's action (the seam's
// closure table):
//   - not the holder, a stale epoch, detached: fenced, final (no retry);
//   - generation moved, my session gone: HEAD precondition (the engine
//     re-reads HEAD and decides);
//   - the volume is being deleted: HEAD deleted (the engine stops);
//   - my own cleaning open (busy): remote unavailable (retry later; never a
//     fence);
//   - damage (corrupt, missing, another volume's id): ErrRemoteDamaged, a
//     hard reported error, never a retry;
//   - any other refusal is returned as it is;
//   - the store does not answer: remote unavailable (the session is
//     dropped locally; the next cut rolls it back).
//
// LayoutErr classifies a layout error from a call made outside the remote
// (the holder's cleaning) the way the remote classifies its own: an
// identity-moved refusal is storage.ErrChunkLayerFenced, a volume being
// deleted storage.ErrChunkHeadDeleted.
func LayoutErr(err error) error { return layoutRemoteErr(err) }

func layoutRemoteErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, layout.ErrFormatLevelBelowHeadVersion):
		// The shared format guard answered before any conditional HEAD write.
		return fmt.Errorf("%w: %w", storage.ErrChunkHeadWriteRefused, err)
	case errors.Is(err, layout.ErrNotSent):
		return fmt.Errorf("%w: %w", storage.ErrChunkHeadWriteRefused, err)
	case errors.Is(err, layout.ErrNotHolder), errors.Is(err, layout.ErrStaleEpoch), errors.Is(err, layout.ErrDetached),
		errors.Is(err, layout.ErrPositionBehind):
		return fmt.Errorf("%w: %w", storage.ErrChunkLayerFenced, err)
	case errors.Is(err, layout.ErrPrecondition), errors.Is(err, layout.ErrNoSession):
		return fmt.Errorf("%w: %w", storage.ErrChunkHeadPrecondition, err)
	case errors.Is(err, layout.ErrVolumeDeleting):
		return fmt.Errorf("%w: %w", storage.ErrChunkHeadDeleted, err)
	case errors.Is(err, layout.ErrBusy):
		return fmt.Errorf("%w: %w", storage.ErrChunkRemoteUnavailable, err)
	case errors.Is(err, layout.ErrCorrupt), errors.Is(err, layout.ErrIdentity), errors.Is(err, layout.ErrMissing):
		return fmt.Errorf("%w: %w", ErrRemoteDamaged, err)
	case isKernelRefusal(err):
		return err
	}
	return fmt.Errorf("%w: %w", storage.ErrChunkRemoteUnavailable, err)
}
