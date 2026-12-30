package storage

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// Kernel states as page bytes. Zero is never a state: a zeroed page fails.
func chunkRecordStateCode(k chunkkernel.Kind) (uint8, error) {
	switch k {
	case chunkkernel.Absent:
		return 1, nil
	case chunkkernel.Partial:
		return 2, nil
	case chunkkernel.Unknown:
		return 3, nil
	case chunkkernel.HashUnpublished:
		return 4, nil
	case chunkkernel.HashPublished:
		return 5, nil
	}
	return 0, fmt.Errorf("storage: chunk record: no code for kernel state %q", k)
}

// kindByCode is chunkRecordKind for a code the runtime itself stored (every
// one valid): the record keeps each chunk's state as its one-byte page code,
// not the kernel's string (16 B a chunk).
var kindByCode = [6]chunkkernel.Kind{1: chunkkernel.Absent, 2: chunkkernel.Partial, 3: chunkkernel.Unknown, 4: chunkkernel.HashUnpublished, 5: chunkkernel.HashPublished}

func chunkRecordKind(code uint8) (chunkkernel.Kind, error) {
	switch code {
	case 1:
		return chunkkernel.Absent, nil
	case 2:
		return chunkkernel.Partial, nil
	case 3:
		return chunkkernel.Unknown, nil
	case 4:
		return chunkkernel.HashUnpublished, nil
	case 5:
		return chunkkernel.HashPublished, nil
	}
	return "", fmt.Errorf("%w: state code %d", errChunkRecordCheck, code)
}

var (
	// ErrChunkRecordStaleCommit refuses a commit whose captured hash is no
	// longer the chunk's: the chunk changed after its cut captured it.
	ErrChunkRecordStaleCommit = errors.New("storage: chunk record: commit of a hash the chunk no longer has")
	// ErrChunkRecordNoHash refuses a transition into a known hash without it.
	ErrChunkRecordNoHash = errors.New("storage: chunk record: a known hash needs the hash")
)

// chunkRecordRuntime is the record while the volume serves: every chunk's
// state in memory, changed only through the kernel, and each page written on
// its own schedule, never tied to the store's checkpoint.
//
//   - A PAGE IS DIRTY ONLY WHEN WHAT IT SAYS CHANGES: a chunk's state or hash.
//     An ignored event, or a write that leaves the state as it was, dirties
//     nothing: its effect is derived again at open from the store's
//     positions (a chunk whose store position is above its page's is taken as
//     changed, and that gives the same state).
//   - EACH PAGE HAS ITS OWN TRIGGER: a page is due after maxEntries changes
//     of its own entries, or maxAge after its first unwritten change. Page
//     writes grow with the changes, not with the volume.
//   - THE APPLIED POSITION. appliedPos() is the store position through which
//     the shell has applied every write; the shell raises it only after the
//     Apply of each write at or below it. It is called under mu and must not
//     call back into the record.
//   - THE HEADER'S G (a fuzzy checkpoint). When a page goes dirty it records
//     the applied position at that moment: its last written content is valid
//     through it. G is the least of the applied position and those of the
//     pages still dirty; it is written after page writes and never goes back.
//     A page dirtied after G was read carries changes above G (judged changed
//     at open) or ones whose loss costs only work done again (a fill fetched
//     again, a hash compared again); an evict writes its page at once.
//   - PAGES ARE PUBLISHED IN ORDER. pubMu is held across a page's snapshot
//     and its write, and across the header's write; a write never lands an
//     older snapshot after a newer one. Lock order: pubMu, then mu.
//   - HASH EVIDENCE. A transition into a known hash needs the hash: Hash and
//     Fill take it from the caller; Commit takes the hash its cut captured
//     and is refused unless that is still the chunk's hash. An ignored event
//     keeps the hash. A refusal changes nothing.
//   - An event whose effect is "page before bytes" (an evict) writes that page
//     before Apply returns; the caller drops the bytes after.
//   - PAGES CHANGED AT OPEN. A page whose chunks the open judged changed or
//     rebuilt is not current on disk: the constructor takes them as dirty
//     from their on-disk position, so G does not pass them until they are
//     written again (by their age).
//   - The shell staggers the schedule by the volume's phase (it calls Due and
//     WriteDue at its own offset), so a host's volumes do not write together.
type chunkRecordRuntime struct {
	dir    string
	chunks uint64
	epoch  uint64
	// appliedPos: see THE APPLIED POSITION.
	appliedPos func() uint64

	maxEntries int
	maxAge     time.Duration
	// noPages keeps the record in memory only: no page is written, an
	// evict's included (the engine's shadow until pages are wired).
	noPages bool
	// holdFills: a fill's local claim waits for the store. Every fill (A to
	// HP, P to U) puts the chunk on hold: its page shows the state before the
	// fill (A, or P once any block is local) until the store's per-block bits
	// durably say every block is local (Marked). A later write keeps the
	// hold (the filled blocks are still not durable in the bits); an evict
	// ends it.
	holdFills bool
	unmarked  map[uint64]chunkkernel.Kind
	// syncThrough makes the WAL durable through a position (nil: nothing to
	// do). A page's content is backed by the WAL before the page is written:
	// the page is stamped with the position its snapshot includes, and the
	// WAL is synced through it first, so a crash cannot drop a write a page
	// already shows. Called with pubMu held, outside mu.
	syncThrough func(pos uint64) error
	// durable is the WAL's last completed sync (nil: no bound). The header's
	// G claims no more than it: G carries no content to back, so it is
	// lowered rather than synced for.
	durable func() uint64
	// wrote is told how each write of a page or the header ended, and returns
	// that (nil: nobody asks). Called with pubMu held, outside mu.
	wrote func(error) error

	testBeforePageWrite func(seg uint64)       // tests only: runs outside mu, under pubMu, before a page write
	testPageWriteErr    func(seg uint64) error // tests only: a page write that fails

	pubMu  sync.Mutex // see PAGES ARE PUBLISHED IN ORDER
	mu     sync.Mutex
	kinds  []uint8 // each chunk's state as its page code (kindByCode)
	hashes [][32]byte
	// per segment
	valid      []uint64    // the position its page was last written valid through
	dirtyVer   []uint64    // moves on every change
	writtenVer []uint64    // the version last written
	since      []uint64    // the applied position when the page went dirty
	changes    []int       // changes since the page was last written
	firstDirty []time.Time // when the page went dirty
	headerG    uint64      // the G last written
	// cand is the candidate set of the current cut interval: every
	// applied event whose result is a candidate kind (P, U, HU) sets its
	// chunk, a write that leaves U as U included (new dirt since the last
	// take). A cut takes it whole and leaves the empty spare in its place;
	// candTaken counts the takes (the barrier's O(1) work, for its counters).
	cand, spare *candidateSet
	candTaken   uint64
}

// newChunkRecordRuntime builds the runtime from the record as the open left
// it: each chunk's state and hash, each page's on-disk valid position, the
// header's G, and changedAtOpen (nil for none): the pages whose content the
// open changed (chunks judged changed or rebuilt), which start dirty.
func newChunkRecordRuntime(dir string, chunks, epoch uint64, appliedPos func() uint64, kinds []chunkkernel.Kind, hashes [][32]byte, valid []uint64, headerG uint64, changedAtOpen []bool) (*chunkRecordRuntime, error) {
	segs := chunkRecordSegments(chunks)
	if uint64(len(kinds)) != chunks || uint64(len(hashes)) != chunks || uint64(len(valid)) != segs ||
		(changedAtOpen != nil && uint64(len(changedAtOpen)) != segs) {
		return nil, errors.New("storage: chunk record: runtime shape does not match the volume")
	}
	r := &chunkRecordRuntime{dir: dir, chunks: chunks, epoch: epoch, appliedPos: appliedPos,
		maxEntries: 1000, maxAge: time.Minute,
		kinds: make([]uint8, chunks), hashes: append([][32]byte(nil), hashes...),
		valid:    append([]uint64(nil), valid...),
		dirtyVer: make([]uint64, segs), writtenVer: make([]uint64, segs), since: make([]uint64, segs),
		changes: make([]int, segs), firstDirty: make([]time.Time, segs), headerG: headerG}
	r.cand, r.spare = newCandidateSet(chunks), newCandidateSet(chunks)
	for c, k := range kinds {
		code, err := chunkRecordStateCode(k)
		if err != nil {
			return nil, err
		}
		r.kinds[c] = code
		if isRecordCandidate(k) { // at open: the persisted kinds are the source of truth
			r.cand.set(uint64(c))
		}
	}
	now := time.Now()
	for seg, changed := range changedAtOpen {
		if changed {
			r.dirtyVer[seg], r.since[seg], r.firstDirty[seg] = 1, r.valid[seg], now
		}
	}
	return r, nil
}

// Kind is a chunk's state.
func (r *chunkRecordRuntime) Kind(chunk uint64) chunkkernel.Kind {
	r.mu.Lock()
	defer r.mu.Unlock()
	return kindByCode[r.kinds[chunk]]
}

// Apply runs one kernel event on a chunk. hash is the evidence the event
// carries (the chunk's hash for Hash and Fill, the captured hash for Commit).
func (r *chunkRecordRuntime) Apply(chunk uint64, ev chunkkernel.Event, arg chunkkernel.Arg, hash *[32]byte) (chunkkernel.Effect, error) {
	eff, _, err := r.ApplyIf(chunk, ev, func(chunkkernel.Kind) chunkkernel.Arg { return arg }, hash, nil)
	return eff, err
}

// ApplyIf is Apply with the shell's premise checked under the record's lock:
// cond (nil for none) decides from the chunk's state, and whatever shell
// fact it reads, whether the event happens at all, and argFor chooses the
// argument from the state. A shell event that changes the chunk (a write)
// changes the fact cond reads (its version) inside its own cond, so an event
// guarded by cond either sees that change and is skipped, or lands before it.
// ok reports whether cond held. The callbacks run under r.mu: they may read
// and bump atomics only, take no other lock (the caller may hold stMu: stMu
// is taken before r.mu, never after), do no I/O and never call the record.
func (r *chunkRecordRuntime) ApplyIf(chunk uint64, ev chunkkernel.Event, argFor func(chunkkernel.Kind) chunkkernel.Arg, hash *[32]byte, cond func(chunkkernel.Kind) bool) (eff chunkkernel.Effect, ok bool, err error) {
	r.mu.Lock()
	if chunk >= r.chunks {
		r.mu.Unlock()
		return chunkkernel.None, false, fmt.Errorf("storage: chunk record: chunk %d out of range", chunk)
	}
	if cond != nil && !cond(kindByCode[r.kinds[chunk]]) {
		r.mu.Unlock()
		return chunkkernel.None, false, nil
	}
	eff, err = r.applyLocked(chunk, ev, argFor(kindByCode[r.kinds[chunk]]), hash)
	return eff, err == nil, err
}

// applyLocked steps the kernel with r.mu held and releases it.
func (r *chunkRecordRuntime) applyLocked(chunk uint64, ev chunkkernel.Event, arg chunkkernel.Arg, hash *[32]byte) (chunkkernel.Effect, error) {
	cur := kindByCode[r.kinds[chunk]]
	res, eff, err := chunkkernel.Step(chunkkernel.State{Kind: cur}, ev, arg)
	if err != nil {
		r.mu.Unlock()
		return chunkkernel.None, err
	}
	if res.Outcome != chunkkernel.Applied {
		r.mu.Unlock()
		return eff, nil
	}
	newHash := r.hashes[chunk]
	known := res.State.Kind == chunkkernel.HashUnpublished || res.State.Kind == chunkkernel.HashPublished
	switch {
	case ev == chunkkernel.Commit:
		if hash == nil || *hash != r.hashes[chunk] {
			r.mu.Unlock()
			return chunkkernel.None, ErrChunkRecordStaleCommit
		}
	case known && (ev == chunkkernel.Hash || ev == chunkkernel.Fill):
		if hash == nil {
			r.mu.Unlock()
			return chunkkernel.None, ErrChunkRecordNoHash
		}
		newHash = *hash
	case !known:
		newHash = [32]byte{}
	}
	seg := chunk / chunkRecordSegment
	if r.holdFills {
		if _, held := r.unmarked[chunk]; ev == chunkkernel.Fill && !held {
			if r.unmarked == nil {
				r.unmarked = map[uint64]chunkkernel.Kind{}
			}
			r.unmarked[chunk] = cur // A or P
		} else if held && res.State.Kind == chunkkernel.Absent {
			delete(r.unmarked, chunk) // an evict: nothing local is claimed
		}
	}
	if isRecordCandidate(res.State.Kind) {
		r.cand.set(chunk)
	}
	if res.State.Kind != cur || newHash != r.hashes[chunk] {
		code, err := chunkRecordStateCode(res.State.Kind)
		if err != nil {
			r.mu.Unlock()
			return chunkkernel.None, err
		}
		r.kinds[chunk], r.hashes[chunk] = code, newHash
		if r.dirtyVer[seg] == r.writtenVer[seg] {
			r.since[seg], r.firstDirty[seg] = r.appliedPos(), time.Now()
		}
		r.dirtyVer[seg]++
		r.changes[seg]++
	}
	r.mu.Unlock()
	if eff == chunkkernel.PageBeforeBytes && !r.noPages {
		r.pubMu.Lock()
		defer r.pubMu.Unlock()
		if err := r.writeSegmentLocked(seg); err != nil {
			return eff, err
		}
	}
	return eff, nil
}

// TakeCandidates hands the current interval's candidate set to a cut and
// starts an empty one, in O(1): the record keeps setting chunks into the new
// set, so a write after the take is the next cut's. The cut gives the set
// back with ReturnCandidates (its candidates OR'd back if the cut did not
// commit them), never keeps it.
func (r *chunkRecordRuntime) TakeCandidates() *candidateSet {
	r.mu.Lock()
	defer r.mu.Unlock()
	taken := r.cand
	if r.spare == nil { // a second take before the first set came back
		r.spare = newCandidateSet(r.chunks)
	}
	r.cand, r.spare = r.spare, nil
	r.candTaken++
	return taken
}

// ReturnCandidates gives a taken set back. With keep (a refused, unknown or
// aborted cut) its chunks join the current interval's set again, so no
// candidate is lost; the set is then cleared (O(C)) and becomes the spare.
func (r *chunkRecordRuntime) ReturnCandidates(taken *candidateSet, keep bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if keep {
		r.cand.or(taken)
	}
	taken.clear()
	if r.spare == nil {
		r.spare = taken
	}
}

// IsCandidate reports whether a chunk's kind is a candidate now (a taken
// set is a superset: the cut keeps only these).
func (r *chunkRecordRuntime) IsCandidate(chunk uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return isRecordCandidate(kindByCode[r.kinds[chunk]])
}

// PersistSegmentOf writes the page holding chunk if it is dirty (no-op if
// its last written content is current): the durable receipt an evict needs
// before the store's bits may clear, also when the in-memory state was
// already absent (a retry after a failed page write).
func (r *chunkRecordRuntime) PersistSegmentOf(chunk uint64) error {
	if r.noPages {
		return nil
	}
	r.pubMu.Lock()
	defer r.pubMu.Unlock()
	return r.writeSegmentLocked(chunk / chunkRecordSegment)
}

// Unmarked returns the chunks whose fill waits for the store's bits.
func (r *chunkRecordRuntime) Unmarked() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]uint64, 0, len(r.unmarked))
	for c := range r.unmarked {
		out = append(out, c)
	}
	return out
}

// Marked ends the hold of chunks the store has durably marked all-local:
// their pages are dirty again, to be written with the filled state.
func (r *chunkRecordRuntime) Marked(chunks []uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range chunks {
		if _, ok := r.unmarked[c]; !ok {
			continue
		}
		delete(r.unmarked, c)
		seg := c / chunkRecordSegment
		if r.dirtyVer[seg] == r.writtenVer[seg] {
			r.since[seg], r.firstDirty[seg] = r.appliedPos(), time.Now()
		}
		r.dirtyVer[seg]++
		r.changes[seg]++
	}
}

// Due returns the pages whose own trigger has fired.
func (r *chunkRecordRuntime) Due(now time.Time) []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var due []uint64
	for seg := range r.dirtyVer {
		if r.dirtyVer[seg] != r.writtenVer[seg] && (r.changes[seg] >= r.maxEntries || now.Sub(r.firstDirty[seg]) >= r.maxAge) {
			due = append(due, uint64(seg))
		}
	}
	return due
}

// WriteDue writes the pages that are due, then the header if its G moves.
func (r *chunkRecordRuntime) WriteDue(now time.Time) error {
	r.pubMu.Lock()
	defer r.pubMu.Unlock()
	for _, seg := range r.Due(now) {
		if err := r.writeSegmentLocked(seg); err != nil {
			return err
		}
	}
	return r.writeHeaderLocked()
}

// WriteThrough writes the dirty pages that hold a chunk below end.
func (r *chunkRecordRuntime) WriteThrough(end uint64) error {
	if end == 0 {
		return nil
	}
	last := (min(end, r.chunks) + chunkRecordSegment - 1) / chunkRecordSegment
	r.pubMu.Lock()
	defer r.pubMu.Unlock()
	for seg := uint64(0); seg < last; seg++ {
		if err := r.writeSegmentLocked(seg); err != nil {
			return err
		}
	}
	return nil
}

// Flush writes every dirty page, then the header (at a clean stop, and in
// tests).
func (r *chunkRecordRuntime) Flush() error {
	r.pubMu.Lock()
	defer r.pubMu.Unlock()
	for seg := uint64(0); seg < chunkRecordSegments(r.chunks); seg++ {
		if err := r.writeSegmentLocked(seg); err != nil {
			return err
		}
	}
	return r.writeHeaderLocked()
}

func (r *chunkRecordRuntime) ended(err error) error {
	if r.wrote == nil {
		return err
	}
	return r.wrote(err)
}

// writeHeaderLocked writes the header with G = the least of the applied
// position and the positions at which still-dirty pages went dirty, when it
// is above the G already written. pubMu is held.
func (r *chunkRecordRuntime) writeHeaderLocked() error {
	if r.noPages {
		return nil
	}
	r.mu.Lock()
	g := r.appliedPos()
	for seg := range r.dirtyVer {
		if r.dirtyVer[seg] != r.writtenVer[seg] {
			g = min(g, r.since[seg])
		}
	}
	if d := r.durable; d != nil {
		g = min(g, d())
	}
	if g <= r.headerG {
		r.mu.Unlock()
		return nil
	}
	r.mu.Unlock()
	if err := r.ended(writeChunkRecordFile(r.dir, chunkRecordHeaderName, encodeChunkRecordHeader(chunkRecordHeader{Epoch: r.epoch, Chunks: r.chunks, G: g}))); err != nil {
		return err
	}
	r.mu.Lock()
	r.headerG = g
	r.mu.Unlock()
	return nil
}

// writeSegmentLocked writes one page if it is dirty, with pubMu held. The page
// is snapshotted under mu, valid through the applied position read with it,
// and written outside mu; its trigger state is reset by what was taken.
func (r *chunkRecordRuntime) writeSegmentLocked(seg uint64) error {
	if r.noPages {
		return nil
	}
	r.mu.Lock()
	ver := r.dirtyVer[seg]
	if ver == r.writtenVer[seg] {
		r.mu.Unlock()
		return nil
	}
	pos, taken := r.appliedPos(), r.changes[seg]
	p := &chunkRecordPage{Segment: seg, ValidThrough: pos, Entries: make([]chunkRecordEntry, chunkRecordSegmentLen(r.chunks, seg))}
	for i := range p.Entries {
		c := seg*chunkRecordSegment + uint64(i)
		k, h := kindByCode[r.kinds[c]], r.hashes[c]
		if held, ok := r.unmarked[c]; ok { // a fill not yet durable in the store's bits
			if held == chunkkernel.Absent && k != chunkkernel.HashPublished {
				held = chunkkernel.Partial // written since the fill: some blocks are local
			}
			k, h = held, [32]byte{}
		}
		code, err := chunkRecordStateCode(k)
		if err != nil {
			r.mu.Unlock()
			return err
		}
		p.Entries[i] = chunkRecordEntry{State: code, Hash: h}
	}
	r.mu.Unlock()
	if f := r.syncThrough; f != nil {
		if err := f(pos); err != nil {
			return err
		}
	}
	if h := r.testBeforePageWrite; h != nil {
		h(seg)
	}
	if f := r.testPageWriteErr; f != nil {
		if err := f(seg); err != nil {
			return err
		}
	}
	if err := r.ended(writeChunkRecordPage(r.dir, p)); err != nil {
		return err
	}
	r.mu.Lock()
	r.writtenVer[seg], r.valid[seg] = ver, pos
	r.changes[seg] -= taken
	if r.dirtyVer[seg] != ver { // changed meanwhile: still dirty from the snapshot's position
		r.since[seg], r.firstDirty[seg] = pos, time.Now()
	}
	r.mu.Unlock()
	return nil
}
