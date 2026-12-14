package storage

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// chunkRecordShadow drives the chunk record from the engine's own events,
// beside the engine's maps, and checks at each cut's barrier that the
// record names every chunk the engine will capture. It decides nothing: the
// engine's candidates are the ones captured, and the record writes no page.
//
//   - EVERY EVENT GOES THROUGH THE KERNEL (chunkRecordRuntime.ApplyIf); an
//     event the kernel refuses is a shell defect, counted and logged, never
//     an engine error.
//   - A WRITE CHANGES THE CHUNK'S VERSION AND ITS STATE TOGETHER: noteMutation
//     bumps the version inside the record's lock, in the same step as its
//     Write. An event bound to a captured version (Hash, Commit) checks that
//     version in the same lock, so it either lands before the write or is
//     skipped; it never meets the state the write left.
//   - RECORD CANDIDATES COVER THE ENGINE'S: at the barrier every engine
//     candidate is P, U or HU in the record, except the chunks an own batch
//     re-uploads (they are candidates by choice, not by change).
type chunkRecordShadow struct {
	rec     *chunkRecordRuntime
	zeroSum [32]byte
	// cursorBack is the first chunk of the earliest page rebuilt at open
	// (rebuilt says one was): the kernel's Rebuilt rows move the upgrade
	// pass's cursor back there (cursor_back). Set once at open.
	cursorBack uint64
	rebuilt    bool

	mu      sync.Mutex
	defects       int // kernel refusals and evidence refusals of shell events
	skippedEvicts int // evicts that met a chunk a write had changed
	misses  uint64 // engine candidates the record did not name, over all cuts
	extra   uint64 // record candidates the engine did not name, over all cuts
	// scratchP: chunks a cut hashed while their absence stood (P), from a
	// scratch merge of the missing blocks. They get no event and stay P, an
	// extra candidate the full check exempts and names (model answer M1).
	scratchP map[uint64]uint64 // chunk -> the version the scratch cut captured
	// version reads a chunk's mutation version (the engine's counter): a
	// scratch exemption holds only while the chunk keeps its captured one.
	version func(uint64) uint64
	// killed: chunks whose clean mark only Recover's version bump killed,
	// with the version Recover left (an exemption the checker names).
	killed  map[uint64]uint64
	settled map[uint64]uint64
	// fullScans counts the test-only scans of the whole record.
	fullScans int
	// applied is the store position through which every write has reached
	// the record (the runtime's applied position).
	applied atomic.Uint64
	// v11: the record was opened on the v1.1 format: its pages are written
	// (page I/O on) and the store's per-block bits give coverage.
	v11 bool
}

// settled: chunks a delayed settlement committed, with their captured
// version. The engine returned them to its dirty set when the outcome was
// unknown and compares them again; their bytes are the ones HEAD names
// while the version holds (an exemption the checker names).
func (s *chunkRecordShadow) noteSettled(chunk, version uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.settled == nil {
		s.settled = map[uint64]uint64{}
	}
	s.settled[chunk] = version
}

func (s *chunkRecordShadow) settledAt(chunk uint64) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.settled[chunk]
	return v, ok
}

func (s *chunkRecordShadow) noteRecoverKilled(chunk, version uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.killed == nil {
		s.killed = map[uint64]uint64{}
	}
	s.killed[chunk] = version
}

func (s *chunkRecordShadow) recoverKilled(chunk uint64) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.killed[chunk]
	return v, ok
}

// shadowFindings, when set (by this package's tests), receives every
// defect and miss; the tests fail on any.
var shadowFindings func(string)

func isRecordCandidate(k chunkkernel.Kind) bool {
	return k == chunkkernel.Partial || k == chunkkernel.Unknown || k == chunkkernel.HashUnpublished
}

// newChunkRecordShadow builds the record from the engine's state at attach:
// an absent chunk is A, or P when it has a local block or is a candidate; a
// present candidate is U; any other chunk holds HEAD's bytes (HP, with HEAD's
// hash, or the zero chunk's when HEAD has none). Caller holds no lock; the
// hooks are not yet published, so nothing changes under it.
func newChunkRecordShadow(l *chunkLayerImpl) (*chunkRecordShadow, error) {
	zero := sha256.Sum256(make([]byte, int(l.chunkBlocks)*l.blockSize))
	cands := l.captureCandidates()
	l.stMu.Lock()
	all := l.allDirty
	for idx := range l.dirty {
		cands[idx] = true
	}
	kinds := make([]chunkkernel.Kind, l.numChunks)
	hashes := make([][32]byte, l.numChunks)
	for i := uint64(0); i < l.numChunks; i++ {
		switch {
		case l.absent[i] && (l.chunkHasLocalLocked(i) || cands[i]):
			kinds[i] = chunkkernel.Partial
		case l.absent[i]:
			kinds[i] = chunkkernel.Absent
		case all || cands[i]:
			kinds[i] = chunkkernel.Unknown
		default:
			kinds[i] = chunkkernel.HashPublished
			hashes[i] = zero
			if ref, ok := l.headRef(i); ok {
				hashes[i] = ref.SHA256
			}
		}
	}
	l.stMu.Unlock()
	segs := chunkRecordSegments(l.numChunks)
	rec, err := newChunkRecordRuntime("", l.numChunks, l.cfg.Epoch, func() uint64 { return 0 }, kinds, hashes, make([]uint64, segs), 0, nil)
	if err != nil {
		return nil, err
	}
	rec.noPages = true
	return &chunkRecordShadow{rec: rec, zeroSum: zero, version: l.chunkVersion}, nil
}

func (s *chunkRecordShadow) defect(chunk uint64, ev chunkkernel.Event, err error) {
	s.mu.Lock()
	s.defects++
	s.mu.Unlock()
	msg := fmt.Sprintf("chunk record shadow: chunk %d %s: %v", chunk, ev, err)
	log.Printf("level=WARN %s", msg)
	if f := shadowFindings; f != nil {
		f(msg)
	}
}

// write is E1: a write's version bump and its Write, in one step. The
// argument is the resulting chunk's coverage: some while its absence stands
// (A, P), all once its bytes are local.
//
// lsn is the write's store position. Once its Write is applied the shell's
// applied position rises to it (THE APPLIED POSITION of the runtime): writes
// reach the hook serially under the store's lock, so every write at or below
// it has been applied. A write with no position (0, a BASE block landing
// directly) leaves it.
//
// cov (nil for none) is the store's coverage of the chunk after the write
// (on the v1.1 format: the per-block bits the write just marked): all on
// the last missing block of an absent chunk.
//
// The version bump and the applied position move in the write's own step,
// under the record's lock: a page snapshot (under the same lock) never
// includes a write's state without its position, nor its position without
// its state.
func (s *chunkRecordShadow) write(chunk, lsn uint64, bump func(), cov func() string) {
	_, _, err := s.rec.ApplyIf(chunk, chunkkernel.Write, func(k chunkkernel.Kind) chunkkernel.Arg {
		if k == chunkkernel.Absent || k == chunkkernel.Partial {
			if cov != nil && cov() == "all" {
				return chunkkernel.Arg{Value: "all"}
			}
			return chunkkernel.Arg{Value: "some"}
		}
		return chunkkernel.Arg{Value: "all"}
	}, nil, func(chunkkernel.Kind) bool { bump(); s.raiseApplied(lsn); return true })
	if err != nil {
		s.defect(chunk, chunkkernel.Write, err)
	}
}

// raiseApplied raises the applied position to lsn, never lowering it.
func (s *chunkRecordShadow) raiseApplied(lsn uint64) {
	for {
		cur := s.applied.Load()
		if lsn <= cur || s.applied.CompareAndSwap(cur, lsn) {
			return
		}
	}
}

// landed is E1b: the engine's per-block bitmap of an absent chunk now
// covers every block, so the chunk's bytes are all local. Caller holds stMu
// (the bitmap's lock).
func (s *chunkRecordShadow) landed(chunk uint64) {
	if _, err := s.rec.Apply(chunk, chunkkernel.Write, chunkkernel.Arg{Value: "all"}, nil); err != nil {
		s.defect(chunk, chunkkernel.Write, err)
	}
}

// fill is E3: a fill resolved the chunk's absence with bytes hashing to
// sum. With no write since the absence began (A) the chunk holds those
// bytes; after one (P) its bytes are local and unknown.
func (s *chunkRecordShadow) fill(chunk uint64, sum [32]byte) {
	if _, err := s.rec.Apply(chunk, chunkkernel.Fill, chunkkernel.Arg{Value: "-"}, &sum); err != nil {
		s.defect(chunk, chunkkernel.Fill, err)
	}
}

// hashed is E4 and E5: a cut read the chunk at version and hashed it to
// sum. When those bytes are the ones head names (or both are the zero chunk
// and head has none), head published them: Commit follows. Both are skipped
// when the chunk was written since version.
func (s *chunkRecordShadow) hashed(c capturedChunk, current func() uint64, head chunkHead) {
	if c.idx >= s.rec.chunks {
		return // a synthetic capture beyond the volume (tests drive the payload stream directly)
	}
	same := capturedAt(c.version, current)
	// A scratch cut is evidence only at the version it captured: a stale
	// capture (the chunk written since) proves nothing.
	scratch := false
	guard := func(k chunkkernel.Kind) bool {
		scratch = k == chunkkernel.Partial && current() == c.version
		return same(k)
	}
	_, ok, err := s.rec.ApplyIf(c.idx, chunkkernel.Hash, dash, &c.sum, guard)
	if scratch {
		s.mu.Lock()
		if s.scratchP == nil {
			s.scratchP = map[uint64]uint64{}
		}
		s.scratchP[c.idx] = c.version
		s.mu.Unlock()
	}
	if err != nil {
		s.defect(c.idx, chunkkernel.Hash, err)
		return
	} else if !ok {
		return
	}
	ref, had := head.Chunks[c.idx]
	if (c.zero && !had) || (had && !c.zero && ref.SHA256 == c.sum) {
		s.commit(c, current)
	}
}

// commit is E5 and E6: a HEAD names the chunk's captured hash. Skipped when
// the chunk was written since its capture, and when the record does not hold
// a hash for it (HU or HP): a cut that captured the chunk while its absence
// stood sent no Hash, and on v1.0 its local bits can complete since (landed,
// P to U, with no version change); the chunk stays a candidate.
func (s *chunkRecordShadow) commit(c capturedChunk, current func() uint64) bool {
	if c.idx >= s.rec.chunks {
		return false
	}
	same := capturedAt(c.version, current)
	hashedAt := func(k chunkkernel.Kind) bool {
		return (k == chunkkernel.HashUnpublished || k == chunkkernel.HashPublished) && same(k)
	}
	_, ok, err := s.rec.ApplyIf(c.idx, chunkkernel.Commit, dash, &c.sum, hashedAt)
	if err != nil {
		s.defect(c.idx, chunkkernel.Commit, err)
	}
	return ok && err == nil
}

// capturedAt is E4-E6's guard: the chunk still has the version its cut
// read, and its absence does not stand (P: the cut hashed a scratch payload
// that filled the missing blocks, the local extent is still partial; that
// chunk gets no event and stays a candidate, pending the model's answer).
func capturedAt(version uint64, current func() uint64) func(chunkkernel.Kind) bool {
	return func(k chunkkernel.Kind) bool { return k != chunkkernel.Partial && current() == version }
}

// evict is E7: the engine made a clean chunk absent, in the same stMu
// section as its clean check. A write that landed between them left the
// chunk U: the evict is skipped and the chunk stays a candidate.
//
// It reports whether the record now holds the chunk absent, durably when
// its pages are written (v1.1: the absent page is written before Apply
// returns), and the page write's error. Only a true result with no error
// lets the caller clear the store's local bits.
func (s *chunkRecordShadow) evict(chunk uint64) (bool, error) {
	clean := func(k chunkkernel.Kind) bool { return k == chunkkernel.HashPublished || k == chunkkernel.Absent }
	_, ok, err := s.rec.ApplyIf(chunk, chunkkernel.Evict, dash, nil, clean)
	if err != nil {
		if isShellDefect(err) {
			s.defect(chunk, chunkkernel.Evict, err)
		}
		return false, err // a page write's I/O error is the evict's result, not a shell defect
	}
	if !ok {
		s.mu.Lock()
		s.skippedEvicts++
		s.mu.Unlock()
		return false, nil
	}
	// The receipt: the page holding the chunk is durable with A, whether this
	// call changed it (HP to A, written before Apply returned) or a retry
	// finds it already A in memory after a failed page write.
	if err := s.rec.PersistSegmentOf(chunk); err != nil {
		return false, err
	}
	return true, nil
}

// changedAll is a BASE install completing (before the checkpoint passes
// it): the base is whole and local, so every chunk's coverage is all and its
// bytes are not known equal to HEAD's (U). Changed fires at run time from a
// store fact; every result of Changed is a candidate or absent, never clean.
func (s *chunkRecordShadow) changedAll() {
	for i := uint64(0); i < s.rec.chunks; i++ {
		s.changed(i, "all")
	}
}

// changed is Changed with coverage cov (none, some, all) from the store.
func (s *chunkRecordShadow) changed(chunk uint64, cov string) {
	if _, err := s.rec.Apply(chunk, chunkkernel.Changed, chunkkernel.Arg{Value: cov}, nil); err != nil {
		s.defect(chunk, chunkkernel.Changed, err)
	}
}

func dash(chunkkernel.Kind) chunkkernel.Arg { return chunkkernel.Arg{Value: "-"} }

// isShellDefect: a kernel refusal or a refused hash evidence, a shell event
// the record should never have been sent (as opposed to a page I/O error).
func isShellDefect(err error) bool {
	var cd *chunkkernel.CallerDefect
	return errors.As(err, &cd) || errors.Is(err, ErrChunkRecordStaleCommit) || errors.Is(err, ErrChunkRecordNoHash)
}

// openedChangedLocked: on a record opened from its pages, a chunk the open
// judged changed (U: its store position was above its page, for example a
// cut's commit whose page write a crash lost) and not written since (its
// version is still the open's, 0). The engine knows the commit and does not
// name it; the record compares it once. Caller holds s.mu.
func (s *chunkRecordShadow) openedChangedLocked(chunk uint64, k chunkkernel.Kind) bool {
	return s.v11 && k == chunkkernel.Unknown && s.version != nil && s.version(chunk) == 0
}

// OpenedClean: on a record opened from its pages, a chunk its page holds
// clean (HP), not judged changed at open and not written since (version 0).
// The engine loses its clean marks at a restart and compares such a chunk
// again; the record remembers it (an exemption the checker names). The
// caller (the barrier check's skip) holds the record's lock.
func (s *chunkRecordShadow) openedCleanRecLocked(chunk uint64) bool {
	return s.v11 && s.version != nil && s.version(chunk) == 0 && kindByCode[s.rec.kinds[chunk]] == chunkkernel.HashPublished
}

// scratchHoldsLocked reports whether a P chunk's scratch-cut exemption
// still holds: the chunk keeps the version the scratch cut captured. A
// write since (P stays P) ends it. Caller holds s.mu.
func (s *chunkRecordShadow) scratchHoldsLocked(chunk uint64, k chunkkernel.Kind) bool {
	v, ok := s.scratchP[chunk]
	return ok && k == chunkkernel.Partial && s.version != nil && s.version(chunk) == v
}

// errShadowMiss is what a test sees when the record missed a candidate.
var errShadowMiss = errors.New("storage: chunk record shadow: an engine candidate is not a record candidate")

// check compares the engine's candidates at a barrier with the record's.
// skip names the chunks exempt from coverage (an own batch's). It returns
// the misses and, when withExtra (tests: a full scan of the record, too
// slow for a barrier), the record's extra candidates. Caller holds stMu.
func (s *chunkRecordShadow) check(engine map[uint64]bool, skip func(uint64) bool, withExtra, proceeds bool) (miss, extra []uint64) {
	return s.checkAfter(engine, skip, nil, withExtra, proceeds)
}

// checkAfter is check for candidates judged after the guest pause: after,
// when set, names the chunks written since the barrier (the record already
// counts those writes), which are no record extra of this cut.
func (s *chunkRecordShadow) checkAfter(engine map[uint64]bool, skip, after func(uint64) bool, withExtra, proceeds bool) (miss, extra []uint64) {
	s.rec.mu.Lock()
	for idx := range engine {
		if !isRecordCandidate(kindByCode[s.rec.kinds[idx]]) && !skip(idx) {
			miss = append(miss, idx)
		}
	}
	if withExtra || (shadowFindings != nil && proceeds) { // tests only: O(chunks), never at a production barrier
		s.mu.Lock()
		s.fullScans++
		for idx, code := range s.rec.kinds {
			k := kindByCode[code]
			if isRecordCandidate(k) && !engine[uint64(idx)] && !s.scratchHoldsLocked(uint64(idx), k) && !s.openedChangedLocked(uint64(idx), k) && (after == nil || !after(uint64(idx))) {
				extra = append(extra, uint64(idx))
			}
		}
		s.mu.Unlock()
	}
	s.rec.mu.Unlock()
	s.mu.Lock()
	s.misses += uint64(len(miss))
	s.extra += uint64(len(extra))
	s.mu.Unlock()
	if len(extra) > 0 && shadowFindings != nil {
		msg := fmt.Sprintf("chunk record shadow: %d record candidates the engine does not name (first chunk %d, kind %s)", len(extra), extra[0], s.rec.Kind(extra[0]))
		log.Printf("level=WARN %s", msg)
		shadowFindings(msg)
	}
	if len(miss) > 0 {
		msg := fmt.Sprintf("chunk record shadow: %d engine candidates are not record candidates (first chunk %d, kind %s): %v", len(miss), miss[0], s.rec.Kind(miss[0]), errShadowMiss)
		log.Printf("level=WARN %s", msg)
		if f := shadowFindings; f != nil {
			f(msg)
		}
	}
	return miss, extra
}
