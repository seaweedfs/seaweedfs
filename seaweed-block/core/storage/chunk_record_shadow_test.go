package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// lazyFreshVolume is a fresh-from-HEAD volume no read has filled: every
// chunk HEAD names is absent. Its flusher runs only when a test asks.
func lazyFreshVolume(t *testing.T) (*WALStore, *chunkLayerImpl, *fakeChunkRemote) {
	t.Helper()
	src := make([]byte, ctNumBlocks*ctBlockSize)
	for lba := 0; lba < ctNumBlocks; lba++ {
		copy(src[lba*ctBlockSize:], makeBlock(ctBlockSize, byte(0x40+lba)))
	}
	f := newFakeChunkRemote()
	f.seedHead(t, src, 10, 1)
	s, _ := newChunkTestStore(t)
	s.DisableAutoFlushForRecoveryTest()
	if err := s.SeedChunkFrontier(10); err != nil {
		t.Fatal(err)
	}
	cfg := ctConfig(2)
	cfg.FreshFromHead = true
	return s, mustAttach(t, s, f, cfg).(*chunkLayerImpl), f
}

func shadowKind(l *chunkLayerImpl, idx uint64) chunkkernel.Kind { return l.shadow.rec.Kind(idx) }

func shadowDefects(l *chunkLayerImpl) int {
	l.shadow.mu.Lock()
	defer l.shadow.mu.Unlock()
	return l.shadow.defects
}

// E1a/E1b: a write's argument is the store bitmap's coverage after it.
//   - A guest write to an absent chunk is P (some): the per-block bitmap of
//     an absent chunk (localBlocks) records only blocks that land in the
//     extent directly, and a flushed WAL write does not land that way on v3.
//     Writing every block and flushing leaves P; a cut of it is a scratch cut
//     (M1): no Hash, no Commit, no refusal.
//   - Blocks landing directly (a BASE block) fill the bitmap: on v1.0, P
//     while it is partial, U on the last block (never all from one block);
//     mutant (E1b removed): the chunk stays P. On v1.1 the engine's bitmap
//     is never an event's coverage (ChunkStateK3 write_engine_view): the
//     chunk stays P until the BASE completion's Changed(all).
func TestShadowWriteCoverageFollowsTheStoreBitmap(t *testing.T) {
	s, l, _ := lazyFreshVolume(t)
	const idx = 1
	for i := uint32(0); i < ctChunkBlocks; i++ {
		if _, err := s.Write(idx*ctChunkBlocks+i, makeBlock(ctBlockSize, byte(0xC0+i))); err != nil {
			t.Fatal(err)
		}
		// On v1.1 the store's bits mark each write at its WAL insert, so the
		// last missing block's write is all (U); on v1.0 the bitmap learns
		// only direct landings, and the chunk stays P.
		want := chunkkernel.Partial
		if l.shadow.v11 && i == ctChunkBlocks-1 {
			want = chunkkernel.Unknown
		}
		if k := shadowKind(l, idx); k != want {
			t.Fatalf("after %d of %d blocks in the WAL: %s, want %s", i+1, ctChunkBlocks, k, want)
		}
	}
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if k, want := shadowKind(l, idx), map[bool]chunkkernel.Kind{false: chunkkernel.Partial, true: chunkkernel.Unknown}[l.shadow.v11]; k != want {
		t.Fatalf("flushed guest writes: %s, want %s", k, want)
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if n := shadowDefects(l); n != 0 {
		t.Fatalf("%d shell events refused", n)
	}

	const base = 2
	for i := uint64(0); i < ctChunkBlocks; i++ {
		l.OnExtentWrite(base*ctChunkBlocks+i, 0) // a block landing directly
		want := chunkkernel.Partial
		if i == ctChunkBlocks-1 && !l.shadow.v11 {
			want = chunkkernel.Unknown
		}
		if k := shadowKind(l, base); k != want {
			t.Fatalf("after %d of %d direct blocks: %s, want %s", i+1, ctChunkBlocks, k, want)
		}
	}
	if n := shadowDefects(l); n != 0 {
		t.Fatalf("%d shell events refused", n)
	}
}

// E3: a fill that a write raced still resolves the absence (the engine's
// generation and HEAD ref guard), and the record follows the table: the
// write made the chunk P, the fill makes it U, not HP. A fill no write
// raced makes it HP with HEAD's hash.
func TestShadowFillRacedByAWriteEndsUnknown(t *testing.T) {
	s, l, f := lazyFreshVolume(t)
	const idx = 2
	release, held := make(chan struct{}), make(chan string, 1)
	f.mu.Lock()
	f.getHoldOne, f.getHoldIn = release, held
	f.mu.Unlock()
	read := make(chan error, 1)
	var once sync.Once
	letGo := func() { once.Do(func() { close(release) }) }
	// Registered before the reader starts: a failed check below still
	// releases the held fetch and joins the reader before the store closes.
	t.Cleanup(func() {
		letGo()
		select {
		case <-read:
		case <-time.After(ctLocalBound):
			t.Error("the reader did not return")
		}
	})
	go func() { _, err := s.Read(idx * ctChunkBlocks); read <- err }()
	select {
	case <-held:
	case err := <-read:
		read <- err // keep it for the cleanup's join
		t.Fatalf("setup: the read returned before its fetch was held: %v", err)
	case <-time.After(ctLocalBound):
		t.Fatal("setup: the fetch was never held")
	}
	if _, err := s.Write(idx*ctChunkBlocks+2, makeBlock(ctBlockSize, 0xE1)); err != nil {
		t.Fatal(err)
	}
	if k := shadowKind(l, idx); k != chunkkernel.Partial {
		t.Fatalf("a write during the fetch: %s, want P", k)
	}
	letGo()
	var readErr error
	select {
	case readErr = <-read:
		read <- readErr // keep it for the cleanup's join
	case <-time.After(ctLocalBound):
		t.Fatal("the released read did not return")
	}
	if readErr != nil {
		t.Fatal(readErr)
	}
	if k := shadowKind(l, idx); k != chunkkernel.Unknown {
		t.Fatalf("the raced fill: %s, want U", k)
	}
	if _, err := s.Read(3 * ctChunkBlocks); err != nil {
		t.Fatal(err)
	}
	if k := shadowKind(l, 3); k != chunkkernel.HashPublished {
		t.Fatalf("an unraced fill: %s, want HP", k)
	}
	l.stMu.Lock()
	want := l.headChunk(3).SHA256
	l.stMu.Unlock()
	l.shadow.rec.mu.Lock()
	got := l.shadow.rec.hashes[3]
	l.shadow.rec.mu.Unlock()
	if got != want {
		t.Fatal("the unraced fill's HP does not carry HEAD's hash")
	}
}

// M1: a cut of a chunk whose absence still stands (one block written, the
// others only in HEAD) hashes a payload whose missing blocks were merged
// from HEAD, not the local extent. The record gets no Hash or Commit for
// it, keeps it P (a candidate), and names it as a scratch cut; nothing is
// refused. If the engine filled the chunk instead, the record followed
// that fill.
func TestShadowCutOfAPartialChunkKeepsItPartial(t *testing.T) {
	s, l, _ := lazyFreshVolume(t)
	const idx = 3
	if _, err := s.Write(idx*ctChunkBlocks+1, makeBlock(ctBlockSize, 0xD1)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	l.stMu.Lock()
	absent := l.absent[idx]
	l.stMu.Unlock()
	k := shadowKind(l, idx)
	l.shadow.mu.Lock()
	_, scratch := l.shadow.scratchP[idx]
	l.shadow.mu.Unlock()
	switch {
	case absent && (k != chunkkernel.Partial || !scratch):
		t.Fatalf("absent after the cut: %s (scratch %v), want P from a scratch cut", k, scratch)
	case !absent && k != chunkkernel.HashPublished:
		t.Fatalf("filled by the cut: %s, want HP", k)
	}
	if n := shadowDefects(l); n != 0 {
		t.Fatalf("%d shell events refused", n)
	}
}

// E8: with no HEAD, a write checkpointed out of the WAL before attach stays
// a candidate (the map's dirt), so the record starts it U, never HP.
func TestShadowAttachKeepsACheckpointedWriteACandidate(t *testing.T) {
	withoutUpgradePass(t) // the upgrade's own state, or a measurement the pass only slows
	s, _ := newMappedCheckpointStoreV3(t)
	writeSynced(t, s, 5, 5)
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	cfg := ctConfig(1)
	cfg.Bitmap = nil
	cfg.FreshFromHead = true
	l := mustAttach(t, s, newFakeChunkRemote(), cfg).(*chunkLayerImpl)
	idx := uint64(5 / ctChunkBlocks)
	if k := shadowKind(l, idx); k != chunkkernel.Unknown {
		t.Fatalf("checkpointed write's chunk: %s, want U", k)
	}
	cands := l.captureCandidates()
	l.stMu.Lock()
	miss, _ := l.shadow.check(cands, func(uint64) bool { return false }, false, true)
	l.stMu.Unlock()
	if len(miss) != 0 {
		t.Fatalf("attach: engine candidates %v are not record candidates", miss)
	}
}

// E4-E6: a write between a cut's compare and its marks (and commit) is
// never met by the Hash or Commit bound to the captured version: both are
// skipped, nothing is refused, and the chunk stays U for the next cut,
// which publishes the write.
func TestShadowWriteRacingHashAndCommitIsSkippedNotRefused(t *testing.T) {
	s, l, f := filledFreshVolume(t)
	if _, err := s.Write(0, makeBlock(ctBlockSize, 0xB0)); err != nil { // chunk 0: a candidate
		t.Fatal(err)
	}
	local := makeBlock(ctBlockSize, 0xB7)
	l.testBeforeRecordMarksHook = func() {
		l.testBeforeRecordMarksHook = nil
		if _, err := s.Write(1, local); err != nil { // chunk 0 again, after the barrier
			t.Error(err)
		}
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if k := shadowKind(l, 0); k != chunkkernel.Unknown {
		t.Fatalf("written after its capture: %s, want U", k)
	}
	r, err := l.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(blockOf(f.imageOf(t, r.Head), 1), local) {
		t.Fatal("the next cut lost the write")
	}
	if k := shadowKind(l, 0); k != chunkkernel.HashPublished {
		t.Fatalf("after the next cut: %s, want HP", k)
	}
	if n := shadowDefects(l); n != 0 {
		t.Fatalf("%d shell events refused", n)
	}
}

// E7: an evict of a clean chunk makes it A; ZERO in HEAD and an already
// absent chunk get no event (HP and A stay); an evict that meets a chunk a
// write changed (U) is skipped and counted, never refused.
func TestShadowEvictEdges(t *testing.T) {
	s, l, f := filledFreshVolume(t)
	if err := l.EvictChunk(2); err != nil {
		t.Fatal(err)
	}
	if k := shadowKind(l, 2); k != chunkkernel.Absent {
		t.Fatalf("evicted clean chunk: %s, want A", k)
	}
	if err := l.EvictChunk(2); err != nil { // already absent
		t.Fatal(err)
	}
	if k := shadowKind(l, 2); k != chunkkernel.Absent {
		t.Fatalf("evicted again: %s, want A", k)
	}
	// Chunk 4 becomes ZERO in HEAD through a cut.
	for i := uint32(0); i < ctChunkBlocks; i++ {
		if _, err := s.Write(4*ctChunkBlocks+i, make([]byte, ctBlockSize)); err != nil {
			t.Fatal(err)
		}
	}
	r, err := l.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, inHead := r.Head.Chunks[4]; inHead {
		t.Fatal("setup: the zeroed chunk is still in HEAD")
	}
	if err := l.EvictChunk(4); err != nil {
		t.Fatal(err)
	}
	if k := shadowKind(l, 4); k != chunkkernel.HashPublished {
		t.Fatalf("ZERO in HEAD after an evict: %s, want HP", k)
	}
	_ = f
	// The record meets an evict after a write it saw and the engine's clean
	// check did not: skipped and counted.
	l.shadow.write(5, 0, func() {}, nil)
	_, _ = l.shadow.evict(5)
	l.shadow.mu.Lock()
	skipped := l.shadow.skippedEvicts
	l.shadow.mu.Unlock()
	if k := shadowKind(l, 5); k != chunkkernel.Unknown || skipped != 1 {
		t.Fatalf("evict after a write: %s, %d skipped; want U, 1", k, skipped)
	}
	if n := shadowDefects(l); n != 0 {
		t.Fatalf("%d shell events refused", n)
	}
}

// In shadow mode the record writes no page and no header: not for an
// evict's page-before-bytes, not for a flush. Mutant (noPages false): the
// evict writes its page.
func TestShadowRecordWritesNoPage(t *testing.T) {
	for _, shadow := range []bool{true, false} {
		dir := filepath.Join(t.TempDir(), "rec")
		r, err := newChunkRecordRuntime(dir, 2, 7, func() uint64 { return 1 },
			[]chunkkernel.Kind{chunkkernel.HashPublished, chunkkernel.Unknown}, make([][32]byte, 2), make([]uint64, 1), 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		r.noPages = shadow
		if eff, err := r.Apply(0, chunkkernel.Evict, chunkkernel.Arg{Value: "-"}, nil); err != nil || eff != chunkkernel.PageBeforeBytes {
			t.Fatalf("evict: %v %v", eff, err)
		}
		if shadow {
			if err := r.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		_, statErr := os.Stat(dir)
		wrote := statErr == nil
		if wrote == shadow {
			t.Fatalf("noPages=%v: record directory written=%v", shadow, wrote)
		}
	}
}

// The checker at the barrier is exact on a plain cut sequence: no engine
// candidate missing from the record, no record candidate the engine does
// not name. A write the record never heard of (its event removed) is a
// miss the checker reports.
func TestShadowCheckerIsExactAndCatchesAMissingWrite(t *testing.T) {
	s, l, _ := filledFreshVolume(t)
	var misses, extras [][]uint64
	l.testShadowCheck = func(miss, extra []uint64) { misses, extras = append(misses, miss), append(extras, extra) }
	if _, err := s.Write(ctChunkBlocks+1, makeBlock(ctBlockSize, 0xA1)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if len(misses) != 1 || len(misses[0]) != 0 || len(extras[0]) != 0 {
		t.Fatalf("plain cut: misses %v extras %v, want none", misses, extras)
	}
	// Remove E1a for one write: the record does not hear of it.
	found := 0
	prev := shadowFindings
	shadowFindings = func(string) { found++ }
	defer func() { shadowFindings = prev }()
	sh := l.shadow
	l.shadow = nil
	if _, err := s.Write(2*ctChunkBlocks, makeBlock(ctBlockSize, 0xA2)); err != nil {
		t.Fatal(err)
	}
	l.shadow = sh
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if last := misses[len(misses)-1]; len(last) != 1 || last[0] != 2 || found != 1 {
		t.Fatalf("a write with no event: misses %v, findings %d; want [2], 1", last, found)
	}
}

// M2: a HEAD that moved past this holder's base without superseding it and
// changed the chunk root fences the layer with errChunkForeignRoot; the
// record gets no event. A metadata-only move (same root) does not fence.
func TestShadowForeignRootWithoutSupersedeFences(t *testing.T) {
	for _, foreign := range []bool{false, true} {
		s, l, f := filledFreshVolume(t)
		if _, err := s.Write(0, makeBlock(ctBlockSize, 0x91)); err != nil {
			t.Fatal(err)
		}
		f.mu.Lock()
		f.beforeCAS = func(f *fakeChunkRemote) {
			cur := copyHead(f.head)
			if foreign {
				ref := cur.Chunks[6]
				ref.Key += "-foreign"
				cur.Chunks[6] = ref
			}
			f.installLocked(cur) // same holder and epoch: no supersede
		}
		f.mu.Unlock()
		before := shadowKind(l, 6)
		_, err := l.Cut(ctTimeout(t))
		if foreign {
			if !errors.Is(err, errChunkForeignRoot) || !errors.Is(err, errChunkLayerFenced) || !l.Fenced() {
				t.Fatalf("foreign root: err %v fenced %v; want errChunkForeignRoot and fenced", err, l.Fenced())
			}
		} else if l.Fenced() || errors.Is(err, errChunkForeignRoot) {
			t.Fatalf("metadata-only move: err %v fenced %v; want no fence", err, l.Fenced())
		}
		if after := shadowKind(l, 6); after != before {
			t.Fatalf("foreign=%v: chunk 6 went %s -> %s; want no event", foreign, before, after)
		}
	}
}

// M4: Recover's republished dirt reaches the record as Changed for the
// chunks it names; a clean chunk is untouched. Mutant (the Recover event
// removed): the recovered chunk stays HP and the checker reports it.
func TestShadowRecoverChangesOnlyTheRecoveredChunks(t *testing.T) {
	s, l, _ := filledFreshVolume(t)
	s.DisableAutoFlushForRecoveryTest()
	if _, err := s.Write(ctChunkBlocks, makeBlock(ctBlockSize, 0x81)); err != nil { // chunk 1
		t.Fatal(err)
	}
	// Forget the write in the record only, as if its event were lost: only
	// Recover's event can bring the chunk back.
	l.shadow.rec.mu.Lock()
	l.shadow.rec.kinds[1] = 5 // HP
	l.shadow.rec.mu.Unlock()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if k := shadowKind(l, 1); k != chunkkernel.Unknown {
		t.Fatalf("recovered chunk: %s, want U", k)
	}
	if k := shadowKind(l, 2); k != chunkkernel.HashPublished {
		t.Fatalf("clean chunk after Recover: %s, want HP", k)
	}
	var misses []uint64
	l.testShadowCheck = func(miss, _ []uint64) { misses = append(misses, miss...) }
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if len(misses) != 0 {
		t.Fatalf("after Recover the checker missed %v", misses)
	}
}

// M3: a BASE install completing makes the local image authoritative for
// every chunk: before the checkpoint passes it, each chunk gets Changed with
// coverage all, so no chunk the record held clean stays clean, and the next
// cut's checker finds every engine candidate named. Mutant (the completion
// event removed): the formerly clean chunk stays HP and the checker
// reports it.
func TestShadowBaseInstallCompletingChangesEveryChunk(t *testing.T) {
	s, _, l := mappedBASELayerV3(t)
	writeSynced(t, s, 5, 5)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	const clean = 9
	if k := shadowKind(l, clean); k != chunkkernel.HashPublished {
		t.Fatalf("setup: chunk %d is %s after the first cut, want HP", clean, k)
	}
	h, err := s.BeginBaseInstall(7, idA)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.WriteBase(5, blk(0x55)); err != nil {
		t.Fatal(err)
	}
	if err := h.MarkBaseComplete(); err != nil {
		t.Fatal(err)
	}
	if k := shadowKind(l, clean); k != chunkkernel.Unknown {
		t.Fatalf("after the BASE install completed: chunk %d is %s, want U", clean, k)
	}
	var misses []uint64
	l.testShadowCheck = func(miss, _ []uint64) { misses = append(misses, miss...) }
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if len(misses) != 0 {
		t.Fatalf("after the BASE install the checker missed %v", misses)
	}
	if n := shadowDefects(l); n != 0 {
		t.Fatalf("%d shell events refused", n)
	}
}

// E6 at a delayed settlement: a cut whose CAS outcome is unknown leaves its
// captured chunk HU; the settlement that later finds the proposal landed
// commits it (HP). A write before the settlement keeps the chunk a
// candidate: its old Commit is skipped, and the next cut publishes it.
func TestShadowDelayedSettlementCommitsTheCapturedChunks(t *testing.T) {
	for _, writeFirst := range []bool{false, true} {
		s, l, f := filledFreshVolume(t)
		if _, err := s.Write(ctChunkBlocks, makeBlock(ctBlockSize, 0x61)); err != nil { // chunk 1
			t.Fatal(err)
		}
		f.mu.Lock()
		f.casModes = []fakeCASMode{casDeferred}
		f.mu.Unlock()
		if _, err := l.Cut(ctTimeout(t)); !errors.Is(err, errChunkCASOutcomeUnknown) {
			t.Fatalf("setup: cut with a retained CAS: %v", err)
		}
		if k := shadowKind(l, 1); k != chunkkernel.HashUnpublished {
			t.Fatalf("captured, outcome unknown: %s, want HU", k)
		}
		if f.releaseDeferredCAS() != 1 {
			t.Fatal("setup: the retained CAS did not apply")
		}
		local := makeBlock(ctBlockSize, 0x62)
		if writeFirst {
			if _, err := s.Write(ctChunkBlocks+1, local); err != nil {
				t.Fatal(err)
			}
		}
		if err := l.resolvePending(ctTimeout(t)); err != nil {
			t.Fatal(err)
		}
		want := chunkkernel.HashPublished
		if writeFirst {
			want = chunkkernel.Unknown
		}
		if k := shadowKind(l, 1); k != want {
			t.Fatalf("writeFirst=%v: after the settlement %s, want %s", writeFirst, k, want)
		}
		r, err := l.Cut(ctTimeout(t))
		if err != nil {
			t.Fatal(err)
		}
		if writeFirst && !bytes.Equal(blockOf(f.imageOf(t, r.Head), ctChunkBlocks+1), local) {
			t.Fatal("the next cut lost the write made before the settlement")
		}
		if k := shadowKind(l, 1); k != chunkkernel.HashPublished {
			t.Fatalf("writeFirst=%v: after the next cut %s, want HP", writeFirst, k)
		}
		if n := shadowDefects(l); n != 0 {
			t.Fatalf("%d shell events refused", n)
		}
	}
}

// The production barrier check is bounded by the engine's candidates: on a
// 262,144-chunk record with one candidate it looks that candidate up and
// never scans the record (the full scan is the test build's).
func TestShadowProductionCheckDoesNotScanTheRecord(t *testing.T) {
	const chunks = 262144
	kinds := make([]chunkkernel.Kind, chunks)
	for i := range kinds {
		kinds[i] = chunkkernel.HashPublished
	}
	kinds[7] = chunkkernel.Unknown
	rec, err := newChunkRecordRuntime("", chunks, 1, func() uint64 { return 0 }, kinds, make([][32]byte, chunks), make([]uint64, chunkRecordSegments(chunks)), 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	rec.noPages = true
	sh := &chunkRecordShadow{rec: rec}
	prev := shadowFindings
	shadowFindings = nil // as in production
	defer func() { shadowFindings = prev }()
	miss, extra := sh.check(map[uint64]bool{7: true}, func(uint64) bool { return false }, false, true)
	if len(miss) != 0 || extra != nil || sh.fullScans != 0 {
		t.Fatalf("production check: miss %v extra %v full scans %d; want none, none, 0", miss, extra, sh.fullScans)
	}
	if _, extra = sh.check(map[uint64]bool{}, func(uint64) bool { return false }, true, true); sh.fullScans != 1 || len(extra) != 1 || extra[0] != 7 {
		t.Fatalf("test check: extra %v full scans %d; want [7], 1", extra, sh.fullScans)
	}
}

// The scratch-cut exemption holds only at the version the scratch cut
// captured: a write since (the chunk stays P) ends it, and a stale capture
// (taken before a write) never grants it. Each case leaves a P chunk the
// engine does not name, and only the unchanged post-scratch case is exempt.
func TestShadowScratchExemptionIsBoundToItsCapturedVersion(t *testing.T) {
	for _, c := range []struct {
		name   string
		before bool // a write before the capture is hashed (the capture is stale)
		after  bool // a write after the scratch capture
		exempt bool
	}{{"unchanged after the scratch cut", false, false, true}, {"written after it", false, true, false}, {"stale capture", true, false, false}} {
		t.Run(c.name, func(t *testing.T) {
			s, l, _ := lazyFreshVolume(t)
			const idx = 3
			if _, err := s.Write(idx*ctChunkBlocks+1, makeBlock(ctBlockSize, 0xD1)); err != nil {
				t.Fatal(err)
			}
			captured := capturedChunk{idx: idx, version: l.chunkVersion(idx), sum: [32]byte{1}}
			if c.before {
				if _, err := s.Write(idx*ctChunkBlocks+2, makeBlock(ctBlockSize, 0xD2)); err != nil {
					t.Fatal(err)
				}
			}
			l.shadow.hashed(captured, func() uint64 { return l.chunkVersion(idx) }, chunkHead{})
			if c.after {
				if _, err := s.Write(idx*ctChunkBlocks+2, makeBlock(ctBlockSize, 0xD3)); err != nil {
					t.Fatal(err)
				}
			}
			if k := shadowKind(l, idx); k != chunkkernel.Partial {
				t.Fatalf("setup: %s, want P", k)
			}
			prev := shadowFindings
			shadowFindings = nil // this control asserts its own extra
			defer func() { shadowFindings = prev }()
			l.stMu.Lock()
			_, extra := l.shadow.check(map[uint64]bool{}, func(uint64) bool { return false }, true, true)
			l.stMu.Unlock()
			named := false
			for _, e := range extra {
				named = named || e == idx
			}
			if named == c.exempt {
				t.Fatalf("chunk %d reported as an extra: %v, want %v", idx, named, !c.exempt)
			}
		})
	}
}

// E6 on a v1.0 shadow: a cut captured a written absent chunk while its
// absence stood (P: Hash skipped), and the flusher then completed the
// chunk's local bits (landed, P to U, with no write and so no version
// change) before the cut published. The publish's Commit at the captured
// version meets U: it is skipped, not sent (the kernel refuses U/Commit),
// and the chunk stays U, a candidate for the next cut.
func TestShadowCommitAfterAChunkLandedSinceItsScratchCaptureIsSkipped(t *testing.T) {
	s, l, _ := lazyFreshVolume(t)
	const idx = 3
	if _, err := s.Write(idx*ctChunkBlocks+1, makeBlock(ctBlockSize, 0xD3)); err != nil {
		t.Fatal(err)
	}
	if k := shadowKind(l, idx); k != chunkkernel.Partial {
		t.Fatalf("setup: the written absent chunk is %s, want P", k)
	}
	current := func() uint64 { return l.chunkVersion(idx) }
	c := capturedChunk{idx: idx, version: current(), sum: [32]byte{1}}
	l.shadow.hashed(c, current, chunkHead{}) // the cut's compare: skipped on P (a scratch capture)
	l.stMu.Lock()
	l.shadow.landed(idx) // the flusher completes the chunk's local bits
	l.stMu.Unlock()
	if k := shadowKind(l, idx); k != chunkkernel.Unknown || current() != c.version {
		t.Fatalf("setup: after landing %s at version %d, want U at the captured version %d", k, current(), c.version)
	}
	l.shadowCommit([]capturedChunk{c}, map[uint64]uint64{idx: c.version}) // the publish
	if n := shadowDefects(l); n != 0 {
		t.Fatalf("%d shell events refused: Commit was sent for a chunk the record holds U", n)
	}
	if k := shadowKind(l, idx); k != chunkkernel.Unknown {
		t.Fatalf("after the publish: %s, want U (a candidate for the next cut)", k)
	}
}

// The model's premise "every record state change moves the chunk version"
// holds on v1.1 only: there an extent write never lands an absent chunk
// (the write's own event carries the store's bits), so completing a written
// chunk's local bits through the flusher leaves its kind and version as they
// were. On v1.0 the same extent writes land it (P to U) with no version
// change: the case the Commit guard covers.
func TestShadowExtentWritesLandAnAbsentChunkOnlyOnV10(t *testing.T) {
	for _, v11 := range []bool{true, false} {
		t.Run(map[bool]string{true: "v1.1", false: "v1.0"}[v11], func(t *testing.T) {
			if v11 {
				withV11Format(t)
			} else {
				v10Only(t) // the control is v1.0's, whatever format the run selected
			}
			s, l, _ := lazyFreshVolume(t)
			const idx = 3
			lsn, err := s.Write(idx*ctChunkBlocks+1, makeBlock(ctBlockSize, 0xD4))
			if err != nil {
				t.Fatal(err)
			}
			kind, version := shadowKind(l, idx), l.chunkVersion(idx)
			if kind != chunkkernel.Partial {
				t.Fatalf("setup: the written absent chunk is %s, want P", kind)
			}
			for b := uint64(0); b < ctChunkBlocks; b++ {
				l.OnExtentWrite(idx*ctChunkBlocks+b, lsn) // the flusher's extent writes complete the local bits
			}
			after, v := shadowKind(l, idx), l.chunkVersion(idx)
			switch {
			case v11 && (after != kind || v != version):
				t.Fatalf("v1.1: extent writes moved the record %s->%s (version %d->%d): an extent write must not land a chunk", kind, after, version, v)
			case !v11 && (after != chunkkernel.Unknown || v != version):
				t.Fatalf("v1.0 control: %s at version %d, want U at the same version %d (landed)", after, v, version)
			}
			if n := shadowDefects(l); n != 0 {
				t.Fatalf("%d shell events refused", n)
			}
		})
	}
}
