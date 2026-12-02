package storage

import (
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// presyncCutAfterFill fills the volume with n writes, then cuts while a
// writer keeps writing (a loaded cut), under a sync cost model: a store
// Sync's file sync takes perWrite for every write since the previous one
// (write-back that grows with what is dirty). It returns the cut's stats.
func presyncCutAfterFill(t *testing.T, n int, perWrite time.Duration) chunkCutStats {
	t.Helper()
	s, _ := newChunkTestStore(t)
	l := mustAttach(t, s, newFakeChunkRemote(), ctConfig(1)).(*chunkLayerImpl)
	if _, err := l.Cut(ctTimeout(t)); err != nil { // the seed and an empty set
		t.Fatal(err)
	}
	var synced atomic.Uint64 // walMutation at the previous modelled sync
	synced.Store(s.walMutation.Load())
	s.testBeforeSyncCache = func() {
		now := s.walMutation.Load()
		pending := now - synced.Swap(now)
		time.Sleep(time.Duration(pending) * perWrite)
	}
	t.Cleanup(func() { s.testBeforeSyncCache = nil })
	for i := 0; i < n; i++ { // the fill: dirty, never synced
		if _, err := s.Write(uint32(i%ctNumBlocks), makeBlock(ctBlockSize, byte(i))); err != nil {
			t.Fatal(err)
		}
	}
	stop, done := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // the guest, writing through the cut
		defer wg.Done()
		defer close(done)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := s.Write(uint32(i%ctNumBlocks), makeBlock(ctBlockSize, byte(i))); err != nil {
				return
			}
			time.Sleep(200 * time.Microsecond)
		}
	}()
	r, err := l.Cut(ctTimeout(t))
	close(stop)
	select {
	case <-done:
	case <-time.After(ctLocalBound):
		t.Error("the writer did not stop")
	}
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	return r.Stats
}

// The first loaded cut after a fill: its in-pause sync does not grow with the
// fill. The pre-barrier sync pays the fill's write-back and repeats until the
// bytes dirtied during its last pass are at most the bound, so the pause
// flushes only that tail. (One pre-barrier sync left the pause the writes
// made during the fill's write-back, which grow with the fill.)
func TestTheFirstLoadedCutAfterAFillHasAFlatInPauseSync(t *testing.T) {
	const perWrite = 50 * time.Microsecond
	small := presyncCutAfterFill(t, 256, perWrite)
	large := presyncCutAfterFill(t, 4096, perWrite)
	smallPause, largePause := time.Duration(small.SyncNs), time.Duration(large.SyncNs)
	t.Logf("fill 256: pre %v (%d passes, tail %d B) in-pause %v; fill 4096: pre %v (%d passes, tail %d B) in-pause %v",
		time.Duration(small.PreSyncNs), small.PreSyncRounds, small.TailBytes, smallPause,
		time.Duration(large.PreSyncNs), large.PreSyncRounds, large.TailBytes, largePause)
	if largePause > 2*smallPause+5*time.Millisecond {
		t.Fatalf("the in-pause sync grew with the fill: %v after 256 writes, %v after 4096", smallPause, largePause)
	}
	for _, st := range []chunkCutStats{small, large} {
		if st.TailBytes > preSyncTailBound || st.TailOverBound {
			t.Fatalf("a cut left a pre-barrier tail of %d bytes (bound %d, over=%v)", st.TailBytes, preSyncTailBound, st.TailOverBound)
		}
	}
}

// When the tail never falls to the bound (sustained writes faster than the
// device; here the bound is forced below any tail), the pre-barrier sync
// stops after its last allowed pass, reports the tail above the bound as a
// finding, and the cut proceeds: a cut is never starved.
func TestAPreBarrierSyncThatCannotReachTheBoundStillCuts(t *testing.T) {
	saved := preSyncTailBound
	preSyncTailBound = 0 // every pass leaves some guest writes: never reached
	t.Cleanup(func() { preSyncTailBound = saved })
	st := presyncCutAfterFill(t, 64, 20*time.Microsecond)
	if st.PreSyncRounds != preSyncMaxRounds || !st.TailOverBound || st.TailBytes == 0 {
		t.Fatalf("an unreachable bound: %d passes (want %d), over=%v, tail %d B", st.PreSyncRounds, preSyncMaxRounds, st.TailOverBound, st.TailBytes)
	}
}

// The first loaded cut right after a fill, while the flusher drains it: the
// fill becomes drainable at the cut's first pre-barrier pass (the flusher
// writes only synced records), and from then on a flusher cycle lands in
// every pre-barrier pass (the test wakes the flusher at each pass and gives
// it up to 20 ms to write 1 MiB of extents). The last pass and the pause hold
// new extent writes, so the tail the pause flushes is the guest's alone,
// within the bound. (Without the hold, the cycle in the last pass leaves a
// tail of about 4 MiB, over the bound.)
func TestALoadedCutWhileTheFlusherDrainsHasABoundedTail(t *testing.T) {
	const blocks = 8192 // 32 MiB: a fill of distinct blocks leaves extent work to drain
	const perByte = 10 * time.Nanosecond
	s, err := CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "vol.bin"), blocks, ctBlockSize, WALStoreOptions{ChunkBlocks: ctChunkBlocks})
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { closeBounded(t, s) })
	l := mustAttach(t, s, newFakeChunkRemote(), ctConfig(1)).(*chunkLayerImpl)
	if _, err := l.Cut(ctTimeout(t)); err != nil { // the seed and an empty set
		t.Fatal(err)
	}
	s.flusher = newFlusher(s, flusherConfig{}) // the background flusher drains, as in production
	started := make(chan struct{})
	go s.flusher.runWithStartSignal(started)
	<-started
	var synced atomic.Uint64 // store-file bytes at the previous modelled sync
	synced.Store(s.storeFileDirtiedBytes())
	extent := func() uint64 { return s.flusher.instr.extentWriteBytes.Load() }
	s.testBeforeSyncCache = func() {
		if !l.paused { // a pre-barrier pass (this hook runs on the cut's goroutine): a flusher cycle lands in it
			before := extent()
			s.flusher.Notify()
			for deadline := time.Now().Add(20 * time.Millisecond); extent()-before < 1<<20 && time.Now().Before(deadline); {
				time.Sleep(time.Millisecond)
			}
		}
		now := s.storeFileDirtiedBytes()
		time.Sleep(time.Duration(now-synced.Swap(now)) * perByte)
	}
	t.Cleanup(func() { s.testBeforeSyncCache = nil })
	for i := 0; i < 4096; i++ { // the fill: 16 MiB of distinct blocks, never synced
		if _, err := s.Write(uint32(i), makeBlock(ctBlockSize, byte(i))); err != nil {
			t.Fatal(err)
		}
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // the guest, writing through the cut
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := s.Write(uint32(4096+i%4096), makeBlock(ctBlockSize, byte(i))); err != nil {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	r, err := l.Cut(ctTimeout(t))
	close(stop)
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	st := r.Stats
	t.Logf("pre %v (%d passes) tail %d B over=%v in-pause %v; flusher extent bytes %d",
		time.Duration(st.PreSyncNs), st.PreSyncRounds, st.TailBytes, st.TailOverBound, time.Duration(st.SyncNs), s.flusher.instr.extentWriteBytes.Load())
	if s.flusher.instr.extentWriteBytes.Load() == 0 {
		t.Fatal("setup: the flusher drained nothing during the cut")
	}
	if st.TailBytes > preSyncTailBound || st.TailOverBound {
		t.Fatalf("the tail the pause flushes: %d bytes (bound %d, over=%v)", st.TailBytes, preSyncTailBound, st.TailOverBound)
	}
	// The tail is what the checkers judge; the in-pause sync time is logged
	// (it also carries the host's real fsync, which can spike on a busy host).
}
