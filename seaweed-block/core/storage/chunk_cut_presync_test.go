package storage

import (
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
