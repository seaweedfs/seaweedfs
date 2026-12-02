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
// (write-back that grows with what is dirty). It returns the cut's in-pause
// sync time and its pre-barrier sync time.
func presyncCutAfterFill(t *testing.T, n int, perWrite time.Duration) (inPause, pre time.Duration) {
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
	return time.Duration(r.Stats.SyncNs), time.Duration(r.Stats.PreSyncNs)
}

// The first loaded cut after a fill: its in-pause sync does not grow with the
// fill. The pre-barrier sync pays the fill's write-back and repeats until one
// round is short, so the pause flushes only what the guest wrote in about
// that window. (One pre-barrier sync left the pause the writes made during
// the fill's write-back, which grow with the fill.)
func TestTheFirstLoadedCutAfterAFillHasAFlatInPauseSync(t *testing.T) {
	const perWrite = 50 * time.Microsecond
	smallPause, smallPre := presyncCutAfterFill(t, 256, perWrite)
	largePause, largePre := presyncCutAfterFill(t, 4096, perWrite)
	t.Logf("fill 256: pre %v in-pause %v; fill 4096: pre %v in-pause %v", smallPre, smallPause, largePre, largePause)
	if largePause > 2*smallPause+5*time.Millisecond {
		t.Fatalf("the in-pause sync grew with the fill: %v after 256 writes, %v after 4096", smallPause, largePause)
	}
}
