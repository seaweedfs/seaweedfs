package storage

import (
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"
)

// parkedOnBarrier counts the guest writes waiting for the capture barrier's
// read side: blocked in RLock, or (a write with an admission deadline)
// retrying TryRLock in acquireWriteLock. These are the writes the barrier's
// release lets in.
func parkedOnBarrier() int {
	buf := make([]byte, 1<<22)
	buf = buf[:runtime.Stack(buf, true)]
	n := 0
	for _, g := range strings.Split(string(buf), "\n\n") {
		waiting := strings.Contains(g, "sync.(*RWMutex).RLock") || strings.Contains(g, "(*WALStore).acquireWriteLock")
		if waiting && strings.Contains(g, "(*WALStore).WriteContext") {
			n++
		}
	}
	return n
}

// The guest pause ends where the capture barrier's Unlock starts. The Unlock
// itself (it wakes each reader blocked on the barrier before it returns), the
// flusher hold's release and the flusher's wake are reported apart in
// BarrierReleaseNs. With N writers seen parked on the barrier and the release
// step at the Unlock made slow (a stand-in for its wake work), the pause stays
// below that step for every N and the release time carries it. (A pause read
// after the Unlock carried the step: about 100 ms more.)
func TestTheBarrierPauseEndsAtUnlockAndItsReleaseIsReportedApart(t *testing.T) {
	const slowRelease = 100 * time.Millisecond
	for _, n := range []int{1, 64} {
		s, _ := newChunkTestStore(t)
		l := mustAttach(t, s, newFakeChunkRemote(), ctConfig(1)).(*chunkLayerImpl)
		if _, err := l.Cut(ctTimeout(t)); err != nil { // the seed and an empty set
			t.Fatal(err)
		}
		if _, err := s.Write(0, makeBlock(ctBlockSize, 0x41)); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, n)
		parked := 0
		l.testAfterBarrierSyncHook = func(uint64) { // under the barrier: these writers park on it
			l.testAfterBarrierSyncHook = nil
			for i := 0; i < n; i++ {
				go func(i int) {
					_, err := s.Write(uint32(1+i%(ctNumBlocks-1)), makeBlock(ctBlockSize, byte(i)))
					done <- err
				}(i)
			}
			for deadline := time.Now().Add(ctLocalBound); parked < n && time.Now().Before(deadline); {
				if parked = parkedOnBarrier(); parked < n {
					time.Sleep(time.Millisecond)
				}
			}
		}
		l.testBarrierUnlockHook = func() { time.Sleep(slowRelease) }
		r, err := l.Cut(ctTimeout(t))
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < n; i++ { // every parked writer finishes, bounded
			select {
			case werr := <-done:
				if werr != nil {
					t.Fatalf("a parked writer failed: %v", werr)
				}
			case <-time.After(ctLocalBound):
				t.Fatalf("N=%d: a parked writer did not finish", n)
			}
		}
		if parked < n {
			t.Fatalf("setup: N=%d: only %d writers were seen parked on the barrier", n, parked)
		}
		st := r.Stats
		pause, release := time.Duration(st.BarrierPauseNs), time.Duration(st.BarrierReleaseNs)
		t.Logf("N=%d (%d parked): pause %v (window setup %v), release %v", n, parked, pause, time.Duration(st.WindowSetupNs), release)
		if release < slowRelease {
			t.Errorf("N=%d: release %v, want at least the slow release step %v", n, release, slowRelease)
		}
		if pause >= slowRelease {
			t.Errorf("N=%d: pause %v includes the release step (%v): the pause must end where the Unlock starts", n, pause, slowRelease)
		}
		if time.Duration(st.WindowSetupNs) >= slowRelease {
			t.Errorf("N=%d: window setup %v includes the release step", n, time.Duration(st.WindowSetupNs))
		}
	}
}

// A cut whose in-pause sync fails splits its pause and release the same way:
// the pause it reports ends where the barrier's Unlock starts, so a slow
// release step is not in it. (The failed exit read the pause after the whole
// release: about 100 ms more.)
func TestAFailedBarrierSyncSplitsItsPauseFromItsRelease(t *testing.T) {
	const slowRelease = 100 * time.Millisecond
	s, _ := newChunkTestStore(t)
	l := mustAttach(t, s, newFakeChunkRemote(), ctConfig(1)).(*chunkLayerImpl)
	if _, err := l.Cut(ctTimeout(t)); err != nil { // the seed and an empty set
		t.Fatal(err)
	}
	if _, err := s.Write(0, makeBlock(ctBlockSize, 0x42)); err != nil {
		t.Fatal(err)
	}
	injected := errors.New("injected in-pause sync failure")
	s.testSyncCacheFault = func() error {
		if l.paused {
			return injected
		}
		return nil
	}
	t.Cleanup(func() { s.testSyncCacheFault = nil })
	pause, calls := time.Duration(-1), 0
	l.precopyPause = func(d time.Duration) { pause = d; calls++ } // the failed attempt's reported pause
	l.testBarrierUnlockHook = func() { time.Sleep(slowRelease) }
	if _, err := l.Cut(ctTimeout(t)); !errors.Is(err, injected) {
		t.Fatalf("the cut's answer: %v, want the in-pause sync's failure", err)
	}
	t.Logf("failed cut's pause %v (%d observations)", pause, calls)
	if calls != 1 || pause < 0 || pause >= slowRelease {
		t.Fatalf("failed cut's pause %v: want it to end where the Unlock starts (below the %v release step)", pause, slowRelease)
	}
}
