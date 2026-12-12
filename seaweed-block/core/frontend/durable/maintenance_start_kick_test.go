package durable

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// After a restart with dirty chunks the first cleaning waits for the first
// cut attempt (TestDirtyStartCleaningWaitsForFirstCutAttempt). With
// background capture off no cut comes on its own, so a snapshot delete's
// kick would wait up to one maintenance interval, answering layout_busy.
// A kick during that wait makes the holder attempt the first cut now; the
// ordering stays: cleaning only after the attempt returns.

// kickStartLayer is a dirty layer whose cut attempts are counted; release,
// when set, holds an attempt until closed. running reports a cut someone
// else runs (CurrentCut); counts makes a returned attempt count in the
// store-attempt counters (an aborted one does not).
type kickStartLayer struct {
	storage.ChunkLayer
	calls, done atomic.Int32
	running     atomic.Bool
	counts      bool
	release     chan struct{}
	err         error
}

func (l *kickStartLayer) Fenced() bool { return false }
func (l *kickStartLayer) Stats() storage.ChunkLayerStats {
	st := storage.ChunkLayerStats{DirtyChunks: 1}
	if l.counts {
		st.CutsFailed = uint64(l.done.Load())
	}
	if l.running.Load() {
		st.CurrentCut = &storage.CurrentCutStatus{Phase: "stage"}
	}
	return st
}
func (l *kickStartLayer) Cut(ctx context.Context) (storage.ChunkCutResult, error) {
	l.calls.Add(1)
	if l.release != nil {
		select {
		case <-l.release:
		case <-ctx.Done():
		}
	}
	l.done.Add(1)
	return storage.ChunkCutResult{}, l.err
}

// runStartLoop runs the maintenance loop of a layer still in its startup
// wait (an hour away), with capture off.
func runStartLoop(t *testing.T, p *DurableProvider, layer storage.ChunkLayer, kick chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	start := &maintenanceStart{attempts: cutAttempts(layer.Stats()), deadline: time.Now().Add(time.Hour)}
	go func() {
		defer close(done)
		p.chunkMaintenanceLoop(ctx, "v1", layer, func() bool { return true }, kick, start)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("the maintenance loop did not stop")
		}
	})
}

func eventually(t *testing.T, within time.Duration, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(within); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("not within %s: %s", within, what)
}

func kickNow(kick chan struct{}) {
	select {
	case kick <- struct{}{}:
	default:
	}
}

// the stated bound: cleaning within 2 s of the kick's cut attempt returning
const startKickBound = 2 * time.Second

// (1) a kick during the startup wait: exactly one cut attempt, then
// cleaning within the bound, never before the attempt returns.
func TestDirtyStartKickAttemptsTheFirstCutNow(t *testing.T) {
	c := &countingPass{n: make(chan int, 8)}
	p := &DurableProvider{cfg: ProviderConfig{ChunkMaintenanceInterval: time.Hour, ChunkMaintenance: c.run}}
	layer := &kickStartLayer{release: make(chan struct{}), counts: true}
	kick := make(chan struct{}, 1)
	runStartLoop(t, p, layer, kick)
	c.none(t, 200*time.Millisecond)
	if n := layer.calls.Load(); n != 0 {
		t.Fatalf("%d cut attempts without a kick", n)
	}
	kickNow(kick)
	eventually(t, startKickBound, "the kick's cut attempt", func() bool { return layer.calls.Load() == 1 })
	c.none(t, 300*time.Millisecond) // the attempt has not returned
	close(layer.release)
	if n := c.next(t, startKickBound); n != 1 {
		t.Fatalf("pass %d after the attempt; want 1", n)
	}
	if n := layer.calls.Load(); n != 1 {
		t.Errorf("%d cut attempts; want exactly 1", n)
	}
}

// (2) the attempt fails or aborts without moving the store-attempt counters
// (an abort such as cow_capacity): the wait still ends and cleaning runs.
func TestDirtyStartKickAbortedAttemptStillEndsTheWait(t *testing.T) {
	for name, counts := range map[string]bool{"aborted (counters unmoved)": false, "failed (counted)": true} {
		t.Run(name, func(t *testing.T) {
			c := &countingPass{n: make(chan int, 8)}
			p := &DurableProvider{cfg: ProviderConfig{ChunkMaintenanceInterval: time.Hour, ChunkMaintenance: c.run}}
			layer := &kickStartLayer{counts: counts, err: errors.New("storage: cut aborted: cow_capacity")}
			kick := make(chan struct{}, 1)
			runStartLoop(t, p, layer, kick)
			kickNow(kick)
			if n := c.next(t, startKickBound); n != 1 {
				t.Fatalf("pass %d; want 1", n)
			}
			if n := layer.calls.Load(); n != 1 {
				t.Errorf("%d cut attempts; want 1", n)
			}
		})
	}
}

// (3) kicks while an attempt is in flight start no second cut: neither more
// kicks during the loop's own attempt, nor a kick while a cut someone else
// started is running (that cut is the first attempt).
func TestDirtyStartKicksDuringAnAttemptStartNoSecondCut(t *testing.T) {
	c := &countingPass{n: make(chan int, 8)}
	p := &DurableProvider{cfg: ProviderConfig{ChunkMaintenanceInterval: time.Hour, ChunkMaintenance: c.run}}
	layer := &kickStartLayer{release: make(chan struct{}), counts: true}
	kick := make(chan struct{}, 1)
	runStartLoop(t, p, layer, kick)
	kickNow(kick)
	eventually(t, startKickBound, "the kick's cut attempt", func() bool { return layer.calls.Load() == 1 })
	for i := 0; i < 3; i++ {
		kickNow(kick)
		time.Sleep(50 * time.Millisecond)
	}
	if n := layer.calls.Load(); n != 1 {
		t.Fatalf("%d cut attempts while the first was in flight; want 1", n)
	}
	close(layer.release)
	c.next(t, startKickBound)
	if n := layer.calls.Load(); n != 1 {
		t.Errorf("%d cut attempts; want 1", n)
	}

	c2 := &countingPass{n: make(chan int, 8)}
	p2 := &DurableProvider{cfg: ProviderConfig{ChunkMaintenanceInterval: time.Hour, ChunkMaintenance: c2.run}}
	other := &kickStartLayer{counts: true}
	other.running.Store(true) // a cut started elsewhere (a request or a snapshot) is running
	kick2 := make(chan struct{}, 1)
	runStartLoop(t, p2, other, kick2)
	kickNow(kick2)
	c2.none(t, 400*time.Millisecond)
	if n := other.calls.Load(); n != 0 {
		t.Fatalf("%d cut attempts beside a running cut; want 0", n)
	}
	other.done.Add(1) // that cut returns: it was the first attempt
	other.running.Store(false)
	if n := c2.next(t, startKickBound); n != 1 {
		t.Fatalf("pass %d after the running cut returned; want 1", n)
	}
	if n := other.calls.Load(); n != 0 {
		t.Errorf("%d cut attempts; want 0", n)
	}
}

// A kick during the wait, after a cut started elsewhere ended without
// moving the counters (aborted), attempts the first cut then.
func TestDirtyStartKickDuringTheWaitAttemptsTheCut(t *testing.T) {
	c := &countingPass{n: make(chan int, 8)}
	p := &DurableProvider{cfg: ProviderConfig{ChunkMaintenanceInterval: time.Hour, ChunkMaintenance: c.run}}
	layer := &kickStartLayer{}
	layer.running.Store(true)
	kick := make(chan struct{}, 1)
	runStartLoop(t, p, layer, kick)
	kickNow(kick)
	time.Sleep(300 * time.Millisecond)
	layer.running.Store(false) // ended without moving the counters
	c.none(t, 300*time.Millisecond)
	if n := layer.calls.Load(); n != 0 {
		t.Fatalf("%d cut attempts before the second kick; want 0", n)
	}
	kickNow(kick)
	if n := c.next(t, startKickBound); n != 1 {
		t.Fatalf("pass %d; want 1", n)
	}
	if n := layer.calls.Load(); n != 1 {
		t.Errorf("%d cut attempts; want 1", n)
	}
}

// With background capture on, the capture loop makes the first attempt: a
// kick starts none.
func TestDirtyStartKickWithCaptureOnStartsNoCut(t *testing.T) {
	c := &countingPass{n: make(chan int, 8)}
	p := &DurableProvider{cfg: ProviderConfig{ChunkCaptureInterval: time.Hour, ChunkMaintenanceInterval: time.Hour, ChunkMaintenance: c.run}}
	layer := &kickStartLayer{counts: true}
	kick := make(chan struct{}, 1)
	runStartLoop(t, p, layer, kick)
	kickNow(kick)
	c.none(t, 400*time.Millisecond)
	if n := layer.calls.Load(); n != 0 {
		t.Fatalf("%d cut attempts with capture on; want 0", n)
	}
	layer.done.Add(1) // the capture loop's attempt
	if n := c.next(t, startKickBound); n != 1 {
		t.Fatalf("pass %d after the capture attempt; want 1", n)
	}
}
