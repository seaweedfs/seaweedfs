package durable

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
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
// store-attempt counters (a refused or yielded one does not).
type kickStartLayer struct {
	storage.ChunkLayer
	calls, done     atomic.Int32
	running, fenced atomic.Bool
	counts          bool
	release         chan struct{}
	err             error
	onReturn        func(ctxErr error) // called as an attempt returns
}

func (l *kickStartLayer) Fenced() bool { return l.fenced.Load() }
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
	if l.onReturn != nil {
		l.onReturn(ctx.Err())
	}
	l.done.Add(1)
	return storage.ChunkCutResult{}, l.err
}

// runStartLoop runs the maintenance loop of a layer still in its startup
// wait (an hour away), with capture off.
func runStartLoop(t *testing.T, p *DurableProvider, layer storage.ChunkLayer, kick chan struct{}) {
	t.Helper()
	runStartLoopFrom(t, p, layer, kick, &maintenanceStart{attempts: cutAttempts(layer.Stats()), deadline: time.Now().Add(time.Hour)})
}

func runStartLoopFrom(t *testing.T, p *DurableProvider, layer storage.ChunkLayer, kick chan struct{}, start *maintenanceStart) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.chunkMaintenanceLoop(ctx, "v1", layer, func() bool { return true }, kick, start, false, time.Time{})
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

// (2) whatever the attempt's result, the wait ends and cleaning runs: an
// abort (such as cow_capacity) is counted as a failed attempt, and a refused
// attempt moves no store-attempt counter at all.
func TestDirtyStartKickAttemptEndsTheWaitWhateverItsResult(t *testing.T) {
	for name, counts := range map[string]bool{"refused (counters unmoved)": false, "aborted (counted as failed)": true} {
		t.Run(name, func(t *testing.T) {
			c := &countingPass{n: make(chan int, 8)}
			p := &DurableProvider{cfg: ProviderConfig{ChunkMaintenanceInterval: time.Hour, ChunkMaintenance: c.run}}
			err := errors.New("storage: cut aborted: cow_capacity")
			if !counts {
				err = errors.New("storage: chunk capture refused")
			}
			layer := &kickStartLayer{counts: counts, err: err}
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
// moving the counters (refused), attempts the first cut then. In a bubble:
// synctest.Wait lets the first kick see the running cut before it ends.
func TestDirtyStartKickDuringTheWaitAttemptsTheCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &countingPass{n: make(chan int, 8)}
		p := &DurableProvider{cfg: ProviderConfig{ChunkMaintenanceInterval: time.Hour, ChunkMaintenance: c.run}}
		layer := &kickStartLayer{}
		layer.running.Store(true)
		start := &maintenanceStart{attempts: cutAttempts(layer.Stats()), deadline: time.Now().Add(time.Hour)}
		kick := make(chan struct{}, 1)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			p.chunkMaintenanceLoop(ctx, "v1", layer, func() bool { return true }, kick, start, false, time.Time{})
		}()
		defer func() { cancel(); <-done }()
		kickNow(kick)
		synctest.Wait()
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
	})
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

// The loop ends while its attempt runs (its context cancelled, or the
// volume fenced): the attempt's context is cancelled, and the loop returns
// only after the attempt has returned.
func TestDirtyStartKickAttemptIsJoinedWhenTheLoopEnds(t *testing.T) {
	for _, how := range []string{"cancel", "fence"} {
		t.Run(how, func(t *testing.T) {
			var mu sync.Mutex
			var order []string
			note := func(s string) { mu.Lock(); order = append(order, s); mu.Unlock() }
			p := &DurableProvider{cfg: ProviderConfig{ChunkMaintenanceInterval: time.Hour, ChunkMaintenance: func(context.Context, string) error { return nil }}}
			layer := &kickStartLayer{release: make(chan struct{}), counts: true} // never released: returns on its context
			var cutErr error
			layer.onReturn = func(err error) {
				time.Sleep(50 * time.Millisecond) // a slow return: the loop must wait for it
				cutErr = err
				note("attempt returned")
			}
			kick := make(chan struct{}, 1)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			start := &maintenanceStart{attempts: cutAttempts(layer.Stats()), deadline: time.Now().Add(time.Hour)}
			go func() {
				defer close(done)
				p.chunkMaintenanceLoop(ctx, "v1", layer, func() bool { return true }, kick, start, false, time.Time{})
				note("loop returned")
			}()
			kickNow(kick)
			eventually(t, startKickBound, "the kick's cut attempt", func() bool { return layer.calls.Load() == 1 })
			if how == "cancel" {
				cancel()
			} else {
				layer.fenced.Store(true)
			}
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("the loop did not end")
			}
			mu.Lock()
			defer mu.Unlock()
			if len(order) != 2 || order[0] != "attempt returned" || order[1] != "loop returned" {
				t.Fatalf("order %q; want the attempt to return before the loop", order)
			}
			if !errors.Is(cutErr, context.Canceled) {
				t.Errorf("attempt context error %v; want canceled", cutErr)
			}
		})
	}
}

// A route kick when the wait has nothing left to wait for (an attempt is
// already counted, or the interval has passed) starts no cut, and the pass
// runs. In a bubble: synctest.Wait lets any attempt the kick started reach
// Cut before the count is read.
func TestDirtyStartKickAfterTheWaitStartsNoCut(t *testing.T) {
	for _, over := range []string{"attempt counted", "deadline passed"} {
		t.Run(over, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var passes atomic.Int32
				p := &DurableProvider{cfg: ProviderConfig{ChunkMaintenanceInterval: time.Hour, ChunkMaintenance: func(context.Context, string) error { passes.Add(1); return nil }}}
				layer := &kickStartLayer{counts: true}
				start := &maintenanceStart{attempts: cutAttempts(layer.Stats()), deadline: time.Now().Add(time.Hour)}
				if over == "attempt counted" {
					layer.done.Add(1) // an attempt counted before the kick
				} else {
					start.deadline = time.Now().Add(-time.Second)
				}
				kick := make(chan struct{}, 1)
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan struct{})
				go func() {
					defer close(done)
					p.chunkMaintenanceLoop(ctx, "v1", layer, func() bool { return true }, kick, start, false, time.Time{})
				}()
				defer func() { cancel(); <-done }()
				kickNow(kick)
				synctest.Wait()
				if n := passes.Load(); n != 1 {
					t.Fatalf("%d passes; want 1", n)
				}
				if n := layer.calls.Load(); n != 0 {
					t.Errorf("%d cut attempts; want 0", n)
				}
			})
		})
	}
}

// A turn that began with the timer, a kick taken inside the wait, then a
// pass refused as busy: the kick is kept, so the next pass comes after the
// short retry, not after the interval.
func TestDirtyStartKickInsideTheWaitKeepsTheBusyRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var passes atomic.Int32
		p := &DurableProvider{cfg: ProviderConfig{ChunkMaintenanceInterval: time.Hour, ChunkMaintenance: func(context.Context, string) error {
			if passes.Add(1) == 1 {
				return layout.ErrBusy
			}
			return nil
		}}}
		layer := &kickStartLayer{err: errors.New("storage: chunk capture refused")} // a refusal: no counter moves
		kick := make(chan struct{}, 1)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		start := &maintenanceStart{attempts: cutAttempts(layer.Stats()), deadline: time.Now().Add(3 * time.Hour)}
		go func() {
			defer close(done)
			p.chunkMaintenanceLoop(ctx, "v1", layer, func() bool { return true }, kick, start, false, time.Time{})
		}()
		defer func() { cancel(); <-done }()
		time.Sleep(time.Hour + time.Second) // the timer's turn: now in the wait
		synctest.Wait()
		if n := passes.Load(); n != 0 {
			t.Fatalf("%d passes before the first attempt", n)
		}
		if n := layer.calls.Load(); n != 0 {
			t.Fatalf("%d cut attempts on the timer's turn; want 0", n)
		}
		kickNow(kick) // taken inside the wait
		time.Sleep(chunkSchedulePoll)
		synctest.Wait()
		if n := layer.calls.Load(); n != 1 {
			t.Fatalf("%d cut attempts after the kick in the wait; want 1", n)
		}
		if n := passes.Load(); n != 1 {
			t.Fatalf("%d passes after the attempt; want 1 (refused as busy)", n)
		}
		time.Sleep(maintenanceKickRetry + time.Second)
		synctest.Wait()
		if n := passes.Load(); n != 2 {
			t.Fatalf("%d passes %s after the busy pass; want the kick's retry, not the interval", n, maintenanceKickRetry+time.Second)
		}
	})
}

// queuedKickLayer holds the kicked attempt as if another cut held the
// capture lock, then runs the provider's capture guard, as admit does once
// the lock is taken. other counts that other cut's attempt.
type queuedKickLayer struct {
	storage.ChunkLayer
	other, counted atomic.Int32
	queued         chan struct{}
	release        chan struct{}
	refused        chan error
}

func (l *queuedKickLayer) Fenced() bool { return false }
func (l *queuedKickLayer) Stats() storage.ChunkLayerStats {
	return storage.ChunkLayerStats{DirtyChunks: 1, CutsOK: uint64(l.other.Load() + l.counted.Load())}
}
func (l *queuedKickLayer) Cut(ctx context.Context) (storage.ChunkCutResult, error) {
	close(l.queued)
	select {
	case <-l.release:
	case <-ctx.Done():
		return storage.ChunkCutResult{}, ctx.Err()
	}
	if err := captureGuard(ctx); err != nil {
		l.refused <- err
		return storage.ChunkCutResult{}, err
	}
	l.counted.Add(1)
	return storage.ChunkCutResult{}, nil
}

// A cut that took the capture lock between the kick's check and its own
// attempt is the first attempt: the queued kicked attempt is refused under
// the lock instead of cutting a second time.
func TestDirtyStartKickQueuedBehindAnotherCutIsRefused(t *testing.T) {
	c := &countingPass{n: make(chan int, 8)}
	p := &DurableProvider{cfg: ProviderConfig{ChunkMaintenanceInterval: time.Hour, ChunkMaintenance: c.run}}
	layer := &queuedKickLayer{queued: make(chan struct{}), release: make(chan struct{}), refused: make(chan error, 1)}
	kick := make(chan struct{}, 1)
	runStartLoop(t, p, layer, kick)
	kickNow(kick)
	select {
	case <-layer.queued:
	case <-time.After(startKickBound):
		t.Fatal("the kick started no cut attempt")
	}
	layer.other.Add(1)
	close(layer.release)
	select {
	case err := <-layer.refused:
		if !errors.Is(err, errFirstCutAttempted) {
			t.Fatalf("refused with %v; want errFirstCutAttempted", err)
		}
	case <-time.After(startKickBound):
		t.Fatal("the queued kicked attempt was not refused")
	}
	if n := c.next(t, startKickBound); n != 1 {
		t.Fatalf("pass %d; want 1", n)
	}
	if n := layer.counted.Load(); n != 0 {
		t.Errorf("the kicked attempt cut after another attempt counted (%d)", n)
	}
}

// A kick late in the startup wait whose attempt queues for the capture lock
// until after the wait's deadline: the wait ends and the cleaning runs, so
// the attempt is refused under the lock instead of cutting after it. The
// queue is shorter than the cut's progress window, so the attempt is still
// live when it gets the lock.
func TestDirtyStartKickQueuedPastTheWaitIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var passes atomic.Int32
		p := &DurableProvider{cfg: ProviderConfig{ChunkMaintenanceInterval: time.Hour, ChunkMaintenance: func(context.Context, string) error { passes.Add(1); return nil }}}
		layer := &queuedKickLayer{queued: make(chan struct{}), release: make(chan struct{}), refused: make(chan error, 1)}
		start := &maintenanceStart{attempts: cutAttempts(layer.Stats()), deadline: time.Now().Add(10 * time.Second)}
		kick := make(chan struct{}, 1)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			p.chunkMaintenanceLoop(ctx, "v1", layer, func() bool { return true }, kick, start, false, time.Time{})
		}()
		defer func() { cancel(); <-done }()
		kickNow(kick)
		synctest.Wait()
		select {
		case <-layer.queued:
		default:
			t.Fatal("the kick started no cut attempt")
		}
		time.Sleep(11 * time.Second) // the wait ends at its deadline
		synctest.Wait()
		if n := passes.Load(); n != 1 {
			t.Fatalf("%d passes after the wait's deadline; want 1", n)
		}
		close(layer.release) // the queued attempt takes the capture lock now
		synctest.Wait()
		select {
		case err := <-layer.refused:
			if !errors.Is(err, errFirstCutLate) {
				t.Errorf("refused with %v; want errFirstCutLate", err)
			}
		default:
			t.Error("the kicked attempt was admitted after the startup wait ended")
		}
		if n := layer.counted.Load(); n != 0 {
			t.Errorf("the kicked attempt cut after the wait ended and the cleaning ran (%d)", n)
		}
		if n := passes.Load(); n != 1 {
			t.Errorf("%d passes; want 1", n)
		}
	})
}

// manyAdmitsLayer runs the capture guard once per chunk admission, as a
// cut's copy does, and counts the Stats reads made during the cut.
type manyAdmitsLayer struct {
	storage.ChunkLayer
	inCut, reads atomic.Int32
	done         chan error
}

func (l *manyAdmitsLayer) Fenced() bool { return false }
func (l *manyAdmitsLayer) Stats() storage.ChunkLayerStats {
	if l.inCut.Load() == 1 {
		l.reads.Add(1)
	}
	return storage.ChunkLayerStats{DirtyChunks: 1}
}
func (l *manyAdmitsLayer) Cut(ctx context.Context) (storage.ChunkCutResult, error) {
	l.inCut.Store(1)
	defer l.inCut.Store(0)
	for range 1000 {
		if err := captureGuard(ctx); err != nil {
			l.done <- err
			return storage.ChunkCutResult{}, err
		}
	}
	l.done <- nil
	return storage.ChunkCutResult{}, nil
}

// The guard reads the counters once: every later admission of the kicked
// attempt runs under the same capture hold, where no other cut counts.
func TestDirtyStartKickGuardReadsCountersOnce(t *testing.T) {
	p := &DurableProvider{cfg: ProviderConfig{ChunkMaintenanceInterval: time.Hour}}
	layer := &manyAdmitsLayer{done: make(chan error, 1)}
	var k kickedFirstCut
	k.start(p, context.Background(), "v1", layer, func() bool { return true }, &maintenanceStart{attempts: cutAttempts(layer.Stats()), deadline: time.Now().Add(time.Hour)})
	if k.done == nil {
		t.Fatal("the kick started no cut attempt")
	}
	t.Cleanup(k.join)
	select {
	case <-k.done:
	case <-time.After(startKickBound):
		t.Fatal("the kicked attempt did not return")
	}
	if err := <-layer.done; err != nil {
		t.Fatalf("kicked attempt refused: %v", err)
	}
	if n := layer.reads.Load(); n != 1 {
		t.Errorf("Stats read %d times over 1000 admissions; want the guard to read once", n)
	}
}
