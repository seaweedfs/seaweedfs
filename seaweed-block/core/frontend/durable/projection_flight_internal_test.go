package durable

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
)

// countingView's projection blocks while its gate is closed, counts its
// reads (each answer's Epoch is that read's number), the reads in progress
// and the most ever in progress at once, and observes the fence at its start.
type countingView struct {
	mu      sync.Mutex
	gate    chan struct{}
	reads   atomic.Uint64
	active  atomic.Int64
	most    atomic.Int64
	entered chan struct{}
	fenced  atomic.Bool
}

func newCountingView() *countingView {
	g := make(chan struct{})
	close(g)
	return &countingView{gate: g, entered: make(chan struct{}, 256)}
}

func (v *countingView) hold() {
	v.mu.Lock()
	v.gate = make(chan struct{})
	v.mu.Unlock()
}

func (v *countingView) release() {
	v.mu.Lock()
	select {
	case <-v.gate:
	default:
		close(v.gate)
	}
	v.mu.Unlock()
}

func (v *countingView) Projection() frontend.Projection {
	healthy := !v.fenced.Load() // a read observes the state at its start
	n := v.reads.Add(1)
	a := v.active.Add(1)
	for {
		m := v.most.Load()
		if a <= m || v.most.CompareAndSwap(m, a) {
			break
		}
	}
	select {
	case v.entered <- struct{}{}:
	default:
	}
	v.mu.Lock()
	g := v.gate
	v.mu.Unlock()
	<-g
	v.active.Add(-1)
	return frontend.Projection{Epoch: n, Healthy: healthy}
}

// waitEvent is one caller starting to wait on a read.
type waitEvent struct{ seq, arrived uint64 }

type admission struct {
	p   frontend.Projection
	err error
}

// flightRun is a provider over a view with the wait hook installed (every
// caller that starts waiting on a read is reported on waits) and the
// admissions it started. Its one cleanup, in order: cancel every admission,
// release the view, join every admission's caller, join the provider's
// reader, then restore the hook; a join that outlives its bound fail-stops
// the bounded child, so no worker reaches later cleanup or later tests.
type flightRun struct {
	t       *testing.T
	p       *DurableProvider
	waits   chan waitEvent
	release func()
	mu      sync.Mutex
	cancels []context.CancelFunc
	fins    []chan struct{}
}

func flight(t *testing.T, view frontend.ProjectionView, release func()) *flightRun {
	t.Helper()
	f := &flightRun{t: t, p: &DurableProvider{view: view}, waits: make(chan waitEvent, 256), release: release}
	old := testProjectionWait
	testProjectionWait = func(r *projectionRead, arrived uint64) { f.waits <- waitEvent{r.seq, arrived} }
	t.Cleanup(func() {
		f.mu.Lock()
		cancels, fins := f.cancels, f.fins
		f.mu.Unlock()
		for _, c := range cancels {
			c()
		}
		f.release()
		for i, fin := range fins {
			select {
			case <-fin:
			case <-time.After(5 * time.Second):
				failStop(t, "admission %d survived its cancellation and the release", i)
			}
		}
		t.Log("cleanup: callers joined")
		if !f.p.joinProjectionReader(5 * time.Second) {
			failStop(t, "the projection reader survived the release")
		}
		t.Log("cleanup: reader joined")
		testProjectionWait = old
		t.Log("cleanup: hook restored")
	})
	return f
}

// admit starts an admission under its own cancellable context; its result
// arrives on the returned channel, and the run's cleanup cancels and joins it.
func (f *flightRun) admit() (chan admission, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan admission, 1)
	fin := make(chan struct{})
	f.mu.Lock()
	f.cancels = append(f.cancels, cancel)
	f.fins = append(f.fins, fin)
	f.mu.Unlock()
	go func() {
		defer close(fin)
		pr, err := f.p.projectionWithin(ctx)
		out <- admission{pr, err}
	}()
	return out, cancel
}

// joinAdmission waits for an admission's result at most 3 s, then fails.
func joinAdmission(t *testing.T, ch chan admission, what string) admission {
	t.Helper()
	select {
	case a := <-ch:
		return a
	case <-time.After(3 * time.Second):
		t.Fatalf("%s: no result within 3 s", what)
		return admission{}
	}
}

// nextWait waits for the next caller to start waiting, at most 3 s.
func nextWait(t *testing.T, waits chan waitEvent, what string) waitEvent {
	t.Helper()
	select {
	case w := <-waits:
		return w
	case <-time.After(3 * time.Second):
		t.Fatalf("%s never started waiting on a read", what)
		return waitEvent{}
	}
}

// heldFlight is a flight over a counting view whose projection is held.
func heldFlight(t *testing.T) (*countingView, *flightRun) {
	t.Helper()
	v := newCountingView()
	v.hold()
	return v, flight(t, v, v.release)
}

// With the projection held, 20 admissions each confirmed waiting and then
// cancelled leave at most one projection read in progress, never one per
// admission; after the release that one read ends.
func TestCancelledAdmissionsLeaveAtMostOneProjectionRead(t *testing.T) {
	if !inChild(t) {
		return
	}
	v, f := heldFlight(t)
	for i := 0; i < 20; i++ {
		done, cancel := f.admit()
		if w := nextWait(t, f.waits, "admission"); w.seq != 1 {
			t.Fatalf("admission %d waits on read %d; want the one read, 1", i, w.seq)
		}
		cancel()
		if a := joinAdmission(t, done, "cancelled admission"); !errors.Is(a.err, context.Canceled) {
			t.Fatalf("admission %d: %v; want context.Canceled", i, a.err)
		}
	}
	select { // the read's goroutine may enter the view after every admission ended
	case <-v.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("read 1 never started")
	}
	if got := v.most.Load(); got != 1 {
		t.Fatalf("%d projection reads in progress at once; want 1", got)
	}
	v.release()
	if !f.p.joinProjectionReader(3 * time.Second) {
		t.Fatal("the read did not end after the release")
	}
	if got := v.reads.Load(); got != 1 {
		t.Fatalf("%d projection reads for 20 cancelled admissions; want 1", got)
	}
}

// An admission uses only a projection read that began after it: two
// admissions confirmed waiting on an older read (read 1) take a later one;
// one read at a time throughout.
func TestAnAdmissionUsesOnlyAReadThatBeganAfterIt(t *testing.T) {
	if !inChild(t) {
		return
	}
	v, f := heldFlight(t)
	first, _ := f.admit()
	if w := nextWait(t, f.waits, "first admission"); w.seq != 1 || w.arrived != 0 {
		t.Fatalf("first admission waits %+v; want read 1, arrived after 0", w)
	}
	var late []chan admission
	for i := 0; i < 2; i++ {
		ch, _ := f.admit()
		late = append(late, ch)
		if w := nextWait(t, f.waits, "late admission"); w.seq != 1 || w.arrived != 1 {
			t.Fatalf("late admission waits %+v; want the older read 1, arrived after 1", w)
		}
	}
	v.release()
	if a := joinAdmission(t, first, "first admission"); a.err != nil || a.p.Epoch != 1 {
		t.Fatalf("first admission: %+v; want read 1", a)
	}
	for _, ch := range late {
		if a := joinAdmission(t, ch, "late admission"); a.err != nil || a.p.Epoch < 2 {
			t.Fatalf("a late admission got %+v; want a read that began after it (2 or later)", a)
		}
	}
	if !f.p.joinProjectionReader(3 * time.Second) {
		t.Fatal("a read did not end")
	}
	if got := v.most.Load(); got != 1 {
		t.Fatalf("%d projection reads in progress at once; want 1", got)
	}
}

// An admission confirmed waiting on an older read, with a fence landing
// after that read started and before it returns, gets a later read and sees
// the fence.
func TestAnAdmissionDuringAnOlderReadSeesALaterFence(t *testing.T) {
	if !inChild(t) {
		return
	}
	v, f := heldFlight(t)
	first, _ := f.admit()
	nextWait(t, f.waits, "first admission")
	select { // read 1 has started and observed the primary before the fence
	case <-v.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("read 1 never started")
	}
	v.fenced.Store(true)
	second, _ := f.admit()
	if w := nextWait(t, f.waits, "second admission"); w.seq != 1 || w.arrived != 1 {
		t.Fatalf("second admission waits %+v; want the older read 1", w)
	}
	v.release()
	if a := joinAdmission(t, first, "first admission"); a.err != nil || !a.p.Healthy || a.p.Epoch != 1 {
		t.Fatalf("first admission: %+v; want read 1, healthy", a)
	}
	if a := joinAdmission(t, second, "second admission"); a.err != nil || a.p.Healthy || a.p.Epoch < 2 {
		t.Fatalf("an admission during read 1 got %+v; want a later read, fenced", a)
	}
}

// A read that completes while the admission's context ends is refused: the
// cut's end wins. The hook releases the read, confirms it completed, then
// cancels, so both are ready when the admission decides (50 runs); a read
// that did not complete fails the control instead of passing it.
func TestAnAdmissionWhoseContextEndedAsItsReadCompletedIsRefused(t *testing.T) {
	if !inChild(t) {
		return
	}
	for i := 0; i < 50; i++ {
		v := newCountingView()
		v.hold()
		f := flight(t, v, v.release)
		ctx, cancel := context.WithCancel(context.Background())
		completed := true
		testProjectionWait = func(r *projectionRead, _ uint64) {
			v.release()
			select {
			case <-r.done:
			case <-time.After(3 * time.Second):
				completed = false
			}
			cancel()
		}
		_, err := f.p.projectionWithin(ctx)
		cancel()
		if !completed {
			t.Fatalf("run %d: the read did not complete, so the control did not make both ready", i)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("run %d: %v; want context.Canceled (the cut ended as its read completed)", i, err)
		}
		if !f.p.joinProjectionReader(3 * time.Second) {
			t.Fatalf("run %d: the read did not end", i)
		}
	}
}

// Close's join of a projection read blocked on the adapter's lock returns
// within its bound and reports the read still blocked; once the read
// returns, the join reports it joined. The test's own watchdog bounds both.
func TestCloseJoinsABlockedProjectionReadWithinItsBound(t *testing.T) {
	if !inChild(t) {
		return
	}
	v, f := heldFlight(t)
	done, cancel := f.admit()
	nextWait(t, f.waits, "admission")
	cancel()
	joinAdmission(t, done, "cancelled admission")
	joined := make(chan bool, 1)
	start := time.Now()
	go func() { joined <- f.p.joinProjectionReader(100 * time.Millisecond) }()
	select {
	case ok := <-joined:
		if ok {
			t.Fatal("the join reported a blocked read as returned")
		}
		if d := time.Since(start); d > time.Second {
			t.Fatalf("the join took %v; want about its 100 ms bound", d)
		}
	case <-time.After(3 * time.Second):
		failStop(t, "the join outlived its bound")
	}
	v.release()
	go func() { joined <- f.p.joinProjectionReader(2 * time.Second) }()
	select {
	case ok := <-joined:
		if !ok {
			t.Fatal("the join never saw the released read return")
		}
	case <-time.After(5 * time.Second):
		failStop(t, "the join outlived its bound")
	}
}

// After Close no projection read starts.
func TestNoProjectionReadStartsAfterClose(t *testing.T) {
	v := newCountingView()
	p := &DurableProvider{view: v}
	p.closed = true
	if _, err := p.projectionWithin(context.Background()); !errors.Is(err, errProjectionProviderClosed) {
		t.Fatalf("after close: %v; want errProjectionProviderClosed", err)
	}
	if v.reads.Load() != 0 {
		t.Fatal("a projection read started after close")
	}
}

// stuckView's projection never returns: a reader that survives its
// release (an injected regression).
type stuckView struct{ entered chan struct{} }

func (v stuckView) Projection() frontend.Projection {
	v.entered <- struct{}{}
	select {}
}

// The failure paths' control. An injected early assertion (the test fails
// right after starting an admission) still runs the cleanup in order:
// callers joined, reader joined, hook restored. A reader that survives the
// release (injected) fail-stops the child promptly, after the callers were
// joined and before the hook is restored, so no worker reaches later tests.
func TestProjectionFlightCleanupOnAnEarlyFailure(t *testing.T) {
	switch os.Getenv("FLIGHT_INJECT") {
	case "early":
		if inBoundedChild(t) {
			_, f := heldFlight(t)
			f.admit()
			nextWait(t, f.waits, "admission")
			t.Fatal("injected early failure")
		}
		return
	case "stuck":
		if inBoundedChild(t) {
			v := stuckView{entered: make(chan struct{}, 1)}
			f := flight(t, v, func() {})
			f.admit()
			nextWait(t, f.waits, "admission")
			<-v.entered
			t.Fatal("injected early failure over a stuck reader")
		}
		return
	}
	out, err := runBoundedChild(t.Name(), boundedChildBound, "FLIGHT_INJECT=early")
	if err == nil || !strings.Contains(out, "injected early failure") {
		t.Fatalf("early failure: %v\n%s", err, out)
	}
	order := []string{"cleanup: callers joined", "cleanup: reader joined", "cleanup: hook restored"}
	at := 0
	for _, step := range order {
		i := strings.Index(out[at:], step)
		if i < 0 {
			t.Fatalf("early failure: cleanup step %q missing or out of order:\n%s", step, out)
		}
		at += i + len(step)
	}
	if strings.Contains(out, "FAIL-STOP") {
		t.Fatalf("early failure: a join failed:\n%s", out)
	}
	start := time.Now()
	out, err = runBoundedChild(t.Name(), boundedChildBound, "FLIGHT_INJECT=stuck")
	if err == nil || errors.Is(err, context.DeadlineExceeded) || !strings.Contains(out, "FAIL-STOP") || !strings.Contains(out, "the projection reader survived the release") {
		t.Fatalf("stuck reader: %v; want a prompt fail-stop naming the reader\n%s", err, out)
	}
	if !strings.Contains(out, "cleanup: callers joined") || strings.Contains(out, "cleanup: hook restored") {
		t.Fatalf("stuck reader: want the callers joined and the hook never restored past the stuck reader:\n%s", out)
	}
	if d := time.Since(start); d > 30*time.Second {
		t.Fatalf("stuck reader: fail-stop after %v; want about the 5 s join bound", d)
	}
}
