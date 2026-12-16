package waits

import (
	"context"
	"errors"
	"fmt"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"
)

// fakeTB records what a helper reports and runs its cleanups on demand.
type fakeTB struct {
	testing.TB
	deadline time.Time
	errs     []string
	logs     []string
	cleanups []func()
}

func (f *fakeTB) Helper() {}
func (f *fakeTB) Errorf(format string, args ...any) {
	f.errs = append(f.errs, fmt.Sprintf(format, args...))
}
func (f *fakeTB) Logf(format string, args ...any) {
	f.logs = append(f.logs, fmt.Sprintf(format, args...))
}
func (f *fakeTB) Cleanup(fn func())           { f.cleanups = append(f.cleanups, fn) }
func (f *fakeTB) Deadline() (time.Time, bool) { return f.deadline, !f.deadline.IsZero() }
func (f *fakeTB) end() {
	for i := len(f.cleanups) - 1; i >= 0; i-- {
		f.cleanups[i]()
	}
}

func TestDeadlineEndsBeforeTheTestDeadline(t *testing.T) {
	ft := &fakeTB{deadline: time.Now().Add(3 * time.Second)}
	ctx, cancel := Deadline(ft, context.Background(), time.Hour)
	defer cancel()
	d, ok := ctx.Deadline()
	if !ok || d.After(ft.deadline.Add(-grace)) {
		t.Fatalf("deadline %v, want at most the test deadline less %v (%v)", d, grace, ft.deadline.Add(-grace))
	}
	ctx2, cancel2 := Deadline(&fakeTB{}, context.Background(), time.Minute)
	defer cancel2()
	if d2, _ := ctx2.Deadline(); time.Until(d2) > time.Minute {
		t.Fatalf("deadline %v is past the budget", d2)
	}
}

func TestPollNamesWhatAndTheLastProbeError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := Poll(ctx, "replica caught up", time.Millisecond, func(context.Context) (bool, error) {
		return false, errors.New("lsn 4 < 9")
	})
	if err == nil || !strings.Contains(err.Error(), "replica caught up") || !strings.Contains(err.Error(), "lsn 4 < 9") {
		t.Fatalf("err = %v", err)
	}
	n := 0
	if err := Poll(context.Background(), "third probe", time.Millisecond, func(context.Context) (bool, error) {
		n++
		return n == 3, nil
	}); err != nil || n != 3 {
		t.Fatalf("err = %v after %d probes", err, n)
	}
}

func TestRecvReportsAClosedChannelAndTheDeadline(t *testing.T) {
	ch := make(chan int, 1)
	ch <- 7
	if v, err := Recv(context.Background(), "value", ch); err != nil || v != 7 {
		t.Fatalf("got %d, %v", v, err)
	}
	close(ch)
	if _, err := Recv(context.Background(), "value", ch); !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Closed(ctx, "never closed", make(chan struct{})); !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "never closed") {
		t.Fatalf("err = %v", err)
	}
}

func TestEventKeepsItsFirstMark(t *testing.T) {
	var e Event
	if !e.At().IsZero() {
		t.Fatal("unmarked event has a time")
	}
	e.Mark()
	first := e.At()
	for !time.Now().After(first) { // the clock moves on before the second Mark
	}
	e.Mark()
	if !e.At().Equal(first) {
		t.Fatalf("second Mark moved the time: %v -> %v", first, e.At())
	}
	ctx, cancel := Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	if err := e.Wait(ctx, "marked"); err != nil {
		t.Fatal(err)
	}
}

func TestGateHoldsTheHookUntilReleased(t *testing.T) {
	g := NewGate(t)
	passed := make(chan struct{})
	go func() { g.Arrive(); close(passed) }()
	ctx, cancel := Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	if err := g.Arrived(ctx, "hook"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-passed:
		t.Fatal("the hook passed before Release")
	default:
	}
	g.Release()
	if err := Closed(ctx, "hook passes", passed); err != nil {
		t.Fatal(err)
	}
	g.Arrive() // after Release: passes straight through
}

func TestAbsentFailsAtTheFirstTrueAndBoundsItsWindow(t *testing.T) {
	ctx := context.Background()
	if err := Absent(ctx, "a stray write", 20*time.Millisecond, func() bool { return false }); err != nil {
		t.Fatal(err)
	}
	n := 0
	err := Absent(ctx, "a stray write", MaxAbsent, func() bool { n++; return n == 3 })
	if err == nil || !strings.Contains(err.Error(), "a stray write happened") || n != 3 {
		t.Fatalf("err = %v after %d probes", err, n)
	}
	if err := Absent(ctx, "x", MaxAbsent+time.Millisecond, func() bool { return false }); err == nil || !strings.Contains(err.Error(), "AbsentLong") {
		t.Fatalf("err = %v", err)
	}
	if err := AbsentLong(ctx, "x", 2*time.Millisecond, "", func() bool { return false }); err == nil {
		t.Fatal("AbsentLong took no reason")
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := Absent(cctx, "x", MaxAbsent, func() bool { return false }); !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled window passed: %v", err)
	}
}

func TestAFailedJoinFailsTheTestAndSkipsTeardown(t *testing.T) {
	ft := &fakeTB{}
	f := NewFixture(ft)
	tornDown := false
	f.Cleanup(func() { tornDown = true })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if f.Join(ctx, "the shipper", make(chan struct{})) || !f.Stuck() {
		t.Fatal("a join that timed out succeeded")
	}
	if len(ft.errs) != 1 || !strings.Contains(ft.errs[0], "the shipper") {
		t.Fatalf("errors = %q, want one naming the worker", ft.errs)
	}
	ft.end()
	if tornDown {
		t.Fatal("teardown ran after a failed join")
	}

	ok := &fakeTB{}
	f = NewFixture(ok)
	var order []int
	f.Cleanup(func() { order = append(order, 1) })
	f.Cleanup(func() { order = append(order, 2) })
	done := make(chan struct{})
	close(done)
	if !f.Join(context.Background(), "w", done) {
		t.Fatal("join failed")
	}
	ok.end()
	if len(ok.errs) != 0 || fmt.Sprint(order) != "[2 1]" {
		t.Fatalf("errors %q, teardown order %v", ok.errs, order)
	}
}

func TestListenKeepsItsListenerOpen(t *testing.T) {
	l := Listen(t)
	c, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
}

// A context already ended runs no probe, and a probe that returns after
// the context ended does not count as success.
func TestPollDispatchesNothingAfterTheDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	if err := Poll(ctx, "expired", time.Millisecond, func(context.Context) (bool, error) { calls++; return true, nil }); err == nil || calls != 0 {
		t.Fatalf("err = %v after %d probes; want a timeout and no probe", err, calls)
	}
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	err := Poll(ctx, "late success", time.Millisecond, func(context.Context) (bool, error) {
		cancel() // the deadline passes while the probe runs
		return true, nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v; a success after the deadline must not count", err)
	}
}

// A gate held by a worker lets go when the test body ends, before any
// cleanup runs, so a cleanup that joins the worker (registered after the
// gate, so run before its release) settles.
func TestAHeldGateLetsGoBeforeCleanupJoins(t *testing.T) {
	joined := false
	t.Run("body", func(st *testing.T) {
		g := NewGate(st)
		done := make(chan struct{})
		go func() { g.Arrive(); close(done) }()
		f := &Fixture{t: st}
		st.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			joined = f.Join(ctx, "the held worker", done)
		})
		ctx, cancel := Deadline(st, context.Background(), 10*time.Second)
		defer cancel()
		if err := g.Arrived(ctx, "hook"); err != nil {
			st.Fatal(err)
		}
	})
	if !joined {
		t.Fatal("the cleanup join did not settle while the gate held the worker")
	}
}

// A context that ends during the last probe of the window fails the
// window, even when that probe reports false after the window's end.
func TestAbsentFailsWhenTheContextEndsDuringTheLastProbe(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const window = 2 * time.Millisecond
	// The first probe ends the context, then returns a full window after its
	// own start, so after the window's end whatever the scheduling: the
	// window began before the probe did.
	err := Absent(ctx, "a stray write", window, func() bool {
		cancel()
		held := time.NewTimer(window)
		<-held.C
		return false
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v; a window whose context ended was reported held", err)
	}
}

// A worker that finished before the join's context ended is joined, and a
// value already sent is received, every time: a cleanup's context (one
// derived from t.Context) has ended before the cleanup runs.
func TestAWaitAlreadyOverWhenItsContextEndedSucceeds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan struct{})
	close(done)
	ft := &fakeTB{}
	f := NewFixture(ft)
	tornDown := false
	f.Cleanup(func() { tornDown = true })
	ch := make(chan int, 1)
	for i := 0; i < 100; i++ {
		if !f.Join(ctx, "the finished worker", done) {
			t.Fatalf("join %d: %q", i, ft.errs)
		}
		ch <- i
		if v, err := Recv(ctx, "the sent value", ch); err != nil || v != i {
			t.Fatalf("recv %d: got %d, %v", i, v, err)
		}
	}
	ft.end()
	if !tornDown {
		t.Fatal("teardown did not run after every join succeeded")
	}
}

// A teardown callback that ends its goroutine (t.Fatal does, through
// runtime.Goexit) does not stop the older callbacks.
func TestTeardownRunsOlderCallbacksAfterOneExits(t *testing.T) {
	ft := &fakeTB{}
	f := NewFixture(ft)
	older := false
	f.Cleanup(func() { older = true })
	f.Cleanup(func() { runtime.Goexit() })
	done := make(chan struct{})
	go func() { defer close(done); ft.end() }()
	ctx, cancel := Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	if err := Closed(ctx, "teardown", done); err != nil {
		t.Fatal(err)
	}
	if !older {
		t.Fatal("an older teardown callback did not run after a newer one exited")
	}
}
