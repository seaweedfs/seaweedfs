// Package waits holds the bounded waits of seaweed-block's tests. Every wait
// ends at a deadline no later than the test's own, names what it waited
// for, and orders steps by events rather than by time. Only test code
// imports it (internal/testutil/waitcheck enforces that, and flags raw
// sleeps and port-zero addresses in test code).
package waits

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// grace is kept between a wait's deadline and the test binary's, so a
// timed-out wait reports what it waited for before the binary is killed.
const grace = 2 * time.Second

// MaxAbsent is the longest window Absent holds. A longer negative wait is
// AbsentLong, whose calls the allowlist records so they stay visible.
const MaxAbsent = time.Second

// Deadline returns a context that ends at the earlier of budget from now
// and the test's own deadline less a grace.
func Deadline(t testing.TB, parent context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	t.Helper()
	d := time.Now().Add(budget)
	if dt, ok := testDeadline(t); ok && dt.Add(-grace).Before(d) {
		d = dt.Add(-grace)
	}
	return context.WithDeadline(parent, d)
}

// testDeadline is the -timeout deadline of the running test binary, when
// t is a *testing.T (a benchmark or a fake has none).
func testDeadline(t testing.TB) (time.Time, bool) {
	if d, ok := t.(interface{ Deadline() (time.Time, bool) }); ok {
		return d.Deadline()
	}
	return time.Time{}, false
}

// Poll runs probe until it reports true or ctx ends, waiting interval
// between runs. A probe error is retried; on timeout the error names what
// and carries the last probe error. No probe starts once ctx has ended,
// and a probe that returns after it ended does not count, whatever it
// reports. The probe must honour its context.
func Poll(ctx context.Context, what string, interval time.Duration, probe func(context.Context) (bool, error)) error {
	var last error
	timeout := func() error {
		if last != nil {
			return fmt.Errorf("waits: %s: %w (last probe error: %v)", what, context.Cause(ctx), last)
		}
		return fmt.Errorf("waits: %s: %w", what, context.Cause(ctx))
	}
	for {
		if ctx.Err() != nil {
			return timeout()
		}
		ok, err := probe(ctx)
		if ctx.Err() != nil {
			return timeout()
		}
		if err == nil && ok {
			return nil
		}
		if err != nil {
			last = err
		}
		t := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			t.Stop()
			return timeout()
		case <-t.C:
		}
	}
}

// ErrClosed reports a channel closed before it delivered a value.
var ErrClosed = errors.New("channel closed")

// Recv receives one value from ch, or fails when ctx ends first or ch is
// closed. A value already sent is received even if ctx has ended.
func Recv[T any](ctx context.Context, what string, ch <-chan T) (T, error) {
	var zero T
	got := func(v T, ok bool) (T, error) {
		if !ok {
			return zero, fmt.Errorf("waits: %s: %w", what, ErrClosed)
		}
		return v, nil
	}
	select {
	case v, ok := <-ch:
		return got(v, ok)
	default:
	}
	select {
	case v, ok := <-ch:
		return got(v, ok)
	case <-ctx.Done():
		return zero, fmt.Errorf("waits: %s: %w", what, context.Cause(ctx))
	}
}

// Closed waits for done to be closed (or to deliver), or fails when ctx
// ends first. A done already closed succeeds even if ctx has ended.
func Closed(ctx context.Context, what string, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	default:
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waits: %s: %w", what, context.Cause(ctx))
	}
}

// Event is a one-shot signal that keeps the time of its first Mark: a later
// Mark changes nothing, so a repeated hook cannot overwrite the moment a
// test compares. The zero value is ready to use.
type Event struct {
	init sync.Once
	once sync.Once
	ch   chan struct{}
	at   atomic.Int64
}

func (e *Event) c() chan struct{} {
	e.init.Do(func() { e.ch = make(chan struct{}) })
	return e.ch
}

// Mark signals the event; only the first call counts.
func (e *Event) Mark() {
	e.once.Do(func() {
		e.at.Store(time.Now().UnixNano())
		close(e.c())
	})
}

// Done is closed once the event is marked.
func (e *Event) Done() <-chan struct{} { return e.c() }

// At is the time of the first Mark, or the zero time before it.
func (e *Event) At() time.Time {
	if n := e.at.Load(); n != 0 {
		return time.Unix(0, n)
	}
	return time.Time{}
}

// Wait waits for the event, or fails when ctx ends first.
func (e *Event) Wait(ctx context.Context, what string) error {
	return Closed(ctx, what, e.c())
}

// Gate holds a hook at a named point until the test releases it: the hook
// calls Arrive, the test waits for Arrived, then calls Release. Every
// Arrive after Release passes straight through. Use NewGate: its hold
// also ends when the test body ends, before any cleanup runs, so a
// cleanup that joins the held worker settles whatever order the cleanups
// were registered in.
type Gate struct {
	arrived Event
	release Event
	end     <-chan struct{} // closed when the test body ends; nil for a zero Gate
}

// NewGate returns a gate whose hold ends at Release or when t's body
// ends, whichever comes first.
func NewGate(t testing.TB) *Gate {
	g := &Gate{end: t.Context().Done()}
	t.Cleanup(g.Release)
	return g
}

// Arrive marks the arrival and blocks until the gate is released or the
// test body ends.
func (g *Gate) Arrive() {
	g.arrived.Mark()
	select {
	case <-g.release.Done():
	case <-g.end:
	}
}

// Arrived waits for the first Arrive, or fails when ctx ends first.
func (g *Gate) Arrived(ctx context.Context, what string) error {
	return g.arrived.Wait(ctx, what)
}

// Release lets every held and later Arrive through.
func (g *Gate) Release() { g.release.Mark() }

// absentInterval is how often Absent checks its probe.
const absentInterval = 5 * time.Millisecond

// Absent checks that probe stays false for the whole window (at most
// MaxAbsent), failing at the first true. A negative check needs an
// interval; this one is named and bounded. ctx ending before the window
// does, including while a probe runs, is a failure: the window was not
// held. The probe must be quick and must not block: it reads state, it
// does not wait for it.
func Absent(ctx context.Context, what string, window time.Duration, probe func() bool) error {
	if window > MaxAbsent {
		return fmt.Errorf("waits: %s: window %v exceeds %v; use AbsentLong with a reason", what, window, MaxAbsent)
	}
	return absent(ctx, what, window, probe)
}

// AbsentLong is Absent for a window over MaxAbsent. The reason says why
// the window must be that long; the allowlist records every call.
func AbsentLong(ctx context.Context, what string, window time.Duration, reason string, probe func() bool) error {
	if reason == "" {
		return fmt.Errorf("waits: %s: AbsentLong needs a reason", what)
	}
	return absent(ctx, what, window, probe)
}

func absent(ctx context.Context, what string, window time.Duration, probe func() bool) error {
	start := time.Now()
	end := start.Add(window)
	for {
		if ctx.Err() != nil {
			return fmt.Errorf("waits: %s: window %v not held: %w", what, window, context.Cause(ctx))
		}
		happened := probe()
		if ctx.Err() != nil {
			return fmt.Errorf("waits: %s: window %v not held: %w", what, window, context.Cause(ctx))
		}
		if happened {
			return fmt.Errorf("waits: %s happened %v into a %v window", what, time.Since(start).Round(time.Millisecond), window)
		}
		left := time.Until(end)
		if left <= 0 {
			return nil
		}
		t := time.NewTimer(min(left, absentInterval))
		select {
		case <-ctx.Done():
			t.Stop()
			return fmt.Errorf("waits: %s: window %v not held: %w", what, window, context.Cause(ctx))
		case <-t.C:
		}
	}
}

// Fixture owns the teardown of a test's workers. Teardown registered with
// Cleanup runs at the end of the test, last registered first, only if
// every Join succeeded: a worker that did not finish may still use what
// the teardown would remove.
type Fixture struct {
	t       testing.TB
	mu      sync.Mutex
	cleanup []func()
	stuck   atomic.Bool
}

// NewFixture returns a fixture whose teardown runs when t ends.
func NewFixture(t testing.TB) *Fixture {
	f := &Fixture{t: t}
	t.Cleanup(f.teardown)
	return f
}

// Cleanup registers teardown.
func (f *Fixture) Cleanup(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cleanup = append(f.cleanup, fn)
}

// Join waits for done. When ctx ends first the test fails, naming what,
// and the fixture is stuck: its teardown is skipped.
func (f *Fixture) Join(ctx context.Context, what string, done <-chan struct{}) bool {
	f.t.Helper()
	if err := Closed(ctx, what, done); err != nil {
		f.stuck.Store(true)
		f.t.Errorf("%v: the worker is still running; teardown is skipped", err)
		return false
	}
	return true
}

// Stuck reports whether a Join failed.
func (f *Fixture) Stuck() bool { return f.stuck.Load() }

func (f *Fixture) teardown() {
	if f.stuck.Load() {
		f.t.Logf("waits: teardown skipped: a worker did not finish")
		return
	}
	f.mu.Lock()
	fns := f.cleanup
	f.cleanup = nil
	f.mu.Unlock()
	// Deferred, so a callback that ends the goroutine (t.Fatal) still lets
	// the older ones run; defers run last registered first.
	for _, fn := range fns {
		defer fn()
	}
}

// Listen returns a listener on a free loopback port, closed when t ends.
// Hand the listener itself to an in-process server: closing it to reuse
// its port lets another process take the port first. A child process
// gets its address from the weedtest port claim instead.
func Listen(t testing.TB) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("waits: listen: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}
