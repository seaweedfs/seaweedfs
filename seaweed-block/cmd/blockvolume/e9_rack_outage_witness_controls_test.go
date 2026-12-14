package main_test

// Negative controls of the E9 rack outage test's helpers
// (e9_rack_outage_witness_test.go). No process is started.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
)

// e9FakeClock is a clock a test advances by hand; sleep advances it.
type e9FakeClock struct {
	t      time.Time
	sleeps []time.Duration
}

func (c *e9FakeClock) now() time.Time { return c.t }
func (c *e9FakeClock) sleep(d time.Duration) {
	c.sleeps = append(c.sleeps, d)
	c.t = c.t.Add(d)
}

// e9Script is a probe answering a fixed sequence, each probe taking cost
// on the clock; past the end it answers a deadline.
func e9Script(clk *e9FakeClock, cost time.Duration, seq ...e9AssignResult) (func(time.Time) (e9AssignResult, string), *int) {
	n := 0
	return func(time.Time) (e9AssignResult, string) {
		clk.t = clk.t.Add(cost)
		r := e9AssignDeadline
		if n < len(seq) {
			r = seq[n]
		}
		n++
		return r, fmt.Sprintf("probe %d", n)
	}, &n
}

const (
	rR = e9AssignRefused
	rD = e9AssignDeadline
	rU = e9AssignUnanswered
	rG = e9AssignGranted
)

func TestE9AssignWitness(t *testing.T) {
	cases := []struct {
		name   string
		seq    []e9AssignResult
		want   e9AssignVerdict
		probes int
	}{
		{"three refusals in a row pass", []e9AssignResult{rR, rR, rR}, e9AssignPass, 3},
		{"deadlines only are unknown", []e9AssignResult{rD, rD, rD}, e9AssignUnknown, 3},
		{"a deadline between refusals resets the run", []e9AssignResult{rR, rR, rD, rR, rR, rR}, e9AssignPass, 6},
		{"a granted assign resets the run", []e9AssignResult{rR, rR, rG, rR, rR, rR}, e9AssignPass, 6},
		{"an unanswered call resets the run", []e9AssignResult{rR, rR, rU, rR, rR, rR}, e9AssignPass, 6},
		{"a hang after answers is unknown", []e9AssignResult{rR, rG, rR, rD, rD, rD}, e9AssignUnknown, 6},
		{"a refusal between deadlines resets the deadline run", []e9AssignResult{rD, rD, rR, rD, rD, rD}, e9AssignUnknown, 6},
		{"granted assigns until the bound fail", []e9AssignResult{rG, rG, rG, rG, rG, rG, rG, rG, rG, rG, rG, rG, rG, rG, rG, rG, rG, rG, rG, rG, rG, rG}, e9AssignFail, -1},
		{"two refusals then grants until the bound fail", []e9AssignResult{rR, rR, rG, rR, rR, rG, rR, rR, rG, rR, rR, rG, rR, rR, rG, rR, rR, rG, rR, rR, rG, rR, rR, rG}, e9AssignFail, -1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			clk := &e9FakeClock{t: time.Unix(1000, 0)}
			probe, n := e9Script(clk, time.Second, c.seq...)
			got, w := e9AwaitAssignRefusal(10*time.Second, clk.now, clk.sleep, probe)
			if got != c.want {
				t.Fatalf("verdict %v after %d probes (%+v), want %v", got, *n, w, c.want)
			}
			if c.probes >= 0 && *n != c.probes {
				t.Fatalf("verdict after %d probes, want %d", *n, c.probes)
			}
			if w.probes != *n {
				t.Fatalf("witness counted %d probes, %d were made", w.probes, *n)
			}
		})
	}
}

// e9TimedProbe is one scripted probe: its answer and how long it takes.
type e9TimedProbe struct {
	r    e9AssignResult
	cost time.Duration
}

// e9TimedScript answers seq in order, each probe taking its own cost on
// the clock, and records the deadline each probe was handed and the
// budget it had left (deadline minus the clock at dispatch).
func e9TimedScript(clk *e9FakeClock, seq ...e9TimedProbe) (func(time.Time) (e9AssignResult, string), *[]time.Duration) {
	var budgets []time.Duration
	n := 0
	return func(deadline time.Time) (e9AssignResult, string) {
		budgets = append(budgets, deadline.Sub(clk.t))
		p := e9TimedProbe{e9AssignDeadline, time.Second}
		if n < len(seq) {
			p = seq[n]
		}
		n++
		clk.t = clk.t.Add(p.cost)
		return p.r, fmt.Sprintf("probe %d", n)
	}, &budgets
}

// The witness's bound is absolute: no probe is dispatched at or after it,
// each probe is handed it to bound its own call, a refusal answered after
// it is late and does not count, and a deadline answered a hair after it
// (the probe's own clamped timeout) still counts, so three deadlines stay
// UNKNOWN.
func TestE9AssignWitnessBoundIsAbsolute(t *testing.T) {
	const bound = 10 * time.Second
	t.Run("no dispatch at the deadline", func(t *testing.T) {
		clk := &e9FakeClock{t: time.Unix(1000, 0)}
		probe, budgets := e9TimedScript(clk, e9TimedProbe{rD, 5 * time.Second}, e9TimedProbe{rD, 5 * time.Second}, e9TimedProbe{rR, time.Second})
		got, w := e9AwaitAssignRefusal(bound, clk.now, clk.sleep, probe)
		if got != e9AssignFail || len(*budgets) != 2 {
			t.Fatalf("verdict %v after %d probes (%v), want fail after 2: a probe dispatched at the deadline", got, len(*budgets), w)
		}
	})
	t.Run("each probe is handed the time left", func(t *testing.T) {
		clk := &e9FakeClock{t: time.Unix(1000, 0)}
		probe, budgets := e9TimedScript(clk, e9TimedProbe{rD, 4 * time.Second}, e9TimedProbe{rD, 4 * time.Second}, e9TimedProbe{rD, 2 * time.Second})
		got, _ := e9AwaitAssignRefusal(bound, clk.now, clk.sleep, probe)
		want := []time.Duration{10 * time.Second, 6 * time.Second, 2 * time.Second}
		if got != e9AssignUnknown || fmt.Sprint(*budgets) != fmt.Sprint(want) {
			t.Fatalf("verdict %v, budgets %v, want UNKNOWN and %v", got, *budgets, want)
		}
	})
	t.Run("a refusal answered after the deadline does not count", func(t *testing.T) {
		clk := &e9FakeClock{t: time.Unix(1000, 0)}
		probe, budgets := e9TimedScript(clk, e9TimedProbe{rR, time.Second}, e9TimedProbe{rR, 8 * time.Second}, e9TimedProbe{rR, 3 * time.Second})
		got, w := e9AwaitAssignRefusal(bound, clk.now, clk.sleep, probe)
		if got != e9AssignFail || len(*budgets) != 3 || w.late != 1 {
			t.Fatalf("verdict %v after %d probes, late %d (%v), want fail after 3 with the third late", got, len(*budgets), w.late, w)
		}
	})
	t.Run("a deadline a hair late still counts", func(t *testing.T) {
		clk := &e9FakeClock{t: time.Unix(1000, 0)}
		probe, _ := e9TimedScript(clk, e9TimedProbe{rD, 4 * time.Second}, e9TimedProbe{rD, 4 * time.Second}, e9TimedProbe{rD, 2*time.Second + time.Millisecond})
		if got, w := e9AwaitAssignRefusal(bound, clk.now, clk.sleep, probe); got != e9AssignUnknown {
			t.Fatalf("verdict %v (%v), want UNKNOWN", got, w)
		}
	})
}

// A deadline does not count as a refusal: three refusals with deadlines
// interleaved never pass.
func TestE9AssignWitnessDeadlineIsNotARefusal(t *testing.T) {
	var w e9AssignWitness
	for i, r := range []e9AssignResult{rR, rD, rR, rD, rR, rD} {
		if v := w.observe(r, "x"); v != e9AssignContinue {
			t.Fatalf("probe %d (%v): verdict %v, want continue", i, r, v)
		}
	}
	if w.deadlines != 3 || w.refused != 0 {
		t.Fatalf("deadlines %d refused-run %d, want 3 and 0", w.deadlines, w.refused)
	}
}

func TestE9ClassifyAssign(t *testing.T) {
	cases := []struct {
		name string
		ar   *filerpb.AssignVolumeResponse
		err  error
		want e9AssignResult
	}{
		{"context deadline", nil, context.DeadlineExceeded, e9AssignDeadline},
		{"wrapped context deadline", nil, fmt.Errorf("assign: %w", context.DeadlineExceeded), e9AssignDeadline},
		{"gRPC deadline", nil, status.Error(codes.DeadlineExceeded, "late"), e9AssignDeadline},
		{"gRPC unavailable", nil, status.Error(codes.Unavailable, "down"), e9AssignUnanswered},
		{"other error", nil, errors.New("eof"), e9AssignUnanswered},
		{"refused in the answer", &filerpb.AssignVolumeResponse{Error: "no writable volumes"}, nil, e9AssignRefused},
		{"neither fid nor error", &filerpb.AssignVolumeResponse{}, nil, e9AssignUnanswered},
		{"granted", &filerpb.AssignVolumeResponse{FileId: "3,01abcdef"}, nil, e9AssignGranted},
	}
	for _, c := range cases {
		if got, txt := e9ClassifyAssign(c.ar, c.err); got != c.want {
			t.Errorf("%s: %v (%q), want %v", c.name, got, txt, c.want)
		}
	}
}

func TestE9StalledRefusalPredicate(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		code      string
		retryable bool
		want      bool
	}{
		{"503 cut_stalled retryable", 503, "cut_stalled", true, true},
		{"wrong status 500", 500, "cut_stalled", true, false},
		{"wrong status 400", 400, "cut_stalled", true, false},
		{"wrong status 404", 404, "cut_stalled", true, false},
		{"wrong status 409", 409, "cut_stalled", true, false},
		{"wrong status 202", 202, "cut_stalled", true, false},
		{"success", 200, "ok", false, false},
		{"no answer", 0, "no_answer", false, false},
		{"wrong code", 503, "remote_unavailable", true, false},
		{"empty code", 503, "", true, false},
		{"not retryable", 503, "cut_stalled", false, false},
	}
	for _, c := range cases {
		if got := e9IsStalledRefusal(c.status, c.code, c.retryable); got != c.want {
			t.Errorf("%s: HTTP %d %q retryable %v accepted=%v, want %v", c.name, c.status, c.code, c.retryable, got, c.want)
		}
	}
}

func TestE9RestoreUnknownPredicate(t *testing.T) {
	cases := []struct {
		name      string
		exit      int
		code      string
		retryable bool
		want      bool
	}{
		{"exit 3 outcome_unknown retryable", 3, "outcome_unknown", true, true},
		{"wrong exit 1", 1, "outcome_unknown", true, false},
		{"wrong exit 75", 75, "outcome_unknown", true, false},
		{"wrong exit 4", 4, "outcome_unknown", true, false},
		{"success", 0, "", false, false},
		{"no answer", -1, "no_answer", false, false},
		{"wrong code", 3, "remote_unavailable", true, false},
		{"not retryable", 3, "outcome_unknown", false, false},
	}
	for _, c := range cases {
		if got := e9IsRestoreUnknown(c.exit, c.code, c.retryable); got != c.want {
			t.Errorf("%s: exit %d %q retryable %v accepted=%v, want %v", c.name, c.exit, c.code, c.retryable, got, c.want)
		}
	}
}

func TestE9RepeatWithin(t *testing.T) {
	t0 := time.Unix(1000, 0)
	deadline := t0.Add(5 * time.Minute)
	retry := e9Try{retryable: true, answered: true, summary: "retryable"}

	t.Run("success before the deadline is ok", func(t *testing.T) {
		clk := &e9FakeClock{t: t0}
		n := 0
		res := e9RepeatWithin(deadline, 5*time.Second, clk.now, clk.sleep, func(d time.Time) e9Try {
			if !d.Equal(deadline) {
				t.Fatalf("attempt bounded by %v, want the recovery deadline %v", d, deadline)
			}
			n++
			clk.t = clk.t.Add(10 * time.Second)
			if n < 3 {
				return retry
			}
			return e9Try{ok: true, answered: true, summary: "ok"}
		})
		if !res.ok || res.tries != 3 {
			t.Fatalf("ok=%v tries=%d (%s), want ok after 3 tries", res.ok, res.tries, res.why)
		}
	})

	t.Run("success after the deadline is not a recovery", func(t *testing.T) {
		clk := &e9FakeClock{t: t0}
		res := e9RepeatWithin(deadline, 5*time.Second, clk.now, clk.sleep, func(time.Time) e9Try {
			clk.t = deadline.Add(time.Second)
			return e9Try{ok: true, answered: true, summary: "ok"}
		})
		if res.ok {
			t.Fatalf("a success answered after the deadline was accepted as recovery: %+v", res)
		}
		if len(res.observations) == 0 {
			t.Fatalf("the late success was not recorded: %+v", res)
		}
	})

	t.Run("a sleep does not start an attempt past the deadline", func(t *testing.T) {
		clk := &e9FakeClock{t: t0}
		var starts []time.Time
		res := e9RepeatWithin(deadline, 5*time.Second, clk.now, clk.sleep, func(time.Time) e9Try {
			starts = append(starts, clk.t)
			if late := deadline.Add(-time.Second); clk.t.Before(late) {
				clk.t = late // answered with 1 s left
			}
			return retry
		})
		for i, s := range starts {
			if !s.Before(deadline) {
				t.Fatalf("attempt %d started %s past the deadline", i+1, s.Sub(deadline))
			}
		}
		if res.ok || res.tries != 1 {
			t.Fatalf("ok=%v tries=%d, want one try and no recovery", res.ok, res.tries)
		}
		for _, d := range clk.sleeps {
			if d > time.Second {
				t.Fatalf("slept %s with 1s left before the deadline", d)
			}
		}
	})

	t.Run("an attempt is never dispatched at or past the deadline", func(t *testing.T) {
		clk := &e9FakeClock{t: deadline}
		res := e9RepeatWithin(deadline, 5*time.Second, clk.now, clk.sleep, func(time.Time) e9Try {
			t.Fatal("attempt dispatched at the deadline")
			return e9Try{}
		})
		if res.ok || res.tries != 0 {
			t.Fatalf("ok=%v tries=%d, want none", res.ok, res.tries)
		}
	})

	t.Run("an unanswered attempt is recorded", func(t *testing.T) {
		clk := &e9FakeClock{t: t0}
		res := e9RepeatWithin(deadline, 5*time.Second, clk.now, clk.sleep, func(time.Time) e9Try {
			clk.t = deadline
			return e9Try{summary: "no answer"}
		})
		if res.ok || len(res.observations) == 0 {
			t.Fatalf("ok=%v observations=%q, want no recovery and the unanswered try recorded", res.ok, res.observations)
		}
	})
}

// e9FakeConn records its Close.
type e9FakeConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *e9FakeConn) Close() error { c.closed.Store(true); return nil }

func TestE9ConnSetClosesLateOpens(t *testing.T) {
	var s e9ConnSet
	early := &e9FakeConn{}
	s.add(early)
	s.closeAll()
	if !early.closed.Load() {
		t.Fatal("a connection opened before the close was left open")
	}
	// A dial that completes after the probe gave up registers late.
	late := &e9FakeConn{}
	done := make(chan struct{})
	go func() { s.add(late); close(done) }()
	<-done
	if !late.closed.Load() {
		t.Fatal("a connection registered after the close was left open")
	}
}

// e9LoadClock is a load's clock: now reads cur and moves it by step;
// sleep moves it by the pause.
type e9LoadClock struct {
	cur  time.Time
	step time.Duration
}

func (c *e9LoadClock) now() time.Time {
	t := c.cur
	c.cur = c.cur.Add(c.step)
	return t
}

func (c *e9LoadClock) sleep(d time.Duration) { c.cur = c.cur.Add(d) }

// A command still in flight when the load's deadline ends it (its socket
// timeout observed at the deadline) is unanswered by the load's end: late,
// not an error or a timeout of the product.
func TestE9LoadTimeoutAtTheDeadlineIsLate(t *testing.T) {
	clk := &e9LoadClock{cur: time.Unix(1000, 0)}
	deadline := clk.cur.Add(time.Second)
	sent := 0
	r := e9RunLoad(deadline, clk.now, clk.sleep, func(int) error { sent++; clk.cur = deadline; return e9TimeoutErr{} }, func() error { return nil })
	if r.errs != 0 || r.timeouts != 0 || r.late != 1 || sent != 1 {
		t.Errorf("errors %d (timeouts %d), late %d, %d sent; want no error, one late, the load ended", r.errs, r.timeouts, r.late, sent)
	}
	clk = &e9LoadClock{cur: time.Unix(1000, 0)}
	deadline = clk.cur.Add(time.Second)
	r = e9RunLoad(deadline, clk.now, clk.sleep, func(int) error { clk.cur = clk.cur.Add(time.Millisecond); return e9TimeoutErr{} }, func() error { return nil })
	if r.errs != 1 || r.timeouts != 1 || r.late != 0 {
		t.Errorf("a timeout before the deadline: errors %d (timeouts %d), late %d; want one timeout error", r.errs, r.timeouts, r.late)
	}
}

// e9TimeoutErr is a command's socket timeout.
type e9TimeoutErr struct{}

func (e9TimeoutErr) Error() string { return "i/o timeout" }
func (e9TimeoutErr) Timeout() bool { return true }
