package main_test

// Negative controls of the E9 rack outage test's helpers
// (e9_rack_outage_witness_test.go). No process is started.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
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

// e9Live are the racks still up in the outage controls: rackC is the
// stopped one.
var e9Live = []string{"rackA", "rackB"}

// e9Rec builds a recorded probe list: each step is one probe, "c" before
// the kind marks a control, "@rack" after it names where a grant was placed
// (rackA unless named; "@" alone: a server the cluster does not list), "!"
// last marks a late answer; every probe takes cost, its own bound, and the
// next is dispatched as it ends.
func e9Rec(cost time.Duration, steps ...string) []e9OutageProbe {
	kinds := map[byte]e9AssignResult{'R': rR, 'D': rD, 'U': rU, 'G': rG}
	var out []e9OutageProbe
	var at time.Duration
	for i, s := range steps {
		p := e9OutageProbe{at: at, took: cost, bound: cost, text: fmt.Sprintf("probe %d", i+1)}
		if s[0] == 'c' {
			p.control, s = true, s[1:]
		}
		if s[len(s)-1] == '!' {
			p.late, s = true, s[:len(s)-1]
		}
		rack := "rackA"
		if j := strings.IndexByte(s, '@'); j >= 0 {
			s, rack = s[:j], s[j+1:]
		}
		p.r = kinds[s[0]]
		if p.r == rG {
			p.rack = rack
		}
		out = append(out, p)
		at += cost
	}
	return out
}

// e9Released456 is the first step-3 record of the released weed 4.56 (one
// refusal after 30 s, then two probes that waited out their own 30 s
// deadline, the last at the 90 s bound; no control probe was made then).
func e9Released456() []e9OutageProbe { return e9Rec(30*time.Second, "R", "D", "D") }

// e9Controlled456 is the second step-3 record of the released weed 4.56:
// three 020 probes that waited out their own deadline, each followed by a
// granted control whose location the run did not record ("@": unknown).
func e9Controlled456() []e9OutageProbe {
	return e9Rec(30*time.Second, "D", "cG@", "D", "cG@", "D", "cG@")
}

// The old witness (three answered refusals in a row) fails the released
// binary's outage record: the model was wrong, not the store.
func TestE9OldAssignWitnessFailsTheReleasedRecord(t *testing.T) {
	clk := &e9FakeClock{t: time.Unix(1000, 0)}
	probe, _ := e9TimedScript(clk, e9TimedProbe{rR, 30 * time.Second}, e9TimedProbe{rD, 30 * time.Second}, e9TimedProbe{rD, 30 * time.Second})
	got, w := e9AwaitAssignRefusal(90*time.Second, clk.now, clk.sleep, probe)
	if got != e9AssignFail || w.probes != 3 || w.deadlines != 2 {
		t.Fatalf("old witness on the released record: %v (%v); the recorded run failed after 3 probes, 2 deadlines", got, w)
	}
}

// The outage witness: no 020 probe is served (a grant, late or not, fails),
// every 020 probe ends in a typed refusal or its own deadline (an answer
// after its deadline is no answer: a deadline), and every deadline is
// paired: followed, before the next 020 probe, by a control probe granted
// in time on a live rack, a refusal elsewhere in the window or not.
func TestE9OutageAssignRule(t *testing.T) {
	cases := []struct {
		name string
		ps   []e9OutageProbe
		want bool
	}{
		{"the first released 4.56 record: a refusal then unpaired deadlines fails", e9Released456(), false},
		{"a refusal then an unpaired deadline fails", e9Rec(time.Second, "R", "D"), false},
		{"a refusal then a deadline paired with a live control passes", e9Rec(time.Second, "R", "D", "cG"), true},
		{"a refusal then two deadlines, only the first paired, fails", e9Rec(time.Second, "R", "D", "cG", "D"), false},
		{"the second released 4.56 record: controls with no location shown fail", e9Controlled456(), false},
		{"the second 4.56 shape with each control on a live rack passes", e9Rec(30*time.Second, "D", "cG@rackA", "D", "cG@rackB", "D", "cG@rackA"), true},
		{"a deadline whose control was placed on the stopped rack fails", e9Rec(time.Second, "D", "cG@rackC"), false},
		{"a deadline whose control was placed on an unknown server fails", e9Rec(time.Second, "D", "cG@"), false},
		{"a stopped-rack control then a live one before the next 020 probe passes", e9Rec(time.Second, "D", "cG@rackC", "cG@rackB"), true},
		{"three refusals pass", e9Rec(time.Second, "R", "R", "R"), true},
		{"a refusal with a control not granted passes", e9Rec(time.Second, "R", "cD"), true},
		{"a granted 020 probe after a refusal fails", e9Rec(time.Second, "R", "G"), false},
		{"a granted 020 probe after refusals fails", e9Rec(time.Second, "R", "R", "R", "G"), false},
		{"a late granted 020 probe fails", e9Rec(time.Second, "R", "D", "G!"), false},
		{"deadlines without a control fail", e9Rec(30*time.Second, "D", "D", "D"), false},
		{"deadlines with controls not granted fail", e9Rec(time.Second, "D", "cD", "D", "cU"), false},
		{"a deadline with a late control grant fails", e9Rec(time.Second, "D", "cG!"), false},
		{"a deadline whose control comes only after the next deadline fails", e9Rec(time.Second, "D", "D", "cG"), false},
		{"deadlines each followed by a granted control pass", e9Rec(time.Second, "D", "cG", "D", "cG"), true},
		{"a late refusal is no answer: alone it fails", e9Rec(time.Second, "R!"), false},
		{"a late refusal with a granted control passes", e9Rec(time.Second, "R!", "cG"), true},
		{"a late refusal after a refusal, unpaired, fails", e9Rec(time.Second, "R", "R!"), false},
		{"another call with no answer fails", e9Rec(time.Second, "U"), false},
		{"another call with no answer after a refusal fails", e9Rec(time.Second, "R", "U", "R", "R"), false},
		{"no 020 probe fails", nil, false},
		{"granted controls alone fail", e9Rec(time.Second, "cG", "cG"), false},
	}
	for _, c := range cases {
		if got, why := e9JudgeOutageAssigns(c.ps, e9Live); got != c.want {
			t.Errorf("%s: %v (%s) over %v, want %v", c.name, got, why, c.ps, c.want)
		}
	}
}

// After the outage a 020 assign is granted in time: the probe itself works.
func TestE9RecoveryAssignRule(t *testing.T) {
	cases := []struct {
		name string
		ps   []e9OutageProbe
		want bool
	}{
		{"granted after refusals and a deadline passes", e9Rec(time.Second, "R", "D", "G"), true},
		{"granted at once passes", e9Rec(time.Second, "G"), true},
		{"refusals and deadlines only fail", e9Rec(time.Second, "R", "D", "R"), false},
		{"a grant observed after the deadline fails", e9Rec(time.Second, "R", "G!"), false},
		{"a granted control is not a 020 grant", e9Rec(time.Second, "R", "cG"), false},
		{"no probe fails", nil, false},
	}
	for _, c := range cases {
		if got, why := e9JudgeRecoveryAssign(c.ps); got != c.want {
			t.Errorf("%s: %v (%s) over %v, want %v", c.name, got, why, c.ps, c.want)
		}
	}
}

// e9ProberOf is a prober over a scripted call: its own bound own, and a
// grant placed on rack.
func e9ProberOf(own time.Duration, rack string, f func(time.Time) (e9AssignResult, string)) e9Prober {
	return e9Prober{own: own, call: func(d time.Time) e9ProbeAnswer {
		r, text := f(d)
		a := e9ProbeAnswer{r: r, text: text}
		if r == rG {
			a.rack = rack
		}
		return a
	}}
}

// The outage witness's rounds run under one absolute bound: each round is
// a 020 probe whose own deadline is clamped to the bound less the control
// reserve, then a control clamped to the bound; no round starts once the
// 020 probe would have no time; it stops after its rounds or at a 020
// probe that already fails.
func TestE9AwaitOutageAssigns(t *testing.T) {
	const bound = 90 * time.Second
	const own020, ownCtl = 30 * time.Second, 10 * time.Second
	run := func(rounds int, own time.Duration, seq020, seqCtl []e9TimedProbe) ([]e9OutageProbe, []time.Duration, []time.Duration) {
		clk := &e9FakeClock{t: time.Unix(1000, 0)}
		p, b020 := e9TimedScript(clk, seq020...)
		c, bCtl := e9TimedScript(clk, seqCtl...)
		return e9AwaitOutageAssigns(bound, rounds, clk.now, clk.sleep, e9ProberOf(own, "rackA", p), e9ProberOf(ownCtl, "rackA", c)), *b020, *bCtl
	}
	ms := 100 * time.Millisecond
	// A third 020 probe after two rounds of 30 s waits out exactly the
	// time it is handed (61.2 s are gone).
	third := bound - e9ControlReserve - 61200*time.Millisecond
	t.Run("the released shape, with a control after each probe, passes", func(t *testing.T) {
		ps, b020, bCtl := run(3, own020, []e9TimedProbe{{rR, 30 * time.Second}, {rD, 30 * time.Second}, {rD, third}}, []e9TimedProbe{{rG, ms}, {rG, ms}, {rG, ms}})
		if ok, why := e9JudgeOutageAssigns(ps, e9Live); !ok || len(ps) != 6 {
			t.Fatalf("%v (%s) over %v; want a pass over 3 rounds", ok, why, ps)
		}
		// Each 020 probe is handed its own 30 s, the third what is left of
		// the bound less the reserve (61.2 s are gone: two rounds of 30 s
		// + 100 ms + 500 ms); each control its own 10 s, clamped to the
		// bound, so the last keeps the reserve.
		if b020[0] != own020 || b020[2] != third || bCtl[0] != ownCtl || bCtl[2] != e9ControlReserve {
			t.Fatalf("budgets 020 %v control %v", b020, bCtl)
		}
		if ps[0].at != 0 || ps[2].at != 30*time.Second+ms+500*time.Millisecond || ps[1].took != ms || ps[4].bound != third {
			t.Fatalf("timing not recorded: %v", ps)
		}
	})
	t.Run("deadlines only, each with a granted control, pass", func(t *testing.T) {
		ps, _, _ := run(3, own020, []e9TimedProbe{{rD, 30 * time.Second}, {rD, 30 * time.Second}, {rD, third}}, []e9TimedProbe{{rG, ms}, {rG, ms}, {rG, ms}})
		if ok, why := e9JudgeOutageAssigns(ps, e9Live); !ok {
			t.Fatalf("%v (%s) over %v; want a pass", ok, why, ps)
		}
	})
	t.Run("deadlines with controls that wait out theirs fail", func(t *testing.T) {
		ps, _, _ := run(3, own020, []e9TimedProbe{{rD, 30 * time.Second}, {rD, 30 * time.Second}}, []e9TimedProbe{{rD, 10 * time.Second}, {rD, 10 * time.Second}})
		if ok, why := e9JudgeOutageAssigns(ps, e9Live); ok {
			t.Fatalf("%v (%s) over %v; want a fail", ok, why, ps)
		}
	})
	t.Run("no 020 probe starts inside the control reserve", func(t *testing.T) {
		ps, b020, _ := run(5, bound, []e9TimedProbe{{rD, 80 * time.Second}}, []e9TimedProbe{{rG, ms}})
		if len(b020) != 1 || len(ps) != 2 {
			t.Fatalf("%d 020 probes (%v), want 1: the second would start inside the reserve", len(b020), ps)
		}
		if ok, why := e9JudgeOutageAssigns(ps, e9Live); !ok {
			t.Fatalf("%v (%s): a deadline at the reserve's edge still has its control", ok, why)
		}
	})
	t.Run("a granted 020 probe stops the rounds and fails", func(t *testing.T) {
		ps, b020, _ := run(3, own020, []e9TimedProbe{{rR, ms}, {rG, ms}, {rR, ms}}, []e9TimedProbe{{rG, ms}, {rG, ms}})
		if ok, _ := e9JudgeOutageAssigns(ps, e9Live); ok || len(b020) != 2 {
			t.Fatalf("%v after %d 020 probes (%v); want a fail after 2", ok, len(b020), ps)
		}
	})
	t.Run("another call with no answer stops the rounds and fails", func(t *testing.T) {
		ps, b020, _ := run(3, own020, []e9TimedProbe{{rU, ms}, {rR, ms}}, []e9TimedProbe{{rG, ms}})
		if ok, _ := e9JudgeOutageAssigns(ps, e9Live); ok || len(b020) != 1 {
			t.Fatalf("%v after %d 020 probes (%v); want a fail after 1", ok, len(b020), ps)
		}
	})
	t.Run("a refusal answered after its deadline is no answer", func(t *testing.T) {
		ps, _, _ := run(1, bound, []e9TimedProbe{{rR, 85 * time.Second}}, nil)
		if !ps[0].late {
			t.Fatalf("a refusal at 85s past an 80s deadline recorded on time: %v", ps)
		}
		if ok, why := e9JudgeOutageAssigns(ps, e9Live); ok {
			t.Fatalf("%v (%s) over %v; want a fail: no refusal in time and no control granted in time", ok, why, ps)
		}
	})
	t.Run("a control placed on the stopped rack pairs no deadline", func(t *testing.T) {
		clk := &e9FakeClock{t: time.Unix(1000, 0)}
		p, _ := e9TimedScript(clk, e9TimedProbe{rD, 30 * time.Second})
		c, _ := e9TimedScript(clk, e9TimedProbe{rG, ms})
		ps := e9AwaitOutageAssigns(bound, 1, clk.now, clk.sleep, e9ProberOf(own020, "", p), e9ProberOf(ownCtl, "rackC", c))
		if ok, why := e9JudgeOutageAssigns(ps, e9Live); ok || ps[1].rack != "rackC" {
			t.Fatalf("%v (%s) over %v; want a fail with the control's rack recorded", ok, why, ps)
		}
	})
}

// Each probe is scored against the deadline its call actually had: the
// earlier of its own bound and the outer deadline. A deadline at its own
// shorter bound is its deadline; a deadline answered before it is not the
// probe's own; an answer after its own bound is late even before the
// outer deadline.
func TestE9RecordProbeScoresItsOwnDeadline(t *testing.T) {
	rec := func(own, cost time.Duration, r e9AssignResult) (e9OutageProbe, time.Duration) {
		clk := &e9FakeClock{t: time.Unix(1000, 0)}
		var handed time.Duration
		p := e9Prober{own: own, call: func(d time.Time) e9ProbeAnswer {
			handed = d.Sub(clk.t)
			clk.t = clk.t.Add(cost)
			return e9ProbeAnswer{r: r, text: "x"}
		}}
		return e9RecordProbe(clk.t, clk.now, false, p, clk.t.Add(80*time.Second)), handed
	}
	if p, handed := rec(30*time.Second, 30*time.Second, rD); p.r != rD || p.late || p.bound != 30*time.Second || handed != 30*time.Second {
		t.Errorf("a deadline at its own 30 s bound (outer 80 s): %v, handed %s; want its deadline, handed and scored at 30 s", p, handed)
	}
	if p, handed := rec(90*time.Second, 80*time.Second, rD); p.r != rD || p.bound != 80*time.Second || handed != 80*time.Second {
		t.Errorf("a deadline at the outer 80 s (own 90 s): %v, handed %s; want its deadline at 80 s", p, handed)
	}
	if p, _ := rec(30*time.Second, 5*time.Second, rD); p.r != rU {
		t.Errorf("a deadline answered at 5 s of its own 30 s: %v; want another call with no answer, not its own deadline", p)
	} else if ok, _ := e9JudgeOutageAssigns([]e9OutageProbe{p, {control: true, r: rG, rack: "rackA"}}, e9Live); ok {
		t.Errorf("a deadline answered before its own bound, then a live control, passed the witness")
	}
	if p, _ := rec(30*time.Second, 40*time.Second, rR); !p.late {
		t.Errorf("a refusal at 40 s, past its own 30 s but before the outer 80 s: %v; want late", p)
	}
	if p, _ := rec(30*time.Second, 40*time.Second, rG); !p.late {
		t.Errorf("a grant at 40 s, past its own 30 s: %v; want late", p)
	}
}

// A probe whose own deadline has passed when it is dispatched (the clock
// read after a round's reserve check can already be past the bound) is
// not made: it would answer a deadline without reaching the store, and a
// live control after it would pair that deadline and pass the witness.
func TestE9ProbePastItsDeadlineIsNotMade(t *testing.T) {
	for _, past := range []time.Duration{0, time.Millisecond} {
		clk := &e9FakeClock{t: time.Unix(1000, 0)}
		calls := 0
		p := e9Prober{own: 30 * time.Second, call: func(time.Time) e9ProbeAnswer {
			calls++
			return e9ProbeAnswer{r: rD, text: "context deadline exceeded"}
		}}
		rec := e9RecordProbe(clk.t, clk.now, false, p, clk.t.Add(-past))
		if calls != 0 {
			t.Errorf("a probe %s past its deadline at dispatch was made (%v)", past, rec)
		}
		if ok, why := e9JudgeOutageAssigns([]e9OutageProbe{rec, {control: true, r: rG, rack: "rackA"}}, e9Live); ok {
			t.Errorf("a probe %s past its deadline at dispatch, then a live control, passed the witness: %s", past, why)
		}
	}
}

// After the outage the 020 probe is repeated under one absolute deadline
// until granted; a grant observed after the deadline is late, not a grant.
func TestE9AwaitAssignGranted(t *testing.T) {
	run := func(seq ...e9TimedProbe) ([]e9OutageProbe, []time.Duration) {
		clk := &e9FakeClock{t: time.Unix(1000, 0)}
		p, b := e9TimedScript(clk, seq...)
		return e9AwaitAssignGranted(clk.t.Add(10*time.Second), clk.now, clk.sleep, e9ProberOf(30*time.Second, "rackC", p)), *b
	}
	t.Run("granted after refusals", func(t *testing.T) {
		ps, _ := run(e9TimedProbe{rR, time.Second}, e9TimedProbe{rD, 2 * time.Second}, e9TimedProbe{rG, time.Second})
		// The deadline at 2 s of its 8 s is not the probe's own: recorded
		// as no answer, which recovery does not judge.
		if ok, why := e9JudgeRecoveryAssign(ps); !ok || len(ps) != 3 || ps[1].r != rU {
			t.Fatalf("%v (%s) over %v; want granted at the third probe", ok, why, ps)
		}
	})
	t.Run("a grant after the deadline is late", func(t *testing.T) {
		ps, _ := run(e9TimedProbe{rR, time.Second}, e9TimedProbe{rG, 12 * time.Second})
		if ok, why := e9JudgeRecoveryAssign(ps); ok || !ps[1].late {
			t.Fatalf("%v (%s) over %v; want a fail with the grant late", ok, why, ps)
		}
	})
	t.Run("a late grant does not stop the probes", func(t *testing.T) {
		clk := &e9FakeClock{t: time.Unix(1000, 0)}
		p, _ := e9TimedScript(clk, e9TimedProbe{rG, 31 * time.Second}, e9TimedProbe{rG, time.Second})
		ps := e9AwaitAssignGranted(clk.t.Add(120*time.Second), clk.now, clk.sleep, e9ProberOf(30*time.Second, "rackC", p))
		if ok, why := e9JudgeRecoveryAssign(ps); !ok || len(ps) != 2 || !ps[0].late {
			t.Fatalf("%v (%s) over %v; want the late grant recorded and the next probe granted in time", ok, why, ps)
		}
	})
	t.Run("refusals until the deadline fail and stop dispatching at it", func(t *testing.T) {
		ps, b := run(e9TimedProbe{rR, 4 * time.Second}, e9TimedProbe{rR, 4 * time.Second}, e9TimedProbe{rR, 4 * time.Second})
		if ok, _ := e9JudgeRecoveryAssign(ps); ok || len(b) != 2 {
			t.Fatalf("%v after %d probes (budgets %v); want a fail after 2 (the third would start past the deadline)", ok, len(b), b)
		}
	})
}

// Where a grant was placed: the location URL names a volume server by its
// start arguments; a URL no server has is no rack.
func TestE9AnswerAt(t *testing.T) {
	racks := e9VolumeRacks(
		[]string{"volume", "-ip=vol-a.test", "-port=18080", "-dataCenter=dc1", "-rack=rackA"},
		[]string{"volume", "-ip=vol-c.test", "-port=18081", "-rack=rackC"},
		[]string{"volume", "-ip=vol-x.test", "-port=18082"},
	)
	if len(racks) != 2 || racks["vol-a.test:18080"] != "rackA" || racks["vol-c.test:18081"] != "rackC" {
		t.Fatalf("racks by URL %v", racks)
	}
	at := func(url string) *filerpb.AssignVolumeResponse {
		return &filerpb.AssignVolumeResponse{FileId: "3,01", Location: &filerpb.Location{Url: url}}
	}
	if a := e9AnswerAt(at("vol-a.test:18080"), nil, racks); a.r != rG || a.rack != "rackA" {
		t.Errorf("a grant on rackA's server: %+v", a)
	}
	if a := e9AnswerAt(at("vol-c.test:18081"), nil, racks); a.rack != "rackC" {
		t.Errorf("a grant on rackC's server: %+v", a)
	}
	if a := e9AnswerAt(at("vol-x.test:9"), nil, racks); a.r != rG || a.rack != "" {
		t.Errorf("a grant on an unknown server: %+v; want no rack", a)
	}
	if a := e9AnswerAt(&filerpb.AssignVolumeResponse{FileId: "3,01"}, nil, racks); a.rack != "" {
		t.Errorf("a grant with no location: %+v; want no rack", a)
	}
	if a := e9AnswerAt(&filerpb.AssignVolumeResponse{Error: "no writable volumes", Location: &filerpb.Location{Url: "vol-a.test:18080"}}, nil, racks); a.r != rR || a.rack != "" {
		t.Errorf("a refusal: %+v; want no rack", a)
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

// A dial that fails partway leaves nothing open: every queue it opened
// (the failing one's connection included) is closed, and the caller's set
// saw each one as it opened.
func TestE9OpenQueuesClosesAPartialOpen(t *testing.T) {
	cases := []struct {
		name     string
		failAt   uint32 // the queue that fails
		withConn bool   // it fails after its connection opened (a handshake), not at the dial
		opened   int
	}{
		{"the I/O queue's handshake fails", 1, true, 2},
		{"the I/O queue's dial fails", 1, false, 1},
		{"the admin queue's handshake fails", 0, true, 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var set []net.Conn
			var conns []*e9FakeConn
			err := e9OpenQueues(2, func(nc net.Conn) { set = append(set, nc) }, func(qid uint32, own func(net.Conn)) error {
				if qid == c.failAt && !c.withConn {
					return errors.New("dial refused")
				}
				fc := &e9FakeConn{}
				conns = append(conns, fc)
				own(fc)
				if qid == c.failAt {
					return errors.New("handshake failed")
				}
				return nil
			})
			if err == nil || len(conns) != c.opened || len(set) != c.opened {
				t.Fatalf("err %v, %d opened, %d seen by the set; want an error and %d each", err, len(conns), len(set), c.opened)
			}
			for i, fc := range conns {
				if !fc.closed.Load() {
					t.Errorf("queue %d left open after the dial failed", i)
				}
			}
		})
	}
	t.Run("a full open closes nothing", func(t *testing.T) {
		var conns []*e9FakeConn
		err := e9OpenQueues(2, func(net.Conn) {}, func(qid uint32, own func(net.Conn)) error {
			fc := &e9FakeConn{}
			conns = append(conns, fc)
			own(fc)
			return nil
		})
		if err != nil || len(conns) != 2 || conns[0].closed.Load() || conns[1].closed.Load() {
			t.Fatalf("err %v, %d opened; want both open", err, len(conns))
		}
	})
}

// The orphan read is printed only: no answer by its deadline, another
// error or an unreadable answer is a line saying so, never a failure; the
// run is handed a context ending at the deadline.
func TestE9ReadOrphansNeverFails(t *testing.T) {
	t0 := time.Now()
	deadline := t0.Add(time.Hour)
	clock := func(at time.Time) func() time.Time { return func() time.Time { return at } }
	got := e9ReadOrphans(time.Now().Add(10*time.Millisecond), time.Now, func(ctx context.Context) (string, string, int, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("the orphan read's run has no deadline")
		}
		<-ctx.Done()
		return "", "killed", -1, fmt.Errorf("sw-block: %w", ctx.Err())
	})
	if !strings.HasPrefix(got, "no answer by its deadline") {
		t.Errorf("a run killed at its deadline: %q", got)
	}
	run := func(out string, rc int, err error) func(context.Context) (string, string, int, error) {
		return func(context.Context) (string, string, int, error) { return out, "stderr line\nmore", rc, err }
	}
	cases := []struct {
		name string
		now  time.Time
		run  func(context.Context) (string, string, int, error)
		want string
	}{
		{"an answer observed after the deadline", deadline.Add(time.Second), run(`{"Complete":true,"OrphansChecked":true}`, 0, nil), "no answer by its deadline"},
		{"another error", t0, run("", -1, errors.New("exec: not found")), "no answer (exec: not found stderr line)"},
		{"an unreadable answer", t0, run("not json", 2, nil), "unreadable (exit 2: stderr line)"},
		{"an incomplete pass", t0, run(`{"Complete":false,"Incomplete":"filer down"}`, 1, nil), `incomplete (exit 1 code "": filer down)`},
		{"a complete pass", t0, run(`{"Complete":true,"OrphansChecked":true,"Findings":[{"Class":"ORPHAN"},{"Class":"ORPHAN"},{"Class":"MISSING"}]}`, 0, nil), "2 (other findings 1, exit 0)"},
	}
	for _, c := range cases {
		if got := e9ReadOrphans(deadline, clock(c.now), c.run); !strings.HasPrefix(got, c.want) {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}
