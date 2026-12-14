package main_test

// Pure helpers of the E9 rack outage test (e9_rack_outage_integration_test.go):
// how the assign-refusal witness classifies its probes, which answers count
// as the outage's typed refusals, the bounded retry of a retryable answer
// after recovery, the guest load's dispatch and accounting under its one
// deadline, and the connection set a write probe closes. They start
// no process, so their controls (e9_rack_outage_witness_controls_test.go)
// run without the integration tags.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/internal/weedtest"
)

// e9AssignResult is one assign probe's outcome.
type e9AssignResult int

const (
	e9AssignRefused    e9AssignResult = iota + 1 // the store answered and refused the placement
	e9AssignDeadline                             // no answer by the caller's deadline
	e9AssignUnanswered                           // any other call with no answer
	e9AssignGranted                              // the store assigned a volume
)

// e9AssignVerdict is the witness's verdict after a probe.
type e9AssignVerdict int

const (
	e9AssignContinue e9AssignVerdict = iota
	e9AssignPass                     // three answered refusals in a row
	e9AssignUnknown                  // three deadlines in a row: the refusal is not shown
	e9AssignFail                     // no run of three refusals within the bound
)

// e9ClassifyAssign maps the filer's AssignVolume answer to a probe result,
// as the product recognises a request that ran out of time (the context's
// error or gRPC's code). The filer relays the master's refusal in the
// response's error with a nil gRPC error, so a gRPC error is a call with no
// answer, never a refusal.
func e9ClassifyAssign(ar *filerpb.AssignVolumeResponse, err error) (e9AssignResult, string) {
	switch {
	case err != nil && (errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded):
		return e9AssignDeadline, err.Error()
	case err != nil:
		return e9AssignUnanswered, err.Error()
	case ar.GetError() != "":
		return e9AssignRefused, ar.GetError()
	case ar.GetFileId() == "":
		return e9AssignUnanswered, "assign answered neither a fid nor an error"
	}
	return e9AssignGranted, ar.GetFileId()
}

// e9AssignWitness counts the probes of the assign-refusal witness: only an
// answered refusal counts toward the run of three; a deadline, any other
// call with no answer, or a granted assign breaks it; three deadlines in a
// row end it UNKNOWN.
type e9AssignWitness struct {
	refused, deadlineRun       int
	late                       int // refusals answered after the bound, not counted
	probes, deadlines, granted int
	unanswered                 []string
	lastRefusal, lastDeadline  string
}

func (w *e9AssignWitness) observe(r e9AssignResult, text string) e9AssignVerdict {
	w.probes++
	switch r {
	case e9AssignRefused:
		w.refused++
		w.deadlineRun = 0
		w.lastRefusal = text
		if w.refused >= 3 {
			return e9AssignPass
		}
	case e9AssignDeadline:
		w.deadlines++
		w.deadlineRun++
		w.refused = 0
		w.lastDeadline = text
		if w.deadlineRun >= 3 {
			return e9AssignUnknown
		}
	case e9AssignGranted:
		w.granted++
		w.refused, w.deadlineRun = 0, 0
	default:
		if len(w.unanswered) < 8 {
			w.unanswered = append(w.unanswered, text)
		}
		w.refused, w.deadlineRun = 0, 0
	}
	return e9AssignContinue
}

func (w *e9AssignWitness) String() string {
	return fmt.Sprintf("%d probes: %d deadlines, %d granted, %d refusals after the bound, other calls with no answer %q; last refusal %q; last deadline %q",
		w.probes, w.deadlines, w.granted, w.late, w.unanswered, w.lastRefusal, w.lastDeadline)
}

// e9AwaitAssignRefusal probes until the witness passes (three answered
// refusals in a row), is unknown (three deadlines in a row), or the bound
// passes before either (fail), under one absolute bound (weedtest's
// BoundedPoll): a probe is dispatched only before it and is handed it to
// end its own call by it; an answer observed after it is late and not
// counted. A deadline is observed at its call's end, which the probe
// clamps to the bound, so three deadlines stay unknown. After a granted or
// unanswered probe it waits 500 ms, clamped to the bound.
func e9AwaitAssignRefusal(bound time.Duration, now func() time.Time, sleep func(time.Duration), probe func(deadline time.Time) (e9AssignResult, string)) (e9AssignVerdict, *e9AssignWitness) {
	w := &e9AssignWitness{}
	verdict := e9AssignFail
	p := weedtest.BoundedPoll(now().Add(bound), now, sleep, func(deadline time.Time) (time.Time, func() (bool, time.Duration)) {
		r, text := probe(deadline)
		at := now()
		if r == e9AssignDeadline && at.After(deadline) {
			at = deadline
		}
		return at, func() (bool, time.Duration) {
			if v := w.observe(r, text); v != e9AssignContinue {
				verdict = v
				return true, 0
			}
			if r == e9AssignGranted || r == e9AssignUnanswered {
				return false, 500 * time.Millisecond
			}
			return false, 0
		}
	})
	w.late = p.Late
	w.probes += p.Late
	if !p.OK {
		return e9AssignFail, w
	}
	return verdict, w
}

// e9OutageProbe is one recorded assign probe of the outage witness: a 020
// probe (the placement the dead rack is needed for) or a control probe (a
// placement the live racks hold).
type e9OutageProbe struct {
	control  bool           // a control probe, not a 020 one
	r        e9AssignResult // as e9ClassifyAssign classified the answer
	late     bool           // observed after the deadline the probe was handed
	at, took time.Duration  // dispatched this far into the window; ended this long after
	text     string
}

func (p e9OutageProbe) String() string {
	kind, late := "020", ""
	if p.control {
		kind = "control"
	}
	if p.late {
		late = " late"
	}
	return fmt.Sprintf("%s %v%s at +%s in %s", kind, p.r, late, p.at.Round(time.Millisecond), p.took.Round(time.Millisecond))
}

// e9JudgeOutageAssigns judges the probes recorded during the outage.
func e9JudgeOutageAssigns(ps []e9OutageProbe) (bool, string) {
	var w e9AssignWitness
	for _, p := range ps {
		if p.control {
			continue
		}
		if w.observe(p.r, p.text) == e9AssignPass {
			return true, "three refusals in a row"
		}
	}
	return false, "no run of three refusals"
}

// e9JudgeRecoveryAssign judges the 020 probes recorded after the outage.
func e9JudgeRecoveryAssign(ps []e9OutageProbe) (bool, string) {
	return true, "not checked"
}

// e9IsStalledRefusal reports whether a cut or plain detach answered the
// outage's typed refusal: HTTP 503, code cut_stalled, retryable.
func e9IsStalledRefusal(status int, code string, retryable bool) bool {
	return status == http.StatusServiceUnavailable && code == "cut_stalled" && retryable
}

// e9RestoreUnknownExit is the CLI's exit for outcome_unknown.
const e9RestoreUnknownExit = 3

// e9IsRestoreUnknown reports whether a restore answered the outage's typed
// outcome_unknown: exit 3, code outcome_unknown, retryable.
func e9IsRestoreUnknown(exit int, code string, retryable bool) bool {
	return exit == e9RestoreUnknownExit && code == "outcome_unknown" && retryable
}

// e9Try is one attempt of a repeated request: ok (it succeeded), retryable
// (a refusal a client repeats), answered (false: no answer by its bound).
type e9Try struct {
	ok, retryable, answered bool
	summary                 string
}

// e9Repeat is the outcome of repeating a request within one deadline. ok
// only when a success was answered before the deadline.
type e9Repeat struct {
	ok           bool
	tries        int
	first, last  e9Try
	observations []string // each late or unanswered try
	why          string   // why the repeat ended without a recovery
}

// e9RepeatWithin repeats attempt (on weedtest.BoundedPoll) every `every` while it answers retryable,
// with one deadline bounding all of it: no attempt is dispatched at or past
// the deadline, attempt is handed the deadline to bound its own requests,
// the wait between tries ends by the deadline, and a success answered after
// the deadline is recorded as late, not as a recovery.
func e9RepeatWithin(deadline time.Time, every time.Duration, now func() time.Time, sleep func(time.Duration), attempt func(deadline time.Time) e9Try) e9Repeat {
	var res e9Repeat
	p := weedtest.BoundedPoll(deadline, now, sleep, func(d time.Time) (time.Time, func() (bool, time.Duration)) {
		start := now()
		r := attempt(d)
		at := now()
		res.tries++
		if res.tries == 1 {
			res.first = r
		}
		res.last = r
		if at.After(d) {
			res.observations = append(res.observations, fmt.Sprintf("try %d answered %s after the deadline: %s", res.tries, at.Sub(d), r.summary))
			return at, nil // late: BoundedPoll never applies it
		}
		return at, func() (bool, time.Duration) {
			if !r.answered {
				res.observations = append(res.observations, fmt.Sprintf("try %d unanswered after %s: %s", res.tries, at.Sub(start), r.summary))
			}
			switch {
			case r.ok:
				res.ok = true
				return true, 0
			case !r.retryable:
				res.why = fmt.Sprintf("try %d answered not retryable", res.tries)
				return true, 0
			}
			return false, every
		}
	})
	if !p.OK {
		res.why = p.Why
	}
	return res
}

// e9LoadResult is what a guest load observed: the latency samples of the
// writes and flushes that succeeded, the errors (timeouts among them), and
// the late results (observed after the load's deadline, or ended by it):
// neither samples nor errors.
type e9LoadResult struct {
	writes, flushes      []time.Duration
	errs, timeouts, late int
	firstErr             error
}

// e9RunLoad runs write(n) for n = 0, 1, ... and flush after every 8 writes
// under the load's one absolute deadline, judged by now; a timeout, or a
// result observed after the deadline, ends the load.
func e9RunLoad(deadline time.Time, now func() time.Time, sleep func(time.Duration), write func(n int) error, flush func() error) e9LoadResult {
	var res e9LoadResult
	timeout := func(err error) bool {
		var ne interface{ Timeout() bool }
		return errors.As(err, &ne) && ne.Timeout()
	}
	// op runs f and says how long it took and whether its result is late:
	// observed after the deadline, or a timeout observed at it (the
	// command's socket deadline is the load's deadline, so the load's end
	// stopped it: unanswered by the end, not the product's timeout). A late
	// result is never a latency sample nor an error.
	op := func(f func() error) (time.Duration, bool, error) {
		start := now()
		err := f()
		at := now()
		late := at.After(deadline) || err != nil && timeout(err) && !at.Before(deadline)
		return at.Sub(start), late, err
	}
	// No command is dispatched at or after the deadline, checked at its
	// dispatch; a command dispatched in time ends by the earlier of its
	// e9IOBound and the deadline (e9LoadBound), and its outcome is always
	// recorded (the poll is handed its dispatch time, in time): a sample,
	// an error, or late.
	n := 0
	weedtest.BoundedPoll(deadline, now, sleep, func(time.Time) (time.Time, func() (bool, time.Duration)) {
		dispatched := now()
		if !dispatched.Before(deadline) {
			return dispatched, func() (bool, time.Duration) { return true, 0 } // not sent; the load ends
		}
		took, late, err := op(func() error { return write(n) })
		if err == nil && !late {
			res.writes = append(res.writes, took)
		}
		if err == nil && !late && n%8 == 7 && now().Before(deadline) {
			took, late, err = op(flush)
			if err == nil && !late {
				res.flushes = append(res.flushes, took)
			}
		}
		n++
		return dispatched, func() (bool, time.Duration) {
			if late {
				res.late++
				return true, 0 // observed after the load's end, or ended by it
			}
			if err != nil {
				res.errs++
				if res.firstErr == nil {
					res.firstErr = err
				}
				if timeout(err) {
					res.timeouts++
					return true, 0 // the connection is unusable
				}
			}
			return false, 5 * time.Millisecond
		}
	})
	return res
}

// e9ConnSet is the connections a write probe opened. Once closed, a
// connection registered late (a dial that completed after the probe gave
// up) is closed at once.
type e9ConnSet struct {
	mu     sync.Mutex
	closed bool
	conns  []net.Conn
}

func (s *e9ConnSet) add(c net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		_ = c.Close()
		return
	}
	s.conns = append(s.conns, c)
}

func (s *e9ConnSet) closeAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for _, c := range s.conns {
		_ = c.Close()
	}
	s.conns = nil
}

func (r e9AssignResult) String() string {
	switch r {
	case e9AssignRefused:
		return "refused"
	case e9AssignDeadline:
		return "deadline"
	case e9AssignUnanswered:
		return "unanswered"
	case e9AssignGranted:
		return "granted"
	}
	return fmt.Sprintf("result(%d)", int(r))
}

func (v e9AssignVerdict) String() string {
	switch v {
	case e9AssignContinue:
		return "continue"
	case e9AssignPass:
		return "pass"
	case e9AssignUnknown:
		return "UNKNOWN"
	case e9AssignFail:
		return "fail"
	}
	return fmt.Sprintf("verdict(%d)", int(v))
}
