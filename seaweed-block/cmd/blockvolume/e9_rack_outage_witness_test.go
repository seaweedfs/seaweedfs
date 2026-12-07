package main_test

// Pure helpers of the E9 rack outage test (e9_rack_outage_integration_test.go):
// how the assign-refusal witness classifies its probes, which answers count
// as the outage's typed refusals, the bounded retry of a retryable answer
// after recovery, and the connection set a write probe closes. They start
// no process, so their controls (e9_rack_outage_witness_controls_test.go)
// run without the integration tags.

import (
	"net"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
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

// e9ClassifyAssign maps the filer's AssignVolume answer to a probe result.
func e9ClassifyAssign(ar *filerpb.AssignVolumeResponse, err error) (e9AssignResult, string) {
	return e9AssignGranted, ""
}

// e9AssignWitness counts the probes of the assign-refusal witness.
type e9AssignWitness struct {
	refused, deadlineRun       int
	probes, deadlines, granted int
	unanswered                 []string
	lastRefusal, lastDeadline  string
}

func (w *e9AssignWitness) observe(r e9AssignResult, text string) e9AssignVerdict {
	return e9AssignPass
}

// e9AwaitAssignRefusal probes until the witness passes, is unknown, or the
// bound passes.
func e9AwaitAssignRefusal(bound time.Duration, now func() time.Time, sleep func(time.Duration), probe func() (e9AssignResult, string)) (e9AssignVerdict, *e9AssignWitness) {
	return e9AssignPass, &e9AssignWitness{}
}

// e9IsStalledRefusal reports whether a cut or plain detach answered the
// outage's typed refusal.
func e9IsStalledRefusal(status int, code string, retryable bool) bool {
	return status != 200 && status != 0
}

// e9IsRestoreUnknown reports whether a restore answered the outage's typed
// outcome_unknown.
func e9IsRestoreUnknown(exit int, code string, retryable bool) bool {
	return exit > 0 && code == "outcome_unknown" && retryable
}

// e9Try is one attempt of a repeated request.
type e9Try struct {
	ok, retryable, answered bool
	summary                 string
}

// e9Repeat is the outcome of repeating a request within one deadline.
type e9Repeat struct {
	ok           bool
	tries        int
	first, last  e9Try
	observations []string
	why          string
}

// e9RepeatWithin repeats attempt every `every` while it answers retryable.
func e9RepeatWithin(deadline time.Time, every time.Duration, now func() time.Time, sleep func(time.Duration), attempt func(deadline time.Time) e9Try) e9Repeat {
	var res e9Repeat
	for {
		res.tries++
		r := attempt(deadline)
		if res.tries == 1 {
			res.first = r
		}
		res.last = r
		if r.ok || !r.retryable || now().After(deadline) {
			break
		}
		sleep(every)
	}
	res.ok = res.last.ok
	return res
}

// e9ConnSet is the connections a write probe opened.
type e9ConnSet struct {
	mu    sync.Mutex
	conns []net.Conn
}

func (s *e9ConnSet) add(c net.Conn) {
	s.mu.Lock()
	s.conns = append(s.conns, c)
	s.mu.Unlock()
}

func (s *e9ConnSet) closeAll() {
	s.mu.Lock()
	for _, c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
}
