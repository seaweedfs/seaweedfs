package main

import (
	"os"
	"sync"
	"time"
)

const (
	// faultHoldLimit is the time that a disk fault has to be written down,
	// from the closing of the gate on.
	faultHoldLimit = 10 * time.Second
	// faultAnswerTime is for the errors of the commands that waited.
	faultAnswerTime = time.Second
)

// notCleanDetail must not name a fault: whether one is written down is not known.
const notCleanDetail = "the volume was not closed clean, and the cause is not known"

// faultEnd is what the way out after a disk fault needs of the volume. None of
// it may need a lock of the store.
type faultEnd struct {
	write func() error    // writes the hold; it may hang
	told  func(held bool) // the gate lets the waiting commands go
	cut   func()          // closes the connections, without a wait
}

// aFault is one disk fault on its way from the call that met it to the
// supervisor.
type aFault struct {
	end     faultEnd
	outcome holdOutcome
	written chan struct{} // closed when the write has ended and is settled
	back    chan bool
}

// diskFault hands the fault to the supervisor, which ends the process, and writes
// the hold. The caller closed the gate right before: its time runs from here. It
// returns true when the fault is written down. After a false the caller must not
// go on: its error would name a fault that is not written down.
func (e *processExit) diskFault(end faultEnd) (held bool) {
	a := &aFault{end: end, outcome: holdOutcome{by: time.Now().Add(faultHoldLimit)}, written: make(chan struct{}), back: make(chan bool, 1)}
	e.faults <- a // one fits, and the store tells of one fault only
	err := end.write()
	a.outcome.written(time.Now(), err)
	close(a.written)
	return <-a.back
}

// supervise ends the process: after a disk fault at once, whatever was chosen
// and whatever hangs; else as ordinary says. Under the manager the end is told
// here, once, when all is over.
func (e *processExit) supervise(f flags, ordinary func() int) int {
	ended := make(chan int, 1)
	go func() { ended <- ordinary() }()
	var code int
	select {
	case a := <-e.faults:
		return e.faultExit(f, a)
	case code = <-ended:
	}
	if !e.managed {
		return code
	}
	select {
	case a := <-e.faults: // it wins over what was chosen: nothing is told yet
		return e.faultExit(f, a)
	default:
	}
	return e.tell(f, e.closed(e.chosen))
}

// closed is what a chosen end comes to when the time of the close is over. A 0
// speaks of the volume's data: it needs the close, but not that the guard went.
func (e *processExit) closed(out workspaceExit) workspaceExit {
	if out.code != 0 {
		return out
	}
	clean, remains := e.worked.Load(), false
	if h := e.hold.Load(); h != nil {
		clean, remains = h.Limit()
	}
	switch {
	case !clean: // the facts stay: what the stop had proved of the record is true
		out.code, out.detail = exitWorkspaceRetry, notCleanDetail+"; what was proved before: "+out.reason+" "+out.detail
		out.reason = "not_clean"
	case remains:
		out.facts.GuardRemains = true
		out.detail += "; guard_remains: the guard could not be taken away, so a start in this boot is refused"
	}
	return out
}

// faultExit waits for no worker, no session and no lock of the store, and closes
// nothing in order: the guard stays, and the kernel lets the volume's lock go
// when the process is gone.
func (e *processExit) faultExit(f flags, a *aFault) int {
	e.faulted = true
	// Nothing else is chosen from here on, and nobody waits for a choice.
	e.once.Do(func() { e.decision <- workspaceExit{code: exitWorkspaceRetry, reason: "not_clean"} })
	limit := time.NewTimer(time.Until(a.outcome.by))
	defer limit.Stop()
	select {
	case <-a.written:
	case <-limit.C:
	}
	held := a.outcome.timeUp()
	a.end.told(held)
	if !held {
		a.end.cut()
		a.back <- false
		return e.tell(f, workspaceExit{code: exitWorkspaceRetry, reason: "not_clean", detail: notCleanDetail})
	}
	a.back <- true
	<-time.After(faultAnswerTime)
	a.end.cut() // another call may hang in the disk, and then the process cannot end
	return e.tell(f, workspaceExit{code: 74, reason: "disk_fault_held",
		detail: "a write or sync of the volume's local disk failed; the volume is held and not opened again until a person looked at the disk and called release-hold"})
}

// tell writes the last line and the record of the end. It has a time of its own.
func (e *processExit) tell(f flags, out workspaceExit) int {
	<-beginExitDiagnostics(f, out, os.Stderr)
	return out.code
}

// holdOutcome is the one place where "written down in time" is decided, against
// one time that was set when the gate closed. The first of the two calls that
// decides wins; the timer and the supervisor may come late.
type holdOutcome struct {
	by time.Time // with the monotonic clock

	mu            sync.Mutex
	settled, held bool
}

func (o *holdOutcome) settle(held bool) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.settled {
		o.settled, o.held = true, held
	}
	return o.held
}

// written: the write has ended at, with err. The one who wrote calls it.
func (o *holdOutcome) written(at time.Time, err error) { o.settle(err == nil && at.Before(o.by)) }

// timeUp: the supervisor's clock has run out, or the write has ended. held says
// what was decided.
func (o *holdOutcome) timeUp() (held bool) { return o.settle(false) }
