package main

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// THE RULE: A NAMED PROCESS
// EXITS 0 ONLY BY ITS STOP's OWN VERDICT "COVERED" OR BY A SEAL (a detach).
// Nothing rewrites another decision to 0. The overlap: a stop signal has
// arrived, and before the stop's final cut decides, something else decides a
// nonzero exit (the watcher sees the binding lost, a fence latches). That
// decision stands, and the final cut is not run.
func TestANamedProcessExitsZeroOnlyByCoverageOrASeal(t *testing.T) {
	prev := namedStopLimit
	namedStopLimit = 100 * time.Millisecond
	t.Cleanup(func() { namedStopLimit = prev })
	named := flags{namedVolume: "n", volumeID: "n"}
	stopped, signal := context.WithCancel(context.Background())
	signal() // the stop signal has arrived
	for name, c := range map[string]struct {
		ctx    context.Context
		decide func(e *processExit)
		want   int
	}{
		"a signal, then the binding is lost":   {stopped, func(e *processExit) { e.choose(workspaceExit{code: exitWorkspaceRetry, reason: "binding_lost"}) }, exitWorkspaceRetry},
		"a signal, then a fence latches":       {stopped, func(e *processExit) { e.choose(workspaceExit{code: exitWorkspaceSuperseded, reason: "head_fenced"}) }, exitWorkspaceSuperseded},
		"a signal, then the detach's seal":     {stopped, func(e *processExit) { namedDetachedExit(e, named)("id,7") }, 0},
		"a signal, the stop's cut covers":      {stopped, func(e *processExit) { e.choose(namedStopExit(durable.StopCutCovered, nil)) }, 0},
		"a signal, the work ends undecided":    {stopped, func(e *processExit) {}, exitWorkspaceRetry},
		"no signal, the work ends undecided":   {context.Background(), func(e *processExit) {}, exitWorkspaceRetry},
		"no signal, the binding is lost first": {context.Background(), func(e *processExit) { e.choose(workspaceExit{code: exitWorkspaceRetry, reason: "binding_lost"}) }, exitWorkspaceRetry},
	} {
		cut := &fakeStopCutter{verdict: durable.StopCutCovered}
		code := superviseProcessFor(c.ctx, named, func(e *processExit) int {
			c.decide(e)
			namedStopCut(e, cut, named, time.Now().Add(time.Second)) // the run function's step before the provider closes
			return 0
		})
		decided := name != "a signal, the work ends undecided" && name != "no signal, the work ends undecided"
		if !decided { // nothing decided before the step: here the step's cut decides (covered)
			if code != 0 || cut.calls != 1 {
				t.Errorf("%s, then the stop's cut covers: exit %d after %d cuts; want 0 after one", name, code, cut.calls)
			}
			code = superviseProcessFor(c.ctx, named, func(e *processExit) int { return 0 }) // and with no cut at all
		} else if cut.calls != 0 {
			t.Errorf("%s: the final cut ran %d times after the exit was decided", name, cut.calls)
		}
		if code != c.want {
			t.Errorf("%s: the named process exited %d; want %d", name, code, c.want)
		}
	}
	// An unnamed process is as it was: a signal's exit is 0 whatever is decided after it.
	code := superviseProcessFor(stopped, flags{volumeID: "v"}, func(e *processExit) int {
		<-e.done
		e.choose(workspaceExit{code: exitWorkspaceRetry, reason: "binding_lost"})
		return 0
	})
	if code != 0 {
		t.Errorf("an unnamed process on a signal exited %d; want 0 as before", code)
	}
}

// COVERED, THEN A STUCK CLOSE. The stop's
// final cut was confirmed and the exit is 0; then the provider's close does
// not return. The process still ends, with 0, inside the unit's stop budget:
// the worst case, a final cut that took its whole limit (20 s) and then this
// bounded finish, stays under the unit's 30 s.
func TestANamedCoveredStopWithAStuckCloseStillExitsZeroInTime(t *testing.T) {
	stopped, signal := context.WithCancel(context.Background())
	signal()
	stuck := make(chan struct{})
	t.Cleanup(func() { close(stuck) })
	ended := make(chan int, 1)
	start := time.Now()
	go func() {
		ended <- superviseProcessFor(stopped, flags{namedVolume: "n", volumeID: "n"}, func(e *processExit) int {
			e.choose(namedStopExit(durable.StopCutCovered, nil))
			<-stuck // the close that never returns
			return 0
		})
	}()
	select {
	case code := <-ended:
		if took := time.Since(start); code != 0 || namedStopLimit+took >= 30*time.Second {
			t.Fatalf("exit %d, %s after the covered verdict; want 0, and the limit %s plus this under the unit's 30 s", code, took, namedStopLimit)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("a covered stop whose close is stuck is still running 15 s after its verdict: the process waits for ever")
	}
}
