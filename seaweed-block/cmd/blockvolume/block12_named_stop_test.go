package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A named volume's graceful stop EXITS BY ITS FINAL CUT's
// VERDICT. Covered: the stop's exit 0. Not covered: the exit says ONE OF TWO
// THINGS, never "aborted" by guess, and it is not 0: NOT COMMITTED, PROVED,
// or UNFINISHED, OUTCOME UNKNOWN; a stop that does not finish within its
// limit cannot prove a non-commit, so it is OUTCOME UNKNOWN. Each reason is
// registered with its status.
func TestANamedStopExitsByItsFinalCutsVerdict(t *testing.T) {
	covered := namedStopExit(durable.StopCutCovered, nil)
	if covered.code != 0 || covered.reason != "stop_covered" {
		t.Fatalf("covered: exit %d %s; want the claim, 0 stop_covered", covered.code, covered.reason)
	}
	for name, c := range map[string]struct {
		out    workspaceExit
		reason string
		says   string
	}{
		"the commit was never issued":          {namedStopExit(durable.StopCutNotCommitted, errors.New("context deadline exceeded")), "stop_not_committed", "NOT COMMITTED, PROVED"},
		"the commit's outcome is unknown":      {namedStopExit(durable.StopCutOutcomeUnknown, storage.ErrChunkCASOutcomeUnknown), "stop_outcome_unknown", "UNFINISHED, OUTCOME UNKNOWN"},
		"the stop did not finish in its limit": {namedStopLimitExit(), "stop_outcome_unknown", "UNFINISHED, OUTCOME UNKNOWN"},
	} {
		if c.out.code != exitWorkspaceRetry || c.out.reason != c.reason || !strings.Contains(c.out.detail, c.says) || strings.Contains(strings.ToLower(c.out.detail), "abort") {
			t.Errorf("%s: exit %d %s %q; want %d %s saying %q and never \"aborted\"", name, c.out.code, c.out.reason, c.out.detail, exitWorkspaceRetry, c.reason, c.says)
		}
		if got, ok := holderExitReasons[c.reason]; !ok || got != exitWorkspaceRetry {
			t.Errorf("%s: reason %q registered %t with status %d; want %d", name, c.reason, ok, got, exitWorkspaceRetry)
		}
	}
}

// On a stop signal a NAMED process does not exit "signal, 0" at once: the
// exit is its stop's verdict. An unnamed process is as it was.
func TestANamedProcessWaitsForItsStopsVerdictOnASignal(t *testing.T) {
	stopped, signal := context.WithCancel(context.Background())
	signal() // the stop signal has arrived
	named := flags{namedVolume: "n", volumeID: "n"}
	for name, c := range map[string]struct {
		verdict durable.StopCutVerdict
		want    int
	}{"covered": {durable.StopCutCovered, 0}, "not committed": {durable.StopCutNotCommitted, exitWorkspaceRetry}, "outcome unknown": {durable.StopCutOutcomeUnknown, exitWorkspaceRetry}} {
		code := superviseProcessFor(stopped, named, func(e *processExit) int {
			if lease, _ := waitWorkspaceStop(e, named, nil, nil, nil); lease != nil {
				t.Error("a named stop produced a lease request")
			}
			select {
			case <-e.done:
				t.Errorf("%s: the exit was decided at the signal, before the stop's final cut", name)
			default:
			}
			e.choose(namedStopExit(c.verdict, errors.New("the cut's error")))
			return 0
		})
		if code != c.want {
			t.Errorf("%s: the named process exited %d; want %d", name, code, c.want)
		}
	}
	code := superviseProcessFor(stopped, flags{volumeID: "v"}, func(e *processExit) int {
		<-e.done
		e.choose(workspaceExit{code: exitWorkspaceRetry, reason: "stop_not_committed"})
		return 0
	})
	if code != 0 {
		t.Errorf("an unnamed process on a signal exited %d; want 0, decided at the signal as before", code)
	}
}

// A named stop that does not finish within its limit (a join that never
// returns) still ends the process, with the limit's exit.
func TestANamedStopThatDoesNotFinishEndsAtItsLimit(t *testing.T) {
	prev := namedStopLimit
	namedStopLimit = 100 * time.Millisecond
	t.Cleanup(func() { namedStopLimit = prev })
	stopped, signal := context.WithCancel(context.Background())
	signal()
	ended := make(chan int, 1)
	go func() {
		ended <- superviseProcessFor(stopped, flags{namedVolume: "n", volumeID: "n"}, func(e *processExit) int {
			<-e.done // the stop phase never decides; it returns only once the limit decided
			return 0
		})
	}()
	select {
	case code := <-ended:
		if code != exitWorkspaceRetry {
			t.Fatalf("exit %d; want %d: the limit's exit", code, exitWorkspaceRetry)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("a named stop that never decides is still running 15 s after the signal: its limit (100 ms here, plus the grace) did not end it")
	}
}

type fakeStopCutter struct {
	verdict durable.StopCutVerdict
	err     error
	calls   int
	volume  string
	left    time.Duration // of the stop's limit, when the cut was asked
}

func (c *fakeStopCutter) StopCutVolume(ctx context.Context, volumeID string) (durable.StopCutVerdict, storage.ChunkCutResult, error) {
	c.calls++
	c.volume = volumeID
	if d, ok := ctx.Deadline(); ok {
		c.left = time.Until(d)
	}
	return c.verdict, storage.ChunkCutResult{}, c.err
}

// The stop's final cut runs ONCE, under the stop's deadline, and decides the
// exit; when the exit was already decided by something else (a fence, a
// detach), no cut runs.
func TestANamedStopRunsItsFinalCutOnceAndDecidesTheExit(t *testing.T) {
	f := flags{namedVolume: "n1", volumeID: "n1"}
	e := newProcessExit(context.Background())
	cut := &fakeStopCutter{verdict: durable.StopCutOutcomeUnknown, err: storage.ErrChunkCASOutcomeUnknown}
	namedStopCut(e, cut, f, time.Now().Add(20*time.Second))
	out := <-e.decision
	if cut.calls != 1 || cut.volume != "n1" || cut.left <= 0 || cut.left > 20*time.Second {
		t.Fatalf("the final cut was asked %d times for %q with %s left; want once, n1, inside the stop's limit", cut.calls, cut.volume, cut.left)
	}
	if out.code != exitWorkspaceRetry || out.reason != "stop_outcome_unknown" {
		t.Fatalf("exit %d %s; want the cut's verdict (75 stop_outcome_unknown)", out.code, out.reason)
	}
	decided := newProcessExit(context.Background())
	decided.choose(workspaceExit{code: exitWorkspaceSuperseded, reason: "head_fenced"})
	skipped := &fakeStopCutter{}
	namedStopCut(decided, skipped, f, time.Now().Add(20*time.Second))
	if out := <-decided.decision; skipped.calls != 0 || out.reason != "head_fenced" {
		t.Fatalf("after an exit decided by a fence the stop asked for %d cuts and the exit is %s; want none, head_fenced", skipped.calls, out.reason)
	}
}
