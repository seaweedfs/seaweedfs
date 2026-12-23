package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// THE GRACEFUL STOP of a named volume's process (Block 1.2).
// On a stop signal the process closes guest admission, runs ONE
// final cut (the ordinary cut: the record stays Live and names this copy) and
// exits by that cut's verdict: 0 only when every acknowledged write is
// covered by a committed image of the record.

// namedStopLimit bounds the whole phase before the provider's close, from
// the signal: the final cut gets what is left of it. It sits inside a unit's
// stop budget (TimeoutStopSec 30 s), so the process ends by itself before the
// unit kills it. A var only so a test can shorten it.
var namedStopLimit = 20 * time.Second

// namedStopGrace is how long past namedStopLimit the process supervisor
// waits for the stop's own verdict before it decides by the limit.
const namedStopGrace = 2 * time.Second

// namedZeroClaims are the only reasons by which a named volume's process
// exits 0: the stop's final cut was confirmed (every acknowledged write is in
// a committed image of the record), or a detach's seal was confirmed. Each is
// produced by one exit literal (TestANamedZeroExitIsProducedAtOnePlaceEach).
var namedZeroClaims = map[string]bool{"stop_covered": true, "named_detached": true}

// namedStopExit is the exit a named stop's final cut decides. Covered is the
// claim stop_covered, exit 0. Otherwise it is restartable (75: the acknowledged writes
// are in the local log; the next start serves them by rule 4 and its cuts
// cover them) and its line says one of two things, never a guess.
func namedStopExit(v durable.StopCutVerdict, err error) workspaceExit {
	switch v {
	case durable.StopCutCovered:
		return workspaceExit{reason: "stop_covered"}
	case durable.StopCutOutcomeUnknown:
		return workspaceExit{code: exitWorkspaceRetry, reason: "stop_outcome_unknown",
			detail: fmt.Sprintf("the stop's final cut: UNFINISHED, OUTCOME UNKNOWN: its commit was issued and no answer settled it (it may have landed, or land later): %v; the acknowledged writes are in the local log: start it again on this disk", err)}
	}
	return workspaceExit{code: exitWorkspaceRetry, reason: "stop_not_committed",
		detail: fmt.Sprintf("the stop's final cut: NOT COMMITTED, PROVED: its commit was never issued or the store refused it: %v; the record holds no image from this stop (its generation may have moved: the cut's session may have opened) and the acknowledged writes are in the local log: start it again on this disk", err)}
}

// namedStopLimitExit is the exit of a named stop that did not finish within
// namedStopLimit: nothing proves its commit was not issued.
func namedStopLimitExit() workspaceExit {
	return workspaceExit{code: exitWorkspaceRetry, reason: "stop_outcome_unknown",
		detail: fmt.Sprintf("the stop did not finish within its limit of %s: UNFINISHED, OUTCOME UNKNOWN: its final commit may have been issued; the acknowledged writes are in the local log: start it again on this disk", namedStopLimit)}
}

// namedStopUndecidedExit is the exit of a named process that would end with
// status 0 by reason (not a claim): no verdict says its writes are covered.
func namedStopUndecidedExit(reason string) workspaceExit {
	return workspaceExit{code: exitWorkspaceRetry, reason: "stop_outcome_unknown",
		detail: fmt.Sprintf("the process ended (%s) with no confirmed final cut and no seal: UNFINISHED, OUTCOME UNKNOWN: nothing shows the acknowledged writes covered; they are in the local log: start it again by name on this disk", reason)}
}

// stopCutter is the part of the durable provider a named stop uses.
type stopCutter interface {
	StopCutVolume(ctx context.Context, volumeID string) (durable.StopCutVerdict, storage.ChunkCutResult, error)
}

// namedStopCut runs a named volume's final cut and decides the exit by it.
// It is called once guest admission is closed, before the provider closes;
// deadline is the stop's limit, counted from the signal. An exit already
// decided by something else (a fence, a detach) is left alone: no cut runs.
func namedStopCut(e *processExit, dp stopCutter, f flags, deadline time.Time) {
	select {
	case <-e.done:
		return
	default:
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	started := time.Now()
	v, _, err := dp.StopCutVolume(ctx, f.volumeID)
	out := namedStopExit(v, err)
	fmt.Fprintf(os.Stderr, "blockvolume: stop: named volume %s: the final cut took %.2f s: %s\n", f.namedVolume, time.Since(started).Seconds(), map[bool]string{true: "COVERED: every acknowledged write is in a committed image; the record stays Live", false: out.detail}[v == durable.StopCutCovered])
	e.choose(out)
}
