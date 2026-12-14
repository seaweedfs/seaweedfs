package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// A clean stop (a signal) ends the lease worker's stop request with the
// process: its cancelled stop is not a closeout failure and prints none,
// and the exit stays the signal's. Control: any other closeout error, and
// a cancelled stop without a signal, still print the closeout line.
func TestACleanStopLogsNoCancelledCloseout(t *testing.T) {
	var log bytes.Buffer
	old := closeoutLog
	closeoutLog = &log
	t.Cleanup(func() { closeoutLog = old })

	cancelled := fmt.Errorf("workspace lease fenced (revoked): stop failed: %w", context.Canceled)
	run := func(signal bool, err error) workspaceExit {
		log.Reset()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		e := newProcessExit(ctx)
		if signal {
			cancel()
		}
		done := make(chan error, 1)
		done <- err
		finishWorkspaceLease(e, flags{}, nil, done)
		return <-e.decision
	}

	if out := run(true, cancelled); log.Len() != 0 || out.reason != "signal" {
		t.Fatalf("signal + cancelled stop: logged %q, exit %+v; want no line and reason signal", log.String(), out)
	}
	if run(true, errors.New("ack refused")); !strings.Contains(log.String(), "blockvolume: workspace lease closeout: ack refused") {
		t.Fatalf("signal + another error: logged %q; want the closeout line", log.String())
	}
	if run(false, cancelled); !strings.Contains(log.String(), "blockvolume: workspace lease closeout:") {
		t.Fatalf("no signal + cancelled stop: logged %q; want the closeout line", log.String())
	}
}
