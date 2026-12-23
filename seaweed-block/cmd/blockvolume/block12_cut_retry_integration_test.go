//go:build subprocess && chunkstore_integration

package main_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// cutRetryingBusy runs one explicit 'sw-block ops chunk cut' (args from "ops")
// for a Block12 process test, through cutWithinBound: every ask runs under the
// caller's own --timeout (one deadline for all asks, no fresh one per ask),
// only the busy answer capture_held is asked again, and a bound that ends -
// still busy, or an answer that came after it - fails the test with t.Errorf
// (safe off the test goroutine, and seen even where the return is ignored),
// naming the last holding cut and the time spent; the code returned is then -1.
func (h *plannedHandoffHarness) cutRetryingBusy(t *testing.T, args ...string) (string, string, int) {
	t.Helper()
	bound := 60 * time.Second
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "--timeout" {
			if d, err := time.ParseDuration(args[i+1]); err == nil {
				bound = d
			}
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()
	a, failure := cutWithinBound(ctx, 250*time.Millisecond, func(ctx context.Context) cutAnswer {
		out, errOut, code, err := h.runCtx(ctx, t, args...)
		return cutAnswer{out: out, errOut: errOut, code: code, err: err}
	}, t.Logf)
	if failure != "" {
		t.Errorf("CUT-BUSY: sw-block %q under its bound %s: %s", args, bound, failure)
		return a.out, a.errOut, -1
	}
	return a.out, a.errOut, a.code
}

// requireCaptureSessionsClosed reads d's log until captureSessions finds it
// clean - at least one capture session, each begin paired with its own end by
// session id, the last HEAD write activity idle - or fails after within with
// what it found. Each session is logged with its end, duration and the
// snapshot count across it (0 -> 1 at its commit: the session was a snapshot).
func requireCaptureSessionsClosed(t *testing.T, d *daemon, within time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), within)
	defer cancel()
	var sessions []captureSession
	var problem string
	if waits.Poll(ctx, "every capture session ended", 250*time.Millisecond, func(context.Context) (bool, error) {
		data, err := os.ReadFile(d.log)
		if err != nil {
			problem = fmt.Sprintf("the log: %v", err)
			return false, nil
		}
		sessions, problem = captureSessions(string(data))
		return problem == "", nil
	}) != nil {
		t.Fatalf("CAPTURE-SESSIONS: after %s: %s", within, problem)
	}
	for _, s := range sessions {
		t.Logf("CAPTURE-SESSIONS: %s began %s, %s after %s, snapshots %s->%s", s.id, s.began.Format("15:04:05.000"), s.end, s.ended.Sub(s.began).Round(time.Millisecond), s.snapsBefore, s.snapsAfter)
	}
	t.Logf("CAPTURE-SESSIONS: %d sessions, each ended by its own id; the record ends with activity idle", len(sessions))
}
