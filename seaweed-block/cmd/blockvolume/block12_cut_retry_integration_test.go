//go:build subprocess && chunkstore_integration

package main_test

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"strings"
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

// headWriteLine is one 'layout: HEAD write level=INFO' line of a daemon log.
var headWriteLine = regexp.MustCompile(`^(\d{4}/\d\d/\d\d \d\d:\d\d:\d\d\.\d+) layout: HEAD write level=INFO .* head_write=(\S+) session="([^"]*)" .* activity=(\S+) .* snapshots=(\d+)`)

// requireCaptureSessionsClosed reads d's log until every capture session it
// began (head_write=session-begin) has its own end, a commit, a stop-abort or a
// session-rollback, and the last HEAD write has activity idle; within d it
// fails naming the session still open. Each session is logged with its end,
// its duration and the snapshot count across it (0 -> 1 at its commit: the
// session was a snapshot).
func requireCaptureSessionsClosed(t *testing.T, d *daemon, within time.Duration) {
	t.Helper()
	type session struct {
		id, end, snaps string
		began, ended   time.Time
	}
	var sessions []session
	var lastActivity string
	read := func() (open string) {
		sessions, lastActivity = nil, ""
		data, err := os.ReadFile(d.log)
		if err != nil {
			return fmt.Sprintf("the log: %v", err)
		}
		for _, line := range strings.Split(string(data), "\n") {
			m := headWriteLine.FindStringSubmatch(line)
			if m == nil {
				continue
			}
			at, err := time.ParseInLocation("2006/01/02 15:04:05.000000", m[1], time.Local)
			if err != nil {
				continue
			}
			kind, id, activity, snaps := m[2], m[3], m[4], m[5]
			lastActivity = activity
			switch {
			case kind == "session-begin":
				sessions = append(sessions, session{id: id, began: at, snaps: snaps})
			case (kind == "commit" || kind == "session-rollback" || kind == "stop-abort") && len(sessions) > 0 && sessions[len(sessions)-1].end == "":
				s := &sessions[len(sessions)-1]
				s.end, s.ended, s.snaps = kind, at, s.snaps+"->"+snaps
			}
		}
		for _, s := range sessions {
			if s.end == "" {
				return "session " + s.id + " begun at " + s.began.Format("15:04:05.000") + " has no commit or rollback"
			}
		}
		if lastActivity != "idle" {
			return "the last HEAD write has activity " + lastActivity
		}
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), within)
	defer cancel()
	var open string
	if waits.Poll(ctx, "every capture session ended", 250*time.Millisecond, func(context.Context) (bool, error) {
		open = read()
		return open == "", nil
	}) != nil {
		t.Fatalf("CAPTURE-SESSIONS: after %s: %s", within, open)
	}
	for _, s := range sessions {
		t.Logf("CAPTURE-SESSIONS: %s began %s, %s after %s, snapshots %s", s.id, s.began.Format("15:04:05.000"), s.end, s.ended.Sub(s.began).Round(time.Millisecond), s.snaps)
	}
	t.Logf("CAPTURE-SESSIONS: %d sessions, each ended; the record ends with activity idle", len(sessions))
}
