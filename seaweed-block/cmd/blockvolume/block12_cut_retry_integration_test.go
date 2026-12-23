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
// for a Block12 process test. While the answer is the busy one that only says
// another capture holds the lock (cutBusyCaptureHeld), it asks again after a
// short pause, inside the caller's own --timeout; each busy answer is logged
// with the holding capture's cut id, and the total wait. Any other answer
// returns at once, so a refusal a test asserts is never retried into a take.
// Still busy at the bound, the helper FAILS the test with the last holding
// cut's id: a capture that never ends is a red by itself.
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
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()
	var out, errOut string
	var code, busy int
	var lastID string
	err := waits.Poll(ctx, "a cut not answered capture_held", 250*time.Millisecond, func(context.Context) (bool, error) {
		out, errOut, code = h.run(t, args...)
		id, retry := cutBusyCaptureHeld(out, code)
		if !retry {
			return true, nil
		}
		busy++
		lastID = id
		t.Logf("CUT-BUSY: answer %d is cut_busy capture_held, held by cut %s, %s after the first ask; asking again", busy, id, time.Since(start).Round(time.Millisecond))
		return false, nil
	})
	if busy > 0 {
		t.Logf("CUT-BUSY: %d busy answers, %s waited in all; the last answer exit %d", busy, time.Since(start).Round(time.Millisecond), code)
	}
	if _, still := cutBusyCaptureHeld(out, code); still && err != nil {
		t.Fatalf("CUT-BUSY: the cut was still answered capture_held at its bound %s (%d busy answers); the last holding cut %s never released the capture", bound, busy, lastID)
	}
	return out, errOut, code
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
