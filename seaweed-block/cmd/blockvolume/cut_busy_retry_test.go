package main_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// cutBusyCaptureHeld reads one 'sw-block ops chunk cut' answer: it is the
// busy answer a caller retries only when the command exited 4 with code
// cut_busy and reason capture_held (core/storage/chunk_manual_cut.go: another
// capture holds the lock; nothing was admitted). It returns that capture's
// cut id. Every other answer, the other busy reasons included
// (handles_full, detach_in_progress), is final.
func cutBusyCaptureHeld(stdout string, code int) (string, bool) {
	if code != 4 {
		return "", false
	}
	var a struct {
		Code   string `json:"code"`
		Reason string `json:"reason"`
		CutID  string `json:"cutID"`
	}
	if json.Unmarshal([]byte(strings.TrimSpace(stdout)), &a) != nil || a.Code != "cut_busy" || a.Reason != "capture_held" {
		return "", false
	}
	return a.CutID, true
}

// The two busy answers are verbatim from the Block12 process reds of
// 12-23 (T22 and StoreSyncRefusedThenRestored).
func TestCutBusyRetryClassifiesOnlyCaptureHeld(t *testing.T) {
	for _, c := range []struct {
		name, stdout string
		code         int
		id           string
		retry        bool
	}{
		{"T22's busy answer", `{"apiVersion":1,"code":"cut_busy","cutID":"UYZJXATNOZEZFAGSFYCDVTDPQ3","message":"storage: cut_busy: capture_held (UYZJXATNOZEZFAGSFYCDVTDPQ3)","reason":"capture_held","retryable":true}`, 4, "UYZJXATNOZEZFAGSFYCDVTDPQ3", true},
		{"StoreSync's busy answer", `{"apiVersion":1,"code":"cut_busy","cutID":"6FI4PEYL5GNNX3MF36S6WM3ZV3","message":"storage: cut_busy: capture_held (6FI4PEYL5GNNX3MF36S6WM3ZV3)","reason":"capture_held","retryable":true}` + "\n", 4, "6FI4PEYL5GNNX3MF36S6WM3ZV3", true},
		{"busy for a detach", `{"apiVersion":1,"code":"cut_busy","cutID":"X","reason":"detach_in_progress","retryable":true}`, 4, "", false},
		{"busy: handles full", `{"apiVersion":1,"code":"cut_busy","reason":"handles_full","retryable":true}`, 4, "", false},
		{"capture_held under another exit", `{"apiVersion":1,"code":"cut_busy","cutID":"X","reason":"capture_held"}`, 1, "", false},
		{"another refusal", `{"apiVersion":1,"code":"named_incarnation_mismatch","reason":"capture_held"}`, 4, "", false},
		{"not JSON", `cut_busy capture_held`, 4, "", false},
		{"taken", `{"apiVersion":1,"cutID":"Y","headGen":5}`, 0, "", false},
	} {
		id, retry := cutBusyCaptureHeld(c.stdout, c.code)
		if retry != c.retry || id != c.id {
			t.Errorf("%s: got (%q, %v); want (%q, %v)", c.name, id, retry, c.id, c.retry)
		}
	}
}

// cutAnswer is one ask of a cut: its output and exit code, or err when it
// could not be asked or its deadline ended first.
type cutAnswer struct {
	out, errOut string
	code        int
	err         error
}

// cutWithinBound asks run(ctx) again, a pause apart, only while the answer is
// the busy one capture_held; every ask gets the same ctx, the caller's bound.
// It returns the last answer and a failure, empty unless the bound ended
// first (still busy, or an answer that came only after it: waits.Poll refuses
// it) or an ask could not be made; the failure names the last holding cut,
// the busy answers and the time spent. Any other answer is final at once.
func cutWithinBound(ctx context.Context, pause time.Duration, run func(context.Context) cutAnswer, logf func(string, ...any)) (cutAnswer, string) {
	start := time.Now()
	var a cutAnswer
	var busy int
	var lastID string
	err := waits.Poll(ctx, "a cut not answered capture_held", pause, func(ctx context.Context) (bool, error) {
		a = run(ctx)
		if a.err != nil {
			return true, nil
		}
		id, retry := cutBusyCaptureHeld(a.out, a.code)
		if !retry {
			return true, nil
		}
		busy++
		lastID = id
		logf("CUT-BUSY: answer %d is cut_busy capture_held, held by cut %s, %s after the first ask; asking again", busy, id, time.Since(start).Round(time.Millisecond))
		return false, nil
	})
	spent := time.Since(start).Round(time.Millisecond)
	if busy > 0 {
		logf("CUT-BUSY: %d busy answers, %s waited in all; the last answer exit %d", busy, spent, a.code)
	}
	switch {
	case err != nil:
		return a, fmt.Sprintf("the bound ended after %s (%v); %d busy answers, the last holding cut %q; the last answer exit %d", spent, err, busy, lastID, a.code)
	case a.err != nil:
		return a, fmt.Sprintf("the ask failed after %s: %v; %d busy answers, the last holding cut %q", spent, a.err, busy, lastID)
	}
	return a, ""
}

// The retry loop against a scripted run: forced busy then success, a terminal
// refusal asked once, persistent busy and a success after the bound both
// failing at the bound.
func TestCutWithinBoundRetriesOnlyCaptureHeldInsideItsBound(t *testing.T) {
	busy := cutAnswer{out: `{"apiVersion":1,"code":"cut_busy","cutID":"HOLDER","reason":"capture_held","retryable":true}`, code: 4}
	taken := cutAnswer{out: `{"apiVersion":1,"cutID":"MINE","headGen":5}`}
	refused := cutAnswer{out: `{"apiVersion":1,"code":"named_incarnation_mismatch"}`, code: 4}
	script := func(answers ...cutAnswer) (func(context.Context) cutAnswer, *int) {
		n := new(int)
		return func(context.Context) cutAnswer {
			a := answers[min(*n, len(answers)-1)]
			*n++
			return a
		}, n
	}
	run := func(bound time.Duration, r func(context.Context) cutAnswer) (cutAnswer, string) {
		ctx, cancel := context.WithTimeout(context.Background(), bound)
		defer cancel()
		return cutWithinBound(ctx, time.Millisecond, r, t.Logf)
	}

	r, n := script(busy, busy, taken)
	if a, failure := run(10*time.Second, r); failure != "" || a.code != 0 || *n != 3 {
		t.Errorf("busy, busy, taken: got exit %d after %d asks, failure %q; want the take after 3 asks", a.code, *n, failure)
	}
	r, n = script(refused, taken)
	if a, failure := run(10*time.Second, r); failure != "" || a.code != 4 || *n != 1 {
		t.Errorf("a terminal refusal: got exit %d after %d asks, failure %q; want the refusal after 1 ask", a.code, *n, failure)
	}
	r, _ = script(busy)
	if _, failure := run(50*time.Millisecond, r); !strings.Contains(failure, "the bound ended") || !strings.Contains(failure, `"HOLDER"`) {
		t.Errorf("persistent busy: failure %q; want the bound's end naming the holding cut", failure)
	}
	late := func(ctx context.Context) cutAnswer {
		<-ctx.Done()
		return taken
	}
	if _, failure := run(50*time.Millisecond, late); !strings.Contains(failure, "the bound ended") {
		t.Errorf("a take answered after the bound: failure %q; want the bound's end, not a credited take", failure)
	}
	failed := func(context.Context) cutAnswer {
		return cutAnswer{code: -1, err: errors.New("its deadline ended first")}
	}
	if _, failure := run(10*time.Second, failed); !strings.Contains(failure, "the ask failed") {
		t.Errorf("an ask that could not be made: failure %q; want it named", failure)
	}
}

// headWriteLine is one 'layout: HEAD write level=INFO' line of a daemon log
// (core/frontend/chunkstore/layout_head_log.go); its session is
// layout.HeadWriteSession: the record's own, or the one it replaced.
var headWriteLine = regexp.MustCompile(`^(\d{4}/\d\d/\d\d \d\d:\d\d:\d\d\.\d+) layout: HEAD write level=INFO .* head_write=(\S+) session="([^"]*)" .* activity=(\S+) .* snapshots=(\d+)`)

// captureSession is one capture session of a daemon log: its begin and the
// end that names the same session.
type captureSession struct {
	id, end                 string
	snapsBefore, snapsAfter string
	began, ended            time.Time
}

// captureSessions reads a daemon log's HEAD writes. Clean is: at least one
// session-begin; every begin with a non-empty session id not already open;
// every end (commit, stop-abort, session-rollback) naming a non-empty id that
// is open, which it closes; no session left open; the last HEAD write activity
// idle. Anything else is the problem returned.
func captureSessions(log string) ([]captureSession, string) {
	var sessions []captureSession
	open := map[string]int{}
	last := ""
	for _, line := range strings.Split(log, "\n") {
		m := headWriteLine.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		at, err := time.ParseInLocation("2006/01/02 15:04:05.000000", m[1], time.Local)
		if err != nil {
			return sessions, "an unreadable time: " + m[1]
		}
		kind, id, activity, snaps := m[2], m[3], m[4], m[5]
		last = activity
		switch kind {
		case "session-begin":
			if id == "" {
				return sessions, "a session-begin at " + m[1] + " names no session"
			}
			if _, dup := open[id]; dup {
				return sessions, "session " + id + " begun twice"
			}
			open[id] = len(sessions)
			sessions = append(sessions, captureSession{id: id, began: at, snapsBefore: snaps})
		case "commit", "stop-abort", "session-rollback":
			if id == "" {
				return sessions, "a " + kind + " at " + m[1] + " names no session: its end is not evidence of any begin"
			}
			i, ok := open[id]
			if !ok {
				return sessions, "a " + kind + " at " + m[1] + " ends session " + id + ", which no open begin names"
			}
			delete(open, id)
			sessions[i].end, sessions[i].ended, sessions[i].snapsAfter = kind, at, snaps
		}
	}
	if len(sessions) == 0 {
		return nil, "no capture session began"
	}
	for _, s := range sessions {
		if s.end == "" {
			return sessions, "session " + s.id + " begun at " + s.began.Format("15:04:05.000") + " has no end naming it"
		}
	}
	if last != "idle" {
		return sessions, "the last HEAD write has activity " + last
	}
	return sessions, ""
}

func TestCaptureSessionsPairsEachEndWithItsBegin(t *testing.T) {
	w := func(at, kind, session, activity, snaps string) string {
		return "2026/12/23 23:23:" + at + " layout: HEAD write level=INFO volume=\"v\" volume_id=v gen=1->2 head_write=" + kind + " session=\"" + session + "\" epoch=1 holder=\"s1/r1\" claim=\"c\" activity=" + activity + " state= current=\"\" position=0 snapshots=" + snaps + " dependents=0 took_ms=1.0"
	}
	claim := w("45.911879", "claim", "", "idle", "0")
	beginA := w("46.685567", "session-begin", "s-3", "snap", "0")
	for _, c := range []struct {
		name  string
		lines []string
		want  string // "" clean, else a substring of the problem
	}{
		{"begin, its own commit, idle", []string{claim, beginA, w("47.000000", "commit", "s-3", "idle", "1")}, ""},
		{"two sessions in turn", []string{beginA, w("47.000000", "commit", "s-3", "idle", "1"), w("48.000000", "session-begin", "s-4", "cut", "1"), w("49.000000", "session-rollback", "s-4", "idle", "1")}, ""},
		{"begin A, commit B", []string{beginA, w("47.000000", "commit", "s-9", "idle", "1")}, "which no open begin names"},
		{"a lone idle claim", []string{claim}, "no capture session began"},
		{"an end naming no session", []string{beginA, w("47.000000", "commit", "", "idle", "1")}, "names no session"},
		{"a begin never ended", []string{claim, beginA}, "has no end naming it"},
		{"ended, then busy again", []string{beginA, w("47.000000", "commit", "s-3", "idle", "1"), w("48.000000", "update", "", "snap", "1")}, "activity snap"},
	} {
		sessions, problem := captureSessions(strings.Join(c.lines, "\n") + "\n")
		if c.want == "" && problem != "" || c.want != "" && !strings.Contains(problem, c.want) {
			t.Errorf("%s: problem %q; want %q", c.name, problem, c.want)
		}
		if c.want == "" && c.name == "begin, its own commit, idle" && (len(sessions) != 1 || sessions[0].snapsAfter != "1" || sessions[0].ended.Sub(sessions[0].began) != 314433*time.Microsecond) {
			t.Errorf("%s: sessions %+v; want s-3 with its duration and snapshots 0->1", c.name, sessions)
		}
	}
}
