package main_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
