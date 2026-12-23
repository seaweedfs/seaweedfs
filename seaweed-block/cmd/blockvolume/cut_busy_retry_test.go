package main_test

import (
	"encoding/json"
	"strings"
	"testing"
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
