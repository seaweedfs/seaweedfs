package main_test

import (
	"encoding/json"
	"strings"
	"testing"
)

// stalledCutFailure reports whether a cut command's answer is the decoded
// terminal failure a cut gives when its no-progress window ends: exit 1 and
// a JSON answer whose code is cut_stalled. A harness error (-1), an unknown
// outcome (exit 3, outcome_unknown) or any text that does not decode is not.
func stalledCutFailure(rc int, out string) (string, bool) {
	if rc != 1 {
		return "", false
	}
	line, _, _ := strings.Cut(strings.TrimSpace(out), "\n")
	var a struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal([]byte(line), &a); err != nil {
		return "", false
	}
	return a.Code, a.Code == "cut_stalled"
}

func TestStalledCutFailureAcceptsOnlyTheDecodedStall(t *testing.T) {
	// Verbatim shape of the 12-24 answer (store down, after the restart).
	stalled := `{"apiVersion":1,"code":"cut_stalled","cutID":"FZ2IGVEQWBGYXQT446SRRFP6E5","message":"storage: capture copy: storage: capture upload: storage: chunk remote unavailable"}` + "\n"
	for _, c := range []struct {
		name string
		rc   int
		out  string
		want bool
	}{
		{"exit 1 cut_stalled", 1, stalled, true},
		{"harness error", -1, "context deadline exceeded", false},
		{"exit 3 outcome_unknown", 3, `{"apiVersion":1,"code":"outcome_unknown","message":"cut observation window or explicit deadline expired"}`, false},
		{"exit 1 another code", 1, `{"apiVersion":1,"code":"remote_full"}`, false},
		{"exit 1 not JSON", 1, "cut_stalled", false},
		{"exit 0", 0, stalled, false},
		{"exit 4 with cut_stalled text", 4, stalled, false},
	} {
		if _, ok := stalledCutFailure(c.rc, c.out); ok != c.want {
			t.Errorf("%s: %t; want %t", c.name, ok, c.want)
		}
	}
}
