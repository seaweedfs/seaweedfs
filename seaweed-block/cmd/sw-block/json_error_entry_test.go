package main

import (
	"encoding/json"
	"testing"
)

func TestJSONRefusalEntriesKeepLegacyFieldsAndExit(t *testing.T) {
	for _, tc := range []struct {
		name       string
		args       []string
		exit       int
		legacyCode string
	}{
		{"clean move", []string{"ops", "workspace", "move", "--json", "--unknown"}, 2, "InvalidArgument"},
		{"force move", []string{"ops", "workspace", "force-move", "--json", "--unknown"}, 2, "InvalidArgument"},
		{"force move flag order", []string{"ops", "workspace", "force-move", "--unknown", "--json"}, 2, "InvalidArgument"},
		{"finalize", []string{"cluster", "finalize-format", "--json", "--unknown"}, 1, ""},
		{"retire", []string{"cluster", "retire-host", "--json", "--unknown"}, 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, out, diag := runCLI(tc.args)
			var body struct {
				Code  string `json:"code"`
				Error *struct {
					Code      string `json:"code"`
					Retryable bool   `json:"retryable"`
					Message   string `json:"message"`
					ExitCode  int    `json:"exit_code"`
				} `json:"error"`
			}
			if err := json.Unmarshal([]byte(out), &body); err != nil {
				t.Fatalf("exit=%d stdout=%q stderr=%q: %v", code, out, diag, err)
			}
			if code != tc.exit || body.Code != tc.legacyCode || body.Error == nil || body.Error.Code != "bad_request" || body.Error.Retryable || body.Error.Message == "" || body.Error.ExitCode != tc.exit {
				t.Fatalf("exit=%d body=%+v stdout=%s stderr=%s", code, body, out, diag)
			}
		})
	}
}
