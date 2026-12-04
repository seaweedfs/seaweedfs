//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDeleteNoRevokeKeepsTheTypedStdoutSeparate(t *testing.T) {
	for _, tc := range []struct {
		name, stdout, stderr string
		code                 int
		completed            bool
	}{
		{"completed-with-diagnostics", `{"volume":"v3-12345678","state":"deleted"}`, "layout: HEAD write level=INFO", 0, true},
		{"completed-retry-with-diagnostics", `{"volume":"v3-12345678","state":"deleted","already_deleted_roots":["old"]}`, "layout: HEAD write level=INFO", 0, true},
		{"malformed-success-is-not-completed", `not JSON`, "layout: HEAD write level=INFO", 0, false},
		{"refusal-retains-diagnostics", ``, "not_admitted: live until 2026-11-29T05:12:42Z", 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cli := filepath.Join(dir, "answer-cli")
			script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' '%s'\nprintf '%%s\\n' '%s' >&2\nexit %d\n", tc.stdout, tc.stderr, tc.code)
			if err := os.WriteFile(cli, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			env := &handoffEnv{h: &plannedHandoffHarness{dir: dir, cli: cli, t: t}, cluster: &w4WeedCluster{}}
			out, code := env.deleteNoRevoke(context.Background(), "v3", "del-v3")
			if code != tc.code || handoffDeleteCompleted(out) != tc.completed {
				t.Fatalf("exit%d completed%v; want exit%d completed%v: %s", code, handoffDeleteCompleted(out), tc.code, tc.completed, out)
			}
			if code == 0 && strings.TrimSpace(out) != tc.stdout {
				t.Fatalf("successful typed answer includes diagnostics: %q", out)
			}
			if code != 0 && !strings.Contains(out, tc.stderr) {
				t.Fatalf("refusal lost its reason: %q", out)
			}
		})
	}
}
