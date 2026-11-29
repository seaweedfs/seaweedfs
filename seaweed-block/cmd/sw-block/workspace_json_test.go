package main

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestWorkspaceForceMoveJSONGoldenAnswers(t *testing.T) {
	for _, tc := range []struct {
		name          string
		dry, admitted bool
		want          string
		exit          int
	}{
		{"preview-refused", true, false, `{"admitted":false,"until":"2026-11-21T01:05:00Z","code":"FailedPrecondition"}` + "\n", 0},
		{"preview-admitted", true, true, `{"admitted":true,"until":"","code":""}` + "\n", 0},
		{"move-refused", false, false, `{"admitted":false,"until":"2026-11-21T01:05:00Z","code":"FailedPrecondition"}` + "\n", 1},
		{"move-issued", false, true, `{"admitted":true,"until":"","code":"","move_id":"req-1"}` + "\n", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			preview := &control.WorkspaceMovePreview{Admitted: tc.admitted, MasterTimeNs: wsLostUntil.Add(-time.Minute).UnixNano(), LostUntilNs: wsLostUntil.UnixNano(), Reason: "this reason is not a machine-readable verdict"}
			f := &fakeWorkspace{status: wsHolder(), preview: preview, move: func(q *control.WorkspaceMove) (*control.WorkspaceGrant, error) {
				if !tc.admitted {
					return nil, status.Error(codes.FailedPrecondition, "forced move admitted (misleading prose)")
				}
				return wsGrant(q), nil
			}}
			addr, _ := startFakeWorkspace(t, f)
			extra := []string{"--confirm-forced", "vol@3", "--json"}
			if tc.dry {
				extra = append(extra, "--dry-run")
			}
			code, out, errs := runCLI(forceMoveArgs(addr, extra...))
			if code != tc.exit || out != tc.want {
				t.Fatalf("exit=%d stdout=%q stderr=%q; want exit=%d stdout=%q", code, out, errs, tc.exit, tc.want)
			}
			if tc.dry && f.n("MoveWorkspace") != 0 {
				t.Fatal("preview sent a move")
			}
		})
	}
}
