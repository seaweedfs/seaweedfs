package main

import (
	"encoding/json"
	"strings"
	"testing"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func cleanMoveArgs(addr string, extra ...string) []string {
	return append([]string{"ops", "workspace", "move", "--clean", "--master", addr, "--volume", "vol", "--replica", "r1", "--epoch", "3", "--request-id", "clean-1", "--target-host", "node-b", "--target-data", "10.0.0.2:3260", "--target-ctrl", "10.0.0.2:9100"}, extra...)
}

func cleanGrant(q *control.WorkspaceMove) *control.WorkspaceGrant {
	g := wsGrant(q)
	g.Kind, g.LostRange = "clean", nil
	return g
}

// Existing M2 Acked -> Moved (clean), INV-WS-CLEAN-MOVE-001.
func TestWorkspaceCleanMoveSendsOnlyTheExplicitCleanRequest(t *testing.T) {
	f := &fakeWorkspace{move: func(q *control.WorkspaceMove) (*control.WorkspaceGrant, error) {
		if q.GetKind() != "clean" || q.GetForce() || q.GetVolumeId() != "vol" || q.GetRequestId() != "clean-1" || q.GetExpectedReplicaId() != "r1" || q.GetExpectedEpoch() != 3 || q.GetTargetReplicaId() != "r1" || q.GetTargetServerId() != "node-b" || q.GetTargetDataAddr() != "10.0.0.2:3260" || q.GetTargetCtrlAddr() != "10.0.0.2:9100" {
			t.Errorf("clean request=%+v", q)
		}
		return cleanGrant(q), nil
	}}
	addr, _ := startFakeWorkspace(t, f)
	for i := 0; i < 2; i++ {
		code, out, errOut := runCLI(cleanMoveArgs(addr))
		if code != wsExitOK || !strings.Contains(out, "clean move issued") || !strings.Contains(out, "clean-1") || !strings.Contains(out, "start") || strings.Contains(out, "no loss") {
			t.Fatalf("exit=%d out=%q err=%q", code, out, errOut)
		}
	}
	if f.total() != 2 || f.n("MoveWorkspace") != 2 {
		t.Fatalf("unexpected orchestration calls=%d", f.total())
	}
}

func TestWorkspaceCleanMoveRefusesBadInputBeforeDial(t *testing.T) {
	f := &fakeWorkspace{}
	addr, dials := startFakeWorkspace(t, f)
	for _, extra := range [][]string{{"--clean=false"}, {"--master", ""}, {"--volume", ""}, {"--replica", ""}, {"--epoch", "0"}, {"--request-id", ""}, {"--target-host", ""}, {"--target-data", ""}, {"--target-ctrl", ""}, {"--timeout", "0s"}, {"--force"}, {"unexpected"}} {
		if code, _, _ := runCLI(cleanMoveArgs(addr, extra...)); code != wsExitRefusedLocally || *dials != 0 || f.total() != 0 {
			t.Fatalf("%v: exit=%d dials=%d calls=%d", extra, code, *dials, f.total())
		}
	}
}

func TestWorkspaceCleanMoveRejectsMismatchedGrant(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*control.WorkspaceGrant)
	}{
		{"unissued", func(g *control.WorkspaceGrant) { g.Issued = false }},
		{"forced", func(g *control.WorkspaceGrant) { g.Kind = "forced" }},
		{"request", func(g *control.WorkspaceGrant) { g.RequestId = "other" }},
		{"volume", func(g *control.WorkspaceGrant) { g.VolumeId = "other" }},
		{"replica", func(g *control.WorkspaceGrant) { g.OldReplicaId = "other" }},
		{"old_epoch", func(g *control.WorkspaceGrant) { g.OldEpoch++ }},
		{"target_replica", func(g *control.WorkspaceGrant) { g.NewReplicaId = "other" }},
		{"target_host", func(g *control.WorkspaceGrant) { g.NewHost = "other" }},
		{"new_epoch", func(g *control.WorkspaceGrant) { g.NewEpoch = g.OldEpoch }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeWorkspace{move: func(q *control.WorkspaceMove) (*control.WorkspaceGrant, error) {
				g := cleanGrant(q)
				tc.edit(g)
				return g, nil
			}}
			addr, _ := startFakeWorkspace(t, f)
			code, out, errOut := runCLI(cleanMoveArgs(addr))
			if code != wsExitUnknown || out != "" || !strings.Contains(errOut, "SAME --request-id clean-1") {
				t.Fatalf("exit=%d out=%q err=%q", code, out, errOut)
			}
		})
	}
}

func TestWorkspaceCleanMovePreservesRefusalAndUnknown(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want int
	}{
		{"unsealed_or_no_ack", status.Error(codes.FailedPrecondition, "HEAD not sealed or acknowledgement missing"), wsExitRefused},
		{"lost_reply", status.Error(codes.Unavailable, "reply lost"), wsExitUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeWorkspace{move: func(*control.WorkspaceMove) (*control.WorkspaceGrant, error) { return nil, tc.err }}
			addr, _ := startFakeWorkspace(t, f)
			code, out, errOut := runCLI(cleanMoveArgs(addr))
			if code != tc.want || out != "" || (tc.want == wsExitUnknown && !strings.Contains(errOut, "SAME --request-id clean-1")) {
				t.Fatalf("exit=%d out=%q err=%q", code, out, errOut)
			}
		})
	}
}

// A move refused because the target's binary does not read the cluster's
// format level shows the master's typed reason in --json (the refusal's
// ErrorInfo detail), and an issued move shows its grant.
func TestWorkspaceCleanMoveJSONCarriesTheTypedReason(t *testing.T) {
	refuse := true
	f := &fakeWorkspace{move: func(q *control.WorkspaceMove) (*control.WorkspaceGrant, error) {
		if refuse {
			return nil, lifecycleclient.WithReason(status.New(codes.FailedPrecondition, "message text a script must not parse"), lifecycleclient.ReasonBinaryTooOld).Err()
		}
		return cleanGrant(q), nil
	}}
	addr, _ := startFakeWorkspace(t, f)
	code, out, errOut := runCLI(cleanMoveArgs(addr, "--json"))
	var a workspaceCleanMoveAnswer
	if code != wsExitRefused || json.Unmarshal([]byte(out), &a) != nil || a.Issued || a.Code != "FailedPrecondition" || a.Reason != lifecycleclient.ReasonBinaryTooOld {
		t.Fatalf("refused move: exit=%d out=%q err=%q answer=%+v", code, out, errOut, a)
	}
	refuse = false
	code, out, errOut = runCLI(cleanMoveArgs(addr, "--json"))
	a = workspaceCleanMoveAnswer{}
	if code != wsExitOK || json.Unmarshal([]byte(out), &a) != nil || !a.Issued || a.Reason != "" || a.MoveID != "clean-1" || a.NewEpoch == nil {
		t.Fatalf("issued move: exit=%d out=%q err=%q answer=%+v", code, out, errOut, a)
	}
}

// A bad option before --json still answers in JSON, and nothing is dialled.
func TestWorkspaceCleanMoveBadOptionAnswersJSONWithoutAnRPC(t *testing.T) {
	f := &fakeWorkspace{}
	addr, dials := startFakeWorkspace(t, f)
	code, out, _ := runCLI(append([]string{"ops", "workspace", "move", "--bogus"}, cleanMoveArgs(addr, "--json")[3:]...))
	var a workspaceCleanMoveAnswer
	if code != wsExitRefusedLocally || json.Unmarshal([]byte(out), &a) != nil || a.Issued || a.Code != "InvalidArgument" || *dials != 0 || f.total() != 0 {
		t.Fatalf("exit=%d out=%q answer=%+v dials=%d calls=%d", code, out, a, *dials, f.total())
	}
	// The mode is the arguments' last --json, whatever a partial parse saw.
	for _, tc := range []struct {
		extra []string
		json  bool
	}{
		{[]string{"--json", "--bogus", "--json=false"}, false},
		{[]string{"--json=false", "--bogus", "--json"}, true},
	} {
		code, out, _ := runCLI(append([]string{"ops", "workspace", "move"}, append(tc.extra, cleanMoveArgs(addr)[3:]...)...))
		if code != wsExitRefusedLocally || (out != "") != tc.json || *dials != 0 || f.total() != 0 {
			t.Fatalf("%v: exit=%d out=%q want JSON %v; dials=%d calls=%d", tc.extra, code, out, tc.json, *dials, f.total())
		}
	}
}

// force-move --json carries the master's typed reason from the refusal's
// detail; a refusal whose message merely contains the reason's text, with
// no detail, carries none.
func TestWorkspaceForceMoveJSONCarriesOnlyTheTypedReason(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"typed", lifecycleclient.WithReason(status.New(codes.FailedPrecondition, "move target refused"), lifecycleclient.ReasonBinaryTooOld).Err(), lifecycleclient.ReasonBinaryTooOld},
		{"text-only", status.Error(codes.FailedPrecondition, "move target node reads format level 0 (BINARY_TOO_OLD, binary_too_old)"), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeWorkspace{status: wsHolder(), move: func(*control.WorkspaceMove) (*control.WorkspaceGrant, error) { return nil, tc.err }}
			addr, _ := startFakeWorkspace(t, f)
			code, out, errOut := runCLI(forceMoveArgs(addr, "--confirm-forced", "vol@3", "--json"))
			var a workspaceForceMoveAnswer
			if code != wsExitRefused || json.Unmarshal([]byte(out), &a) != nil || a.Admitted || a.Code != "FailedPrecondition" || a.Reason != tc.want {
				t.Fatalf("exit=%d out=%q err=%q answer=%+v; want reason %q", code, out, errOut, a, tc.want)
			}
		})
	}
}

// force-move --dry-run --json carries the preview's typed reason (the reason
// the move itself would carry); a refusal with only message text carries
// none.
func TestWorkspaceForceMovePreviewJSONCarriesTheTypedReason(t *testing.T) {
	for _, tc := range []struct {
		name    string
		preview *control.WorkspaceMovePreview
		want    string
	}{
		{"typed", &control.WorkspaceMovePreview{Reason: "move target node \"node-b\" reads format level 0", Code: "FailedPrecondition", ReasonCode: lifecycleclient.ReasonBinaryTooOld}, lifecycleclient.ReasonBinaryTooOld},
		{"text-only", &control.WorkspaceMovePreview{Reason: "move target node \"node-b\" reads format level 0 (binary_too_old)", Code: "FailedPrecondition"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeWorkspace{status: wsHolder(), preview: tc.preview}
			addr, _ := startFakeWorkspace(t, f)
			code, out, errOut := runCLI(forceMoveArgs(addr, "--confirm-forced", "vol@3", "--dry-run", "--json"))
			var a workspaceForceMoveAnswer
			if json.Unmarshal([]byte(out), &a) != nil || a.Admitted || a.Code != "FailedPrecondition" || a.Reason != tc.want {
				t.Fatalf("exit=%d out=%q err=%q answer=%+v; want reason %q", code, out, errOut, a, tc.want)
			}
		})
	}
}
