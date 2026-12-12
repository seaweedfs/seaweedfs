package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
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

func TestJSONRefusalRPCEntriesKeepPolicyAndLegacyCode(t *testing.T) {
	for _, row := range []struct {
		name      string
		rpc       codes.Code
		canonical string
		exit      int
		retryable bool
	}{
		{"refused", codes.FailedPrecondition, "not_admitted", 1, false},
		{"auth", codes.PermissionDenied, "not_authorized", 5, false},
		{"lost", codes.Unavailable, "outcome_unknown", 3, true},
	} {
		for _, command := range []string{"move", "force-move", "finalize-format", "retire-host"} {
			t.Run(command+"/"+row.name, func(t *testing.T) {
				calls := 0
				var args []string
				wantExit, legacyCode := row.exit, row.rpc.String()
				if command == "move" || command == "force-move" {
					f := &fakeWorkspace{status: wsHolder(), move: func(q *control.WorkspaceMove) (*control.WorkspaceGrant, error) {
						calls++
						if q.GetRequestId() != "clean-1" && q.GetRequestId() != "req-1" {
							t.Errorf("changed wire identity: %+v", q)
						}
						return nil, status.Error(row.rpc, "fixture answer")
					}}
					addr, _ := startFakeWorkspace(t, f)
					if command == "move" {
						args = cleanMoveArgs(addr, "--json")
					} else {
						args = forceMoveArgs(addr, "--json", "--confirm-forced", "vol@3")
					}
				} else {
					legacyCode = ""
					if row.rpc == codes.FailedPrecondition {
						wantExit = 2
					}
					withClusterMaster(t, &fakeClusterMaster{
						finalize: func(*control.FinalizeFormatRequest) (*control.FinalizeFormatResponse, error) {
							calls++
							return nil, status.Error(row.rpc, "fixture answer")
						},
						retire: func(*control.RetireHostRequest) (*control.RetireHostResponse, error) {
							calls++
							return nil, status.Error(row.rpc, "fixture answer")
						},
					})
					args = []string{"cluster", command, "--master", "m:1", "--json"}
					if command == "retire-host" {
						args = append(args, "--server", "node-a", "--confirm", "node-a")
					}
				}
				code, out, diag := runCLI(args)
				var body struct {
					Code  string        `json:"code"`
					Error *cliJSONError `json:"error"`
				}
				if err := json.Unmarshal([]byte(out), &body); err != nil {
					t.Fatalf("exit=%d %s %s: %v", code, out, diag, err)
				}
				if calls != 1 || code != wantExit || body.Code != legacyCode || body.Error == nil || body.Error.Code != row.canonical || body.Error.Retryable != row.retryable || body.Error.ExitCode != wantExit || body.Error.Message == "" {
					t.Fatalf("calls=%d exit=%d body=%+v %s %s", calls, code, body, out, diag)
				}
				if row.retryable && (command == "move" || command == "force-move") && !strings.Contains(body.Error.Message, "SAME --request-id") {
					t.Fatalf("lost replay advice: %s", out)
				}
			})
		}
	}
}

type rejectedJSONWriter struct{ calls int }

func (w *rejectedJSONWriter) Write([]byte) (int, error) {
	w.calls++
	return 0, errors.New("output unavailable")
}

func TestJSONRefusalOutputFailureKeepsExitAndDoesNotRetry(t *testing.T) {
	f := &fakeWorkspace{status: wsHolder(), move: func(*control.WorkspaceMove) (*control.WorkspaceGrant, error) {
		return nil, status.Error(codes.Unavailable, "lost reply")
	}}
	addr, _ := startFakeWorkspace(t, f)
	out := &rejectedJSONWriter{}
	var diag bytes.Buffer
	code := run(forceMoveArgs(addr, "--json", "--confirm-forced", "vol@3"), out, &diag)
	if code != 3 || out.calls != 1 || f.n("MoveWorkspace") != 1 || !strings.Contains(diag.String(), "JSON output: output unavailable") {
		t.Fatalf("exit=%d writes=%d moves=%d diagnostic=%s", code, out.calls, f.n("MoveWorkspace"), diag.String())
	}
}

func TestJSONInspectionRefusalEntries(t *testing.T) {
	for _, command := range []string{"cluster", "volumes", "describe", "timeline", "explain"} {
		t.Run(command, func(t *testing.T) {
			args := []string{"ops", command}
			if command != "cluster" && command != "volumes" {
				args = append(args, "volume")
			}
			args = append(args, "--unknown", "-o", "json")
			code, out, diag := runCLI(args)
			assertJSONEntryFailure(t, code, out, diag, 2, "bad_request")
		})
	}
	for _, line := range []string{"volume.status -o json", "cluster.check v1 v2 -o json", "store.show -o json", "unknown -o json", "log.collect -o json -since planted-secret", "log.collect -since planted-secret -o json"} {
		t.Run(line, func(t *testing.T) {
			code, out, diag := runCLI([]string{"shell", "-master", "m:1", "-c", line})
			assertJSONEntryFailure(t, code, out, diag, 2, "bad_request")
			if strings.Contains(out+diag, "planted-secret") {
				t.Fatalf("secret leaked: %s %s", out, diag)
			}
		})
	}
}

func assertJSONEntryFailure(t *testing.T, exit int, out, diag string, wantExit int, wantCode string) {
	t.Helper()
	var body struct {
		Error *cliJSONError `json:"error"`
	}
	if err := json.Unmarshal([]byte(out), &body); err != nil {
		t.Fatalf("exit=%d output=%q diagnostic=%q: %v", exit, out, diag, err)
	}
	if exit != wantExit || body.Error == nil || body.Error.Code != wantCode || body.Error.ExitCode != wantExit || body.Error.Message == "" {
		t.Fatalf("exit=%d body=%+v output=%s diagnostic=%s", exit, body, out, diag)
	}
}

func TestJSONChunkTerminalErrorKeepsRawFactsAndPolicy(t *testing.T) {
	for _, row := range []struct {
		code  string
		retry bool
		exit  int
	}{
		{"bad_request", false, 2}, {"remote_unavailable", true, 75}, {"outcome_unknown", true, 3},
	} {
		t.Run(row.code, func(t *testing.T) {
			reply := `{"code":"` + row.code + `","retryable":` + map[bool]string{true: "true", false: "false"}[row.retry] + `,"message":"original request req-1","requestID":"req-1","future":9007199254740993}`
			server, requests := chunkServer(t, http.StatusServiceUnavailable, reply)
			var out, diag bytes.Buffer
			exit := chunkPostUntil("snapshot", server.URL, "/chunk/snapshot", time.Second, time.Now().Add(2*time.Second), map[string]any{"requestID": "req-1"}, &out, &diag)
			assertJSONEntryFailure(t, exit, out.String(), diag.String(), row.exit, row.code)
			if len(*requests) != 1 {
				t.Fatalf("requests=%d", len(*requests))
			}
			var raw map[string]json.RawMessage
			if err := json.Unmarshal(out.Bytes(), &raw); err != nil {
				t.Fatal(err)
			}
			if string(raw["future"]) != "9007199254740993" || string(raw["requestID"]) != `"req-1"` || !strings.Contains(out.String(), "original request req-1") {
				t.Fatalf("identity/facts changed: %s", out.String())
			}
		})
	}
	t.Run("partial verify", func(t *testing.T) {
		var out, diag bytes.Buffer
		exit := verifyIncomplete(layout.VerifyResult{}, answer.Record(answer.PossiblyAdmitted, status.Error(codes.Unavailable, "partial read lost")), &out, &diag)
		assertJSONEntryFailure(t, exit, out.String(), diag.String(), 1, "outcome_unknown")
		var body map[string]json.RawMessage
		if err := json.Unmarshal(out.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if body["verify"] == nil {
			t.Fatalf("partial verify lost: %s", out.String())
		}
	})
	t.Run("local refusal", func(t *testing.T) {
		exit, out, diag := runCLI([]string{"ops", "chunk", "not-a-command"})
		assertJSONEntryFailure(t, exit, out, diag, 2, "bad_request")
	})
}

// Old relay controls compare every original field. Only the newly specified
// envelope is removed; numbers stay RawMessage rather than float64.
func legacyJSONEqual(got, want string) bool {
	var actual, expected map[string]json.RawMessage
	if json.Unmarshal([]byte(got), &actual) != nil || json.Unmarshal([]byte(want), &expected) != nil {
		return got == want
	}
	delete(actual, "error")
	return reflect.DeepEqual(actual, expected)
}

func TestJSONChunkEveryCommandParseRefusal(t *testing.T) {
	for _, name := range []string{"cut", "snapshot", "detach", "snapshots", "snapshot-delete", "show", "usage", "release", "retain", "verify", "volume-delete", "restore"} {
		t.Run(name, func(t *testing.T) {
			exit, out, diag := runCLI([]string{"ops", "chunk", name, "--unknown"})
			assertJSONEntryFailure(t, exit, out, diag, 2, "bad_request")
		})
	}
}

func TestJSONShellRefusesBeforeMasterAndKeepsCompletedWords(t *testing.T) {
	for _, args := range [][]string{
		{"shell", "-c", "cluster.status -o json"},
		{"shell", "--unknown", "-c", "cluster.status -o json"},
		{"shell", "-master", "m:1", "-c", "volume.status -o json 'unfinished"},
	} {
		exit, out, diag := runCLI(args)
		assertJSONEntryFailure(t, exit, out, diag, 2, "bad_request")
	}
}

func TestJSONOutputFailureRetainsEachExistingBoundaryExit(t *testing.T) {
	t.Run("relayed chunk failure", func(t *testing.T) {
		server, requests := chunkServer(t, 503, `{"code":"remote_unavailable","retryable":true,"message":"filer unavailable"}`)
		out := &rejectedJSONWriter{}
		var diag bytes.Buffer
		exit := chunkPost("snapshot", server.URL, "/chunk/snapshot", time.Second, map[string]any{"requestID": "req-1"}, out, &diag)
		if exit != 1 || out.calls != 1 || len(*requests) != 1 || !strings.Contains(diag.String(), "write the error") {
			t.Fatalf("exit=%d writes=%d calls=%d: %s", exit, out.calls, len(*requests), diag.String())
		}
	})
	t.Run("local chunk failure", func(t *testing.T) {
		out := &rejectedJSONWriter{}
		var diag bytes.Buffer
		exit := chunkWriteFailure("snapshot", out, &diag, 75, "remote_unavailable", "filer unavailable", true)
		if exit != 75 || out.calls != 1 || !strings.Contains(diag.String(), "write the error") {
			t.Fatalf("exit=%d writes=%d: %s", exit, out.calls, diag.String())
		}
	})
	t.Run("observation success result", func(t *testing.T) {
		addr, closeMaster := startInspectionMaster(t)
		defer closeMaster()
		out := &rejectedJSONWriter{}
		var diag bytes.Buffer
		exit := run([]string{"ops", "cluster", "--master-api", addr, "-o", "json"}, out, &diag)
		if exit != 0 || out.calls != 1 || !strings.Contains(diag.String(), "JSON output: output unavailable") {
			t.Fatalf("existing success exit changed: exit=%d writes=%d: %s", exit, out.calls, diag.String())
		}
	})
}
