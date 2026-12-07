package main

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestReviewInitialPostBodyFailurePreservesStatus(t *testing.T) {
	oldBound, oldPause, oldMax := chunkRequestBound, chunkPauseStart, chunkPauseMax
	chunkRequestBound, chunkPauseStart, chunkPauseMax = 2*time.Second, 20*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { chunkRequestBound, chunkPauseStart, chunkPauseMax = oldBound, oldPause, oldMax })
	for _, row := range []struct {
		status int
		code   string
		exit   int
	}{
		{403, "not_authorized", 5}, {401, "not_authorized", 5}, {400, "bad_request", 2},
		{200, "outcome_unknown", 3}, {503, "outcome_unknown", 3},
	} {
		t.Run(fmt.Sprint(row.status), func(t *testing.T) {
			var posts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					fmt.Fprint(w, `{}`)
					return
				}
				posts.Add(1)
				w.Header().Set("Content-Length", "1000")
				w.WriteHeader(row.status)
				fmt.Fprint(w, `{`)
			}))
			defer srv.Close()
			var out, diag bytes.Buffer
			body := map[string]any{"volumeID": "v1", "requestID": "same-operation"}
			var exit int
			if row.status == 403 {
				exit = chunkPostLoop("snapshot", srv.URL, "/chunk/snapshot", 4*time.Second, body, &out, &diag)
			} else {
				exit = chunkPost("snapshot", srv.URL, "/chunk/snapshot", time.Second, body, &out, &diag)
			}
			answer := chunkErrorOut(t, out.String())
			if exit != row.exit || answer.Code != row.code || posts.Load() != 1 || (row.exit != 3 && answer.Retryable) {
				t.Fatalf("HTTP%d: exit=%d answer=%+v posts=%d", row.status, exit, answer, posts.Load())
			}
		})
	}
}

func TestReviewForceMovePreservesServerPolicyExit(t *testing.T) {
	for _, row := range []struct {
		code codes.Code
		exit int
	}{{codes.InvalidArgument, 2}, {codes.FailedPrecondition, 1}} {
		t.Run(row.code.String(), func(t *testing.T) {
			f := &fakeWorkspace{status: wsHolder(), move: func(*control.WorkspaceMove) (*control.WorkspaceGrant, error) {
				return nil, status.Error(row.code, "server refuses this move")
			}}
			addr, _ := startFakeWorkspace(t, f)
			exit, out, diag := runCLI(forceMoveArgs(addr, "--confirm-forced", "vol@3", "--json"))
			if exit != row.exit || !strings.Contains(out, `"admitted":false`) || !strings.Contains(out, `"code":"`+row.code.String()+`"`) || f.n("MoveWorkspace") != 1 || !strings.Contains(diag, "refused by the master") {
				t.Fatalf("exit=%d out=%s diag=%s moves=%d", exit, out, diag, f.n("MoveWorkspace"))
			}
		})
	}
}
