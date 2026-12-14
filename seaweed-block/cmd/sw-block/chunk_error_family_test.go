package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// One output contract across every chunk command: a transport outage is a
// temporary failure, while a caller timeout or permanent refusal stays distinct.
func TestChunkErrorFamilyAnswerTable(t *testing.T) {
	for _, command := range []string{"snapshots", "show", "usage", "snapshot-delete", "retain", "release", "volume-delete", "verify", "restore", "snapshot", "cut", "detach"} {
		for _, tc := range []struct {
			name   string
			err    error
			code   string
			exit   int
			retry  bool
			advice string
			only   string
		}{
			{"remote", answer.Record(answer.Unsent, status.Error(codes.Unavailable, "connection refused")), "remote_unavailable", 75, true, "rpc error: code = Unavailable desc = connection refused; retry the same operation when the remote is reachable", ""},
			{"caller timeout", context.DeadlineExceeded, "deadline_exceeded", 1, true, context.DeadlineExceeded.Error(), ""},
			{"caller cancel", context.Canceled, "canceled", 1, false, "operation interrupted by its caller", ""},
			{"dependents", layout.ErrHasDependents, "snapshot_has_dependents", 1, false, layout.ErrHasDependents.Error(), ""},
			{"committed reservation final barrier", finalLeaseBarrierErr(status.Error(codes.FailedPrecondition, "workspace delete: live until 2026-12-03T13:00:00Z: lease expiry plus clock-skew margin has not elapsed")), "not_admitted", 75, true, "retry the same --request-id after 2026-12-03T13:00:00Z: " + chunkstore.ErrNotAdmitted.Error() + ": rpc error: code = FailedPrecondition desc = workspace delete: live until 2026-12-03T13:00:00Z: lease expiry plus clock-skew margin has not elapsed", "volume-delete"},
			{"Reserve live holder with moving horizon", authorityErr(status.Error(codes.FailedPrecondition, "workspace delete: live until 2026-12-03T13:00:00Z: lease expiry plus clock-skew margin has not elapsed")), "not_admitted", 1, false, "stop the volume first: " + chunkstore.ErrNotAdmitted.Error() + ": rpc error: code = FailedPrecondition desc = workspace delete: live until 2026-12-03T13:00:00Z: lease expiry plus clock-skew margin has not elapsed", "volume-delete"},
			{"restart required", authorityErr(status.Error(codes.FailedPrecondition, "workspace delete: lease persistence uncertain; restart required")), "not_admitted", 1, false, chunkstore.ErrNotAdmitted.Error() + ": rpc error: code = FailedPrecondition desc = workspace delete: lease persistence uncertain; restart required", "volume-delete"},
			{"skipped authority", authorityErr(status.Error(codes.FailedPrecondition, "workspace delete: authority records were skipped during recovery; lease absence is unknown")), "not_admitted", 1, false, chunkstore.ErrNotAdmitted.Error() + ": rpc error: code = FailedPrecondition desc = workspace delete: authority records were skipped during recovery; lease absence is unknown", "volume-delete"},
			{"live holder", authorityErr(status.Error(codes.FailedPrecondition, "volume has a live authority line; stop the holder before deleting")), "not_admitted", 1, false, chunkstore.ErrNotAdmitted.Error() + ": rpc error: code = FailedPrecondition desc = volume has a live authority line; stop the holder before deleting", "volume-delete"},
			{"invalid horizon", authorityErr(status.Error(codes.FailedPrecondition, "workspace delete: live until tomorrow: lease expiry unknown")), "not_admitted", 1, false, chunkstore.ErrNotAdmitted.Error() + ": rpc error: code = FailedPrecondition desc = workspace delete: live until tomorrow: lease expiry unknown", "volume-delete"},
		} {
			if tc.only != "" && command != tc.only {
				continue
			}
			t.Run(command+"/"+tc.name, func(t *testing.T) {
				var out, diag bytes.Buffer
				exit := chunkResult(command, nil, tc.err, &out, &diag)
				answer := chunkErrorOut(t, out.String())
				if exit != tc.exit || answer.Code != tc.code || answer.Retryable != tc.retry || answer.Message != tc.advice {
					t.Fatalf("exit=%d answer=%+v; want %d/%s/retry=%v/advice=%q", exit, answer, tc.exit, tc.code, tc.retry, tc.advice)
				}
			})
		}
	}
}

func TestUnreachableFilerAtTheCommandWindowIsTemporary(t *testing.T) {
	previousResolve := resolveVolumeID
	t.Cleanup(func() { resolveVolumeID = previousResolve })
	resolveVolumeID = func(context.Context, string, string) (layout.VolumeID, error) { return layout.VolumeID{4}, nil }
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	for _, command := range []string{"snapshot-delete", "verify"} {
		t.Run(command, func(t *testing.T) {
			args := []string{command, "--volume", "v1", "--chunk-filer", addr, "--timeout", "100ms"}
			if command == "snapshot-delete" {
				args = append(args, "--master", "fixture:1", "--name", "daily", "--request-id", "offline-filer")
			}
			exit, out, diag := runChunk(args...)
			answer := chunkErrorOut(t, out)
			if exit != 75 || answer.Code != "remote_unavailable" || !answer.Retryable {
				t.Fatalf("exit=%d answer=%+v stderr=%s", exit, answer, diag)
			}
		})
	}
}

func TestChunkHTTPRemoteAnswerKeepsItsBodyAndUsesTemporaryExit(t *testing.T) {
	const body = `{"code":"remote_unavailable","message":"filer stopped","retryable":true}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503); fmt.Fprint(w, body) }))
	defer server.Close()
	for _, command := range []string{"snapshot", "detach"} {
		t.Run(command, func(t *testing.T) {
			var out, diag bytes.Buffer
			exit := chunkPost(command, server.URL, "/chunk/"+command, time.Second, map[string]any{"volumeID": "v1"}, &out, &diag)
			if exit != 75 || !legacyJSONEqual(out.String(), body) || !strings.Contains(diag.String(), "retry") {
				t.Fatalf("exit=%d out=%s stderr=%s", exit, &out, &diag)
			}
		})
	}
}

func TestSnapshotDeleteDependentsIsNotAutomaticRetry(t *testing.T) {
	ctx := context.Background()
	mem := newMemChunkStore()
	useMemChunkStore(t, mem)
	v := cliVolume(t, mem, "dependent-source", "daily")
	cat, _ := chunkstore.NewBCatalog(mem, mem, defaultChunkPathCLI)
	st, _ := cat.Store(v)
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s := h.Snapshots["daily"]
	s.Gen = h.Gen + 1
	s.Dependents = []layout.Dependent{{Target: "target", TargetID: layout.VolumeID{2}, Root: s.Root}}
	h.Version, h.Snapshots["daily"] = layout.HeadVersion1, s
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	args := cliArgs("snapshot-delete", volArgs("volume", v), []string{"--name", "daily", "--request-id", "dependent-delete"})
	for i := 0; i < 2; i++ {
		exit, out, diag := runChunk(args...)
		answer := chunkErrorOut(t, out)
		if exit != 1 || answer.Code != "snapshot_has_dependents" || answer.Retryable || !strings.Contains(answer.Message, "dependent") {
			t.Fatalf("attempt%d exit=%d answer=%+v stderr=%s", i, exit, answer, diag)
		}
	}
	op, found, err := st.ReadSnapshotOperation(ctx, "dependent-delete", "delete")
	if err != nil || !found || op.State != "stalled" {
		t.Fatalf("receipt lost resumability: %+v %v", op, err)
	}
	if _, err := layout.RunReleaseDependent(ctx, st, layout.VolumeID{2}); err != nil {
		t.Fatal(err)
	}
	if exit, out, diag := runChunk(args...); exit != 0 {
		t.Fatalf("after releasing dependency: %d %s %s", exit, out, diag)
	}
}

func TestSnapshotDeleteWorkTransportUsesSharedClassifier(t *testing.T) {
	ctx := context.Background()
	mem := newMemChunkStore()
	cat, _ := chunkstore.NewBCatalog(mem, mem, "/blocks")
	v := chunkstore.VolumeRef{Name: "work-failure", ID: layout.VolumeID{3}}
	if _, err := cat.CreateVolume(ctx, v, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	st, _ := cat.Store(v)
	op, err := st.AdmitSnapshotDeleteOperation(ctx, "work-remote", "daily", func(context.Context) (uint64, error) { return 2, nil })
	if err != nil {
		t.Fatal(err)
	}
	var out, diag bytes.Buffer
	exit := chunkRunCatalogSnapshotDelete(ctx, cat, v, op, func(context.Context, *chunkstore.LayoutStore, chunkstore.SnapshotOperation) error {
		return status.Error(codes.Unavailable, "filer stopped after admission")
	}, false, &out, &diag)
	answer := chunkErrorOut(t, out.String())
	if exit != 3 || answer.Code != "outcome_unknown" || !answer.Retryable {
		t.Fatalf("exit=%d answer=%+v", exit, answer)
	}
	retained, err := st.ReadSnapshotOperationHandle(ctx, op.ID, op.Verb, op.Instance, op.Sequence)
	if err != nil || retained.State != "stalled" {
		t.Fatalf("lost resumability: %+v %v", retained, err)
	}
}

func TestVerifyIncompleteTransportPreservesPartialProgress(t *testing.T) {
	partial := layout.VerifyResult{Roots: 2, Segments: 3, Chunks: 7, ChunksZero: 1, Incomplete: "payload read interrupted", OrphansChecked: true, MasterIdentityChecked: true}
	var out, diag bytes.Buffer
	exit := verifyIncomplete(partial, status.Error(codes.Unavailable, "filer stopped"), &out, &diag)
	var answer struct {
		chunkErrBody
		Verify layout.VerifyResult `json:"verify"`
	}
	if err := json.Unmarshal(out.Bytes(), &answer); err != nil {
		t.Fatal(err)
	}
	const message = "rpc error: code = Unavailable desc = filer stopped; verification is read-only; after resolving the failure, run verification again; do not treat the incomplete scan as a clean result"
	if exit != 1 || answer.Code != "outcome_unknown" || !answer.Retryable || answer.Message != message || !reflect.DeepEqual(answer.Verify, partial) || diag.String() != "sw-block ops chunk verify: outcome_unknown: "+message+" (incomplete)\n" {
		t.Fatalf("exit=%d answer=%+v stderr=%q", exit, answer, diag.String())
	}
}

func TestVerifyStartCheckLostAnswerNeverLooksLikeFindings(t *testing.T) {
	useMemChunkStore(t, newMemChunkStore())
	checkSingleFiler = func(context.Context, chunkstore.Filer) error {
		return answer.Record(answer.PossiblyAdmitted, status.Error(codes.Unavailable, "census answer lost"))
	}
	exit, out, diag := runChunk("verify", "--volume", "verify-00112233", "--chunk-filer", "fake:18888")
	body := chunkErrorOut(t, out)
	if exit != 1 || body.Code != "outcome_unknown" {
		t.Fatalf("exit=%d body=%+v diag=%s", exit, body, diag)
	}
}
