package main

import (
	"bytes"
	"context"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestVolumeDeleteAdmissionRetryAnswer(t *testing.T) {
	lease := finalLeaseBarrierErr(status.Error(codes.FailedPrecondition, "workspace delete: live until 2026-12-03T13:00:00Z: lease expiry plus clock-skew margin has not elapsed"))
	cleanBarrier, err := status.New(codes.FailedPrecondition, "workspace delete: live until 2026-12-03T13:00:00Z: lease expiry plus clock-skew margin has not elapsed").WithDetails(&control.WorkspaceLeaseRefusal{Kind: control.WorkspaceLeaseRefusal_BARRIER})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		err   error
		exit  int
		code  string
		retry bool
	}{
		{"Reserve live-holder horizon", authorityErr(status.Error(codes.FailedPrecondition, "workspace delete: live until 2026-12-03T13:00:00Z: lease expiry plus clock-skew margin has not elapsed")), 1, "not_admitted", false},
		{"Reserve clean-stop typed horizon", authorityErr(cleanBarrier.Err()), 75, "not_admitted", true},
		{"HEAD boundary horizon", fmt.Errorf("%w: %w", layout.ErrHolderActive, lease), 75, "not_admitted", true},
		{"invalid admission", authorityErr(status.Error(codes.InvalidArgument, "invalid token")), 1, "not_admitted", false},
		{"dependents", layout.ErrHasDependents, 1, "snapshot_has_dependents", false},
		{"remote unknown without phase proof", authorityErr(status.Error(codes.Unavailable, "connection refused")), 3, "outcome_unknown", true},
		{"remote proven unsent", authorityErr(answer.Record(answer.Unsent, status.Error(codes.Unavailable, "connection refused"))), 75, "remote_unavailable", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, diag bytes.Buffer
			exit := chunkResult("volume-delete", nil, tc.err, &out, &diag)
			answer := chunkErrorOut(t, out.String())
			if exit != tc.exit || answer.Code != tc.code || answer.Retryable != tc.retry {
				t.Fatalf("exit=%d answer=%+v; want exit=%d code=%s retry=%v", exit, answer, tc.exit, tc.code, tc.retry)
			}
		})
	}
}

// Exercise the actual reservation RPC and final CLI answer, including a clean
// move to a new epoch followed by a clean stop of that target.
func TestVolumeDeleteCleanMoveLeaseBarrierAnswer(t *testing.T) {
	var now atomic.Int64
	now.Store(time.Now().UnixNano())
	cfg := master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(), WorkspaceRPC: true,
		WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) { return authority.WorkspaceHead{}, nil }}
	h, stop := startDeleteMaster(t, cfg)
	defer stop()
	p := h.Publisher()
	authority.WithWorkspaceLeaseConfig(30*time.Second, func() time.Time { return time.Unix(0, now.Load()) })(p)
	seedForcedVolumeLease(t, h, true)
	ctx := context.Background()
	conn, err := grpc.NewClient(h.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// End creation: otherwise the never-created-volume exception reserves
	// without ACK and bypasses the ordinary Reserve refusal under test.
	if _, err := control.NewObservationServiceClient(conn).ReportHeartbeat(ctx, &control.HeartbeatReport{
		ReadsLevel: 1, ServerId: "node-a", SentAt: timestamppb.Now(), Reachable: true, Eligible: true,
		Slots:            []*control.HeartbeatSlot{{VolumeId: "vol-f", ReplicaId: "r1", DataAddr: "127.0.0.1:19200", CtrlAddr: "127.0.0.1:19100"}},
		StoreAttestation: &control.StoreAttestation{VolumeId: "vol-f", ReplicaId: "r1", Epoch: 1, Stores: []*control.AttestedStore{{ReplicaId: "r1", StoreId: bytes.Repeat([]byte{7}, 16)}}},
	}); err != nil {
		t.Fatal(err)
	}
	ack := func(epoch uint64, holder string) authority.WorkspaceHead {
		t.Helper()
		head := authority.WorkspaceHead{Gen: epoch + 8, Epoch: epoch, Holder: holder, Detached: true}
		if err := p.BeginWorkspaceRevocation(ctx, "vol-f", "r1", epoch); err != nil {
			t.Fatal(err)
		}
		if err := p.AckWorkspaceRevocation(ctx, "vol-f", authority.WorkspaceRevokeAck{ReplicaID: "r1", Epoch: epoch, HeadGen: head.Gen, Holder: holder}, head); err != nil {
			t.Fatal(err)
		}
		return head
	}
	head := ack(1, "node-a/r1")
	moved, err := p.MoveWorkspace(ctx, authority.WorkspaceMoveRequest{RequestID: "clean", VolumeID: "vol-f", ExpectedReplicaID: "r1", ExpectedHost: "node-a", ExpectedEpoch: 1, TargetReplicaID: "r1", TargetHost: "node-b", TargetDataAddr: "127.0.0.1:29200", TargetCtrlAddr: "127.0.0.1:29100", Kind: "clean"}, head)
	if err != nil || !moved.Issued {
		t.Fatalf("clean move: %+v %v", moved, err)
	}
	ack(moved.NewEpoch, "node-b/r1")
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	v := cliVolume(t, store, "vol-f", "daily")
	args := cliArgs("volume-delete", volArgs("volume", v), []string{"--master", h.Addr(), "--request-id", "delete-after-clean"})
	code, out, diag := runChunk(args...)
	answer := chunkErrorOut(t, out)
	if code != 75 || answer.Code != "not_admitted" || !answer.Retryable || !strings.Contains(answer.Message, "retry the same --request-id after ") || strings.Contains(answer.Message, "forced move") || strings.Contains(answer.Message, "stop the volume first") {
		t.Fatalf("exit=%d answer=%+v stderr=%s", code, answer, diag)
	}
	if h.Lifecycle().Deletions.Reserved("vol-f") {
		t.Fatal("barrier answer changed the reservation guard")
	}
	// An early retry still gets the master's barrier, never admission on time alone.
	if earlyCode, earlyOut, earlyDiag := runChunk(args...); earlyCode != 75 || !chunkErrorOut(t, earlyOut).Retryable {
		t.Fatalf("early retry: exit=%d out=%s stderr=%s", earlyCode, earlyOut, earlyDiag)
	}
	// A new clean move clears the stopped fact. The old retry advice cannot
	// make the newly serving epoch retryable or reserve it.
	movedAgain, err := p.MoveWorkspace(ctx, authority.WorkspaceMoveRequest{RequestID: "clean-again", VolumeID: "vol-f", ExpectedReplicaID: "r1", ExpectedHost: "node-b", ExpectedEpoch: moved.NewEpoch, TargetReplicaID: "r1", TargetHost: "node-a", TargetDataAddr: "127.0.0.1:19200", TargetCtrlAddr: "127.0.0.1:19100", Kind: "clean"}, authority.WorkspaceHead{Gen: moved.NewEpoch + 8, Epoch: moved.NewEpoch, Holder: "node-b/r1", Detached: true})
	if err != nil || !movedAgain.Issued {
		t.Fatalf("second clean move: %+v %v", movedAgain, err)
	}
	movedCode, movedOut, movedDiag := runChunk(args...)
	movedAnswer := chunkErrorOut(t, movedOut)
	if movedCode != 1 || movedAnswer.Retryable || !strings.Contains(movedAnswer.Message, "stop the volume first") {
		t.Fatalf("retry after a move: exit=%d answer=%+v stderr=%s", movedCode, movedAnswer, movedDiag)
	}
	if h.Lifecycle().Deletions.Reserved("vol-f") {
		t.Fatal("retry reserved a newly serving epoch")
	}
	ack(movedAgain.NewEpoch, "node-a/r1")
	// Waiting never bypasses the barrier; the same request succeeds afterwards.
	now.Add(int64(2 * time.Minute))
	if code, out, diag := runChunk(args...); code != 0 {
		t.Fatalf("after horizon: exit=%d out=%s stderr=%s", code, out, diag)
	}
}

func TestVolumeDeletePartialAuthorityLoadStaysNonRetryable(t *testing.T) {
	authDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(authDir, "broken.v3auth.json"), []byte("not JSON"), 0600); err != nil {
		t.Fatal(err)
	}
	h, stop := startDeleteMaster(t, master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: authDir, LifecycleStoreDir: t.TempDir(), WorkspaceRPC: true,
		WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) { return authority.WorkspaceHead{}, nil }})
	defer stop()
	if len(h.Publisher().LoadErrors()) == 0 {
		t.Fatal("fixture did not skip the corrupt authority record")
	}
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	v := cliVolume(t, store, "vol-f", "daily")
	code, out, diag := runChunk(cliArgs("volume-delete", volArgs("volume", v), []string{"--master", h.Addr(), "--request-id", "partial-load"})...)
	answer := chunkErrorOut(t, out)
	if code != 1 || answer.Code != "not_admitted" || answer.Retryable || !strings.Contains(answer.Message, "skipped") {
		t.Fatalf("partial load: exit=%d answer=%+v stderr=%s", code, answer, diag)
	}
	if h.Lifecycle().Deletions.Reserved("vol-f") {
		t.Fatal("partial load committed a reservation")
	}
}
