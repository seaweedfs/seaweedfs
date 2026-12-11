package master

import (
	"testing"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/protobuf/proto"
)

// INV-WS-SAME-HOST-CLEAN-MOVE-001: retirement belongs to an epoch, so the
// clean release retains the reservation for the same-host successor.
func TestWorkspaceRPCSameHostCleanMoveKeepsTheReleasedBinding(t *testing.T) {
	h, conn, ctx := reviewBindingHost(t)
	reviewCreate(t, conn, ctx, "v")
	ws := control.NewWorkspaceServiceClient(conn)
	b := &control.WorkspaceBinding{VolumeId: "v", ServerId: "node-a", DataAddr: "127.0.0.1:10000", CtrlAddr: "127.0.0.1:10001"}
	if _, err := ws.RegisterWorkspaceBinding(ctx, b); err != nil {
		t.Fatal(err)
	}
	if _, err := ws.PlaceWorkspace(ctx, &control.WorkspacePlacement{VolumeId: "v", ServerId: "node-a", ReplicaId: "r1"}); err != nil {
		t.Fatal(err)
	}
	reviewHeartbeat(t, conn, ctx, "v", "node-a", b.DataAddr, b.CtrlAddr)
	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatal(err)
	}
	if line := waitAuthorityLine(t, h.Publisher(), "v"); line.Epoch != 1 {
		t.Fatal(line)
	}
	id := &control.WorkspaceIdentity{ServerId: "node-a", VolumeId: "v", ReplicaId: "r1", Epoch: 1}
	if _, err := ws.RenewWorkspaceLease(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := ws.RevokeWorkspace(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := ws.AckWorkspaceRevoked(ctx, &control.WorkspaceRevocationAck{Identity: id, HeadGen: 9}); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := h.Lifecycle().WorkspaceBindings.Get("v"); err != nil || !ok || len(got) != 1 || got[0].Retired {
		t.Fatal("ACK retired the binding needed by the successor", got, err)
	}
	req := &control.WorkspaceMove{RequestId: "return", VolumeId: "v", ExpectedReplicaId: "r1", ExpectedEpoch: 1, TargetReplicaId: "r1", TargetServerId: "node-a", TargetDataAddr: b.DataAddr, TargetCtrlAddr: b.CtrlAddr, Kind: "clean"}
	forced := proto.Clone(req).(*control.WorkspaceMove)
	forced.Kind, forced.Force = "forced", true
	if _, err := ws.MoveWorkspace(ctx, forced); err == nil {
		t.Fatal("same-host forced move accepted over RPC")
	}
	if _, err := ws.MoveWorkspace(ctx, req); err != nil {
		t.Fatal("same-host clean move refused over RPC", err)
	}
	if _, err := ws.MoveWorkspace(ctx, req); err != nil {
		t.Fatal("same-host move replay refused", err)
	}
	if line, _ := h.Publisher().VolumeAuthorityLine("v"); line.Epoch != 2 || line.DataAddr != b.DataAddr || line.CtrlAddr != b.CtrlAddr {
		t.Fatal("same-host move did not publish exactly the next epoch", line)
	}
	if got, ok, err := h.Lifecycle().WorkspaceBindings.Get("v"); err != nil || !ok || len(got) != 1 || got[0].Retired {
		t.Fatal("old epoch retired the released binding", got, err)
	}
}
