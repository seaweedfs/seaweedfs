package master

import (
	"context"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// A static topology's home slot serves its volume only while no move has
// minted the line: after a clean move of v from node-a to node-b, node-a
// holds nothing (it can be retired and the finalize does not name it), and
// node-b holds v. The control, before the move, counts node-a.
func TestACleanMoveReleasesTheTopologyHome(t *testing.T) {
	logs := &syncBuffer{}
	m, err := New(Config{Listen: "127.0.0.1:0", AuthorityStoreDir: upgradedStoreDir(t), LifecycleStoreDir: t.TempDir(), WorkspaceRPC: true,
		Topology: authority.AcceptedTopology{Volumes: []authority.VolumeExpected{{VolumeID: "v", Slots: []authority.ExpectedSlot{{ReplicaID: "r1", ServerID: "node-a"}}}}},
		Logger:   log.New(logs, "", 0),
		WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) {
			return authority.WorkspaceHead{Gen: 9, Epoch: 1, Holder: "node-a/r1", RemoteLSN: 42, Detached: true}, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	m.Start()
	t.Cleanup(func() { closeTestMaster(t, m) })
	conn, err := grpc.NewClient(m.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	ws, lc := control.NewWorkspaceServiceClient(conn), control.NewLifecycleServiceClient(conn)
	for _, n := range []lifecycle.NodeRegistration{
		{ServerID: "node-a", DataAddr: "127.0.0.1:19131", CtrlAddr: "127.0.0.1:19132"},
		{ServerID: "node-b", DataAddr: "127.0.0.1:19301", CtrlAddr: "127.0.0.1:19302"},
	} {
		if _, err := m.Lifecycle().Nodes.RegisterNode(n); err != nil {
			t.Fatal(err)
		}
	}
	if err := ingestV11(m, authority.Observation{ServerID: "node-a", ObservedAt: time.Now().UTC(),
		Slots: []authority.SlotFact{{VolumeID: "v", ReplicaID: "r1", DataAddr: "127.0.0.1:19131", CtrlAddr: "127.0.0.1:19132"}}}); err != nil {
		t.Fatal(err)
	}
	line := waitAuthorityLine(t, m.Publisher(), "v")
	if line.Epoch != 1 || line.ReplicaID != "r1" {
		t.Fatalf("fixture authority line: %+v", line)
	}
	served := func(server string) bool {
		for _, v := range m.volumesServedBy(server) {
			if v == "v" {
				return true
			}
		}
		return false
	}
	if !served("node-a") { // the control: the home slot holds the topology line
		t.Fatal("before the move: node-a, the topology home holding v's line, is not counted")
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
	grant, err := ws.MoveWorkspace(ctx, &control.WorkspaceMove{RequestId: "m1", VolumeId: "v", ExpectedReplicaId: "r1", ExpectedEpoch: 1, TargetReplicaId: "r1",
		TargetServerId: "node-b", TargetDataAddr: "127.0.0.1:19301", TargetCtrlAddr: "127.0.0.1:19302", Kind: "clean"})
	if err != nil {
		t.Fatal(err)
	}
	if !grant.Issued || grant.NewHost != "node-b" {
		t.Fatalf("fixture grant: %+v", grant)
	}
	if served("node-a") {
		t.Fatalf("after a clean move to node-b: node-a, the old topology home, still counted as serving v (%v)", m.volumesServedBy("node-a"))
	}
	if !served("node-b") {
		t.Fatalf("after a clean move to node-b: node-b, the line's owner, is not counted (%v)", m.volumesServedBy("node-b"))
	}
	// The finalize does not name the old home: node-a is not among the
	// blocking or listed hosts for v.
	m.reads.note("node-a", "v", "old-proc", 0)
	if blocking, _ := m.finalizeCheck(1); len(blocking) != 0 {
		t.Fatalf("finalize after the move blocks on %+v, want no host", blocking)
	}
	if _, err := lc.RetireHost(ctx, &control.RetireHostRequest{ServerId: "node-a", Confirm: "node-a"}); err != nil {
		t.Fatalf("retire of the old home after a clean move: %v", err)
	}
	if strings.Contains(logs.String(), "panic") {
		t.Fatal(logs.String())
	}
}
