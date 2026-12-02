package master

import (
	"context"
	"log"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// A volume imported from a cluster spec has its home both as a lifecycle
// placement and as the static topology's slot. After a clean move from the
// home node-a to node-b (the move rewrites neither), node-a holds nothing:
// it can be retired and the finalize does not name it; node-b holds the
// volume. The control, before the move, counts node-a.
func TestACleanMoveReleasesTheTopologyHome(t *testing.T) {
	logs := &syncBuffer{}
	m, err := New(Config{Listen: "127.0.0.1:0", AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(), WorkspaceRPC: true, LifecycleProductLoop: true, LayoutCreateVolume: testLayoutCreateVolume,
		Topology: authority.AcceptedTopology{Volumes: []authority.VolumeExpected{{VolumeID: "moved", Slots: []authority.ExpectedSlot{{ReplicaID: "r1", ServerID: "node-a"}}}}},
		Logger:   log.New(logs, "", 0),
		WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) {
			return authority.WorkspaceHead{Gen: 9, Epoch: 1, Holder: "node-a/r1", RemoteLSN: 42, Detached: true}, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	m.Start()
	r := &isolationRig{m: m, logs: logs}
	t.Cleanup(func() { closeTestMaster(t, m) })
	conn, err := grpc.NewClient(m.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	for _, n := range []lifecycle.NodeRegistration{
		{ServerID: "node-a", DataAddr: "127.0.0.1:19101", CtrlAddr: "127.0.0.1:19102"},
		{ServerID: "node-b", DataAddr: "127.0.0.1:19301", CtrlAddr: "127.0.0.1:19302"},
	} {
		if _, err := m.Lifecycle().Nodes.RegisterNode(n); err != nil {
			t.Fatal(err)
		}
	}
	r.ws, r.lc, r.obs, r.ctx = control.NewWorkspaceServiceClient(conn), control.NewLifecycleServiceClient(conn), control.NewObservationServiceClient(conn), ctx
	served := func(server string) bool {
		for _, v := range m.volumesServedBy(server) {
			if v == "moved" {
				return true
			}
		}
		return false
	}
	// issueMove creates the volume, places it on node-a, serves it from
	// node-a at epoch 1 and moves it cleanly to node-b. The control is
	// checked on its first step's state through a fresh move fixture.
	r.issueMove(t, "moved", "m1")
	if served("node-a") {
		t.Fatalf("after a clean move to node-b: node-a, the old home, still counted as holding the volume (%v)", m.volumesServedBy("node-a"))
	}
	if !served("node-b") {
		t.Fatalf("after a clean move to node-b: node-b, the line's owner, is not counted (%v)", m.volumesServedBy("node-b"))
	}
	// The finalize does not name the old home, even with an old process
	// report for the volume from it.
	m.reads.note("node-a", "moved", "old-proc", 0)
	if blocking, _ := m.finalizeCheck(1); len(blocking) != 0 {
		t.Fatalf("finalize after the move blocks on %+v, want no host", blocking)
	}
	if _, err := r.lc.RetireHost(ctx, &control.RetireHostRequest{ServerId: "node-a", Confirm: "node-a"}); err != nil {
		t.Fatalf("retire of the old home after a clean move: %v", err)
	}
}

// The control for the move above: before any move, the home (placement and
// topology slot) holds the volume, and a level-0 report from it blocks the
// finalize.
func TestTheTopologyHomeHoldsTheVolumeBeforeAMove(t *testing.T) {
	r := newIsolationRig(t, false, t.TempDir(), t.TempDir())
	r.createVolume(t, "v")
	r.place(t, "v", "node-a")
	found := false
	for _, v := range r.m.volumesServedBy("node-a") {
		found = found || v == "v"
	}
	if !found {
		t.Fatalf("before a move: node-a, the placement, is not counted (%v)", r.m.volumesServedBy("node-a"))
	}
	r.m.reads.note("node-a", "v", "old-proc", 0)
	if blocking, _ := r.m.finalizeCheck(1); len(blocking) != 1 || blocking[0].server != "node-a" {
		t.Fatalf("finalize before the move: blocking %+v, want node-a", blocking)
	}
}

// The topology-only control: with no placement at all, the static
// topology's home slot holds the volume whose line no move minted, and a
// level-0 report from it blocks the finalize (so the topology branch is
// pinned by itself, not masked by a placement).
func TestTheTopologyHomeAloneHoldsTheVolumeBeforeAMove(t *testing.T) {
	m, err := New(Config{Listen: "127.0.0.1:0", AuthorityStoreDir: t.TempDir(),
		Topology:         authority.AcceptedTopology{Volumes: []authority.VolumeExpected{{VolumeID: "v", Slots: []authority.ExpectedSlot{{ReplicaID: "r1", ServerID: "node-a"}}}}},
		Freshness:        authority.FreshnessConfig{FreshnessWindow: 30 * time.Second, PendingGrace: 50 * time.Millisecond},
		ControllerConfig: authority.TopologyControllerConfig{ExpectedSlotsPerVolume: 1, RetryWindow: 5 * time.Second},
		Logger:           log.New(&syncBuffer{}, "", 0)})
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
	obs := control.NewObservationServiceClient(conn)
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := obs.ReportHeartbeat(context.Background(), &control.HeartbeatReport{ServerId: "node-a", SentAt: timestamppb.Now(), Reachable: true, Eligible: true, ReadsLevel: 1,
			Slots: []*control.HeartbeatSlot{{VolumeId: "v", ReplicaId: "r1", DataAddr: "127.0.0.1:19131", CtrlAddr: "127.0.0.1:19132", Incarnation: "p1", Reachable: true, Eligible: true}}}); err != nil {
			t.Fatal(err)
		}
		if _, ok := m.Publisher().VolumeAuthorityLine("v"); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("fixture: the topology line for v was never published")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if m.lifecycle != nil {
		if _, ok := m.lifecycle.Placements.GetPlacement("v"); ok {
			t.Fatal("fixture: v has a placement; the control must hold through the topology only")
		}
	}
	found := false
	for _, v := range m.volumesServedBy("node-a") {
		found = found || v == "v"
	}
	if !found {
		t.Fatalf("topology only: node-a, the home slot holding v's line, is not counted (%v)", m.volumesServedBy("node-a"))
	}
	m.reads.note("node-a", "v", "old-proc", 0)
	if blocking, _ := m.finalizeCheck(1); len(blocking) != 1 || blocking[0].server != "node-a" {
		t.Fatalf("topology only: finalize blocking %+v, want node-a", blocking)
	}
}
