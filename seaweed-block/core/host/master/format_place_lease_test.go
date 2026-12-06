package master

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/host/volume"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// The move's stored lease is a reservation, not the target's permission to
// serve. Only an accepted renewal reply can open the production lease guard.
func TestFormatMoveRecordCannotServeBeforeReportedRenewal(t *testing.T) {
	if !finalizeServingChild(t) {
		return
	}
	for _, phase := range []string{"intent", "committed"} {
		t.Run(phase, func(t *testing.T) { formatMoveRecordCannotServe(t, phase) })
	}
}

func formatMoveRecordCannotServe(t *testing.T, phase string) {
	r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	r.createVolume(t, "moved")
	r.place(t, "moved", "node-a")
	if err := ingestV11(r.m, authority.Observation{ServerID: "node-a", ObservedAt: time.Now().UTC(),
		Slots: []authority.SlotFact{{VolumeID: "moved", ReplicaID: "r1", DataAddr: "127.0.0.1:19131", CtrlAddr: "127.0.0.1:19132"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.m.RunLifecycleProductTick(); err != nil {
		t.Fatal(err)
	}
	waitAuthorityLine(t, r.m.Publisher(), "moved")
	source := &control.WorkspaceIdentity{ServerId: "node-a", VolumeId: "moved", ReplicaId: "r1", Epoch: 1}
	if _, err := r.ws.RenewWorkspaceLease(r.ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ws.RevokeWorkspace(r.ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ws.AckWorkspaceRevoked(r.ctx, &control.WorkspaceRevocationAck{Identity: source, HeadGen: 9}); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	previous := syncAttestationDir
	if phase == "intent" {
		syncAttestationDir = func(dir string) error { close(entered); <-release; return previous(dir) }
		t.Cleanup(func() { syncAttestationDir = previous })
	}
	finished := make(chan error, 1)
	go func() { _, _, err := r.m.FinalizeFormat(1); finished <- err }()
	joined := false
	t.Cleanup(func() {
		releaseOnce()
		if !joined {
			<-finished // the entire scenario is isolated in a bounded child
		}
	})
	if phase == "intent" {
		select {
		case <-entered:
		case <-r.ctx.Done():
			t.Fatal("finalize did not reach the held write")
		}
	} else {
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
		joined = true
	}
	// This target has never reported. Publication/move is Place, not a
	// serving deadline; both the intent and level 1 must allow the move.
	moved, err := r.ws.MoveWorkspace(r.ctx, &control.WorkspaceMove{RequestId: "lease-record-only", VolumeId: "moved", ExpectedReplicaId: "r1", ExpectedEpoch: 1,
		TargetReplicaId: "r1", TargetServerId: "node-b", TargetDataAddr: "127.0.0.1:19301", TargetCtrlAddr: "127.0.0.1:19302", Kind: "clean"})
	if err != nil || !moved.GetIssued() {
		t.Fatalf("unreported target move refused during %s: %v %v", phase, moved, err)
	}
	ws, err := r.ws.QueryWorkspace(r.ctx, &control.WorkspaceVolume{VolumeId: "moved"})
	if err != nil || ws.GetLease().GetEpoch() != moved.GetNewEpoch() || ws.GetLease().GetExpiresAtNs() <= time.Now().UnixNano() {
		t.Fatalf("move did not issue a possibly-live lease record: %v %v", ws, err)
	}
	// The issued move and its positive lease record exist, but no renewal
	// reply has reached the guard, and the target still has no report.
	id := &control.WorkspaceIdentity{VolumeId: "moved", ReplicaId: "r1", ServerId: "node-b", Epoch: moved.GetNewEpoch()}
	guard, err := volume.NewWorkspaceLeaseGuard(workspaceRPCView{frontend.Projection{VolumeID: "moved", ReplicaID: "r1", Epoch: moved.GetNewEpoch(), Healthy: true}}, r.ws, id,
		func(context.Context) (uint64, error) {
			t.Fatal("a refused first renewal must not drain an ungranted guard")
			return 0, nil
		}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if guard.Held() || guard.Projection().Healthy {
		t.Fatal("issued move record opened serving before a renewal reply")
	}
	if err := guard.Refresh(r.ctx); err == nil || guard.Held() || guard.Projection().Healthy {
		t.Fatalf("unreported target obtained serving from the issued record: %v", err)
	}
	if err := r.fgProcessHeartbeat("node-b", "", "moved", 1); err != nil {
		t.Fatal(err)
	}
	if err := guard.Refresh(r.ctx); err != nil || !guard.Held() || !guard.Projection().Healthy {
		t.Fatalf("reported target did not serve after an accepted renewal: %v", err)
	}
	releaseOnce()
	if !joined {
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
		joined = true
	}
}
