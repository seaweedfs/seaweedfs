package master

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/ops"
)

func observedVolume(t *testing.T, cluster ops.ClusterEvidence, id string) ops.VolumeEvidence {
	t.Helper()
	for _, v := range cluster.Volumes {
		if v.VolumeID == id {
			return v
		}
	}
	t.Fatalf("volume %s missing from %+v", id, cluster.Volumes)
	return ops.VolumeEvidence{}
}

// A volume whose holder released its lease cleanly (the master recorded its
// revocation ACK at the line's epoch) is reported stopped, from the master's
// own lease record. A revocation not yet acknowledged is not a stop, and the
// next move to a new epoch is no longer stopped.
func TestObservationReportsACleanlyStoppedVolumeStopped(t *testing.T) {
	h, c, ctx := reviewBindingHost(t)
	reviewLegacyBind(t, h, c, ctx, "vs")
	p := h.Publisher()
	if _, err := p.RenewWorkspaceLease(ctx, "vs", "r1", 1, h.formatReadProof("vs", "r1", "node-a", 1)); err != nil {
		t.Fatal(err)
	}
	if err := p.BeginWorkspaceRevocation(ctx, "vs", "r1", 1); err != nil {
		t.Fatal(err)
	}
	if v := observedVolume(t, h.ObservationSnapshot(time.Now().UTC()), "vs"); v.Status == ops.ObservationStatusStopped {
		t.Fatalf("a revocation not yet acknowledged reads stopped: %+v", v)
	}
	head := authority.WorkspaceHead{Gen: 9, Epoch: 1, Holder: "node-a/r1", RemoteLSN: 42, Detached: true}
	if err := p.AckWorkspaceRevocation(ctx, "vs", authority.WorkspaceRevokeAck{ReplicaID: "r1", Epoch: 1, HeadGen: head.Gen, Holder: head.Holder}, head); err != nil {
		t.Fatal(err)
	}
	cluster := h.ObservationSnapshot(time.Now().UTC())
	v := observedVolume(t, cluster, "vs")
	t.Logf("stopped: cluster=%s volume=%+v", cluster.Status, v)
	if v.Status != ops.ObservationStatusStopped || v.Reason != ops.ReasonStoppedCleanly {
		t.Fatalf("a cleanly stopped volume: status=%q reason=%q, want %q %q", v.Status, v.Reason, ops.ObservationStatusStopped, ops.ReasonStoppedCleanly)
	}
	if got := clusterStatus([]ops.VolumeEvidence{v}, nil); got != ops.ObservationStatusOK {
		t.Fatalf("a cleanly stopped volume rolls the cluster up to %q, want ok", got)
	}

	target := lifecycle.WorkspaceBinding{VolumeID: "vs", ServerID: "node-b", DataAddr: "127.0.0.1:20000", CtrlAddr: "127.0.0.1:20001"}
	if err := h.lifecycle.WorkspaceBindings.Register(target); err != nil {
		t.Fatal(err)
	}
	h.reads.note("node-b", "vs", "", 1) // capable target process, before move grant
	moved, err := p.MoveWorkspace(ctx, authority.WorkspaceMoveRequest{RequestID: "move-1", VolumeID: "vs", ExpectedReplicaID: "r1", ExpectedHost: "node-a", ExpectedEpoch: 1, TargetReplicaID: "r1", TargetHost: target.ServerID, TargetDataAddr: target.DataAddr, TargetCtrlAddr: target.CtrlAddr, Kind: "clean"}, head)
	if err != nil || !moved.Issued {
		t.Fatalf("move: %+v %v", moved, err)
	}
	if v := observedVolume(t, h.ObservationSnapshot(time.Now().UTC()), "vs"); v.Status == ops.ObservationStatusStopped {
		t.Fatalf("a volume moved to a new epoch still reads stopped: %+v", v)
	}
}

// A committed deletion outranks the old clean-stop ACK even before the
// background retirement reader has populated its disposable NoWork cache.
func TestObservationDeletionOutranksStoppedAndRetiredTopology(t *testing.T) {
	var now atomic.Int64
	now.Store(time.Now().UnixNano())
	h, c, ctx := reviewBindingHostBeforeStart(t, func(context.Context, string) (authority.WorkspaceHead, error) {
		return authority.WorkspaceHead{Gen: 9, Epoch: 1, Holder: "node-a/r1", Detached: true}, nil
	}, func(h *Host) {
		authority.WithWorkspaceLeaseConfig(30*time.Second, func() time.Time { return time.Unix(0, now.Load()) })(h.Publisher())
	})
	reviewLegacyBind(t, h, c, ctx, "vs")
	p := h.Publisher()
	if _, err := p.RenewWorkspaceLease(ctx, "vs", "r1", 1, h.formatReadProof("vs", "r1", "node-a", 1)); err != nil {
		t.Fatal(err)
	}
	if err := p.BeginWorkspaceRevocation(ctx, "vs", "r1", 1); err != nil {
		t.Fatal(err)
	}
	head := authority.WorkspaceHead{Gen: 9, Epoch: 1, Holder: "node-a/r1", Detached: true}
	if err := p.AckWorkspaceRevocation(ctx, "vs", authority.WorkspaceRevokeAck{ReplicaID: "r1", Epoch: 1, HeadGen: 9, Holder: head.Holder}, head); err != nil {
		t.Fatal(err)
	}
	if v := observedVolume(t, h.ObservationSnapshot(time.Now()), "vs"); v.Status != ops.ObservationStatusStopped {
		t.Fatalf("fixture not stopped: %+v", v)
	}
	now.Add(int64(2 * time.Minute))
	if err := h.VolumeDeleteAuthority("vs", "delete-vs").Reserve(ctx); err != nil {
		t.Fatal(err)
	}
	for _, cached := range []string{"", "deleting", "deleted"} {
		if cached != "" {
			h.noWork.Store("vs", cached)
		}
		v := observedVolume(t, h.ObservationSnapshot(time.Now()), "vs")
		if v.Status != ops.ObservationStatusDeleting || clusterStatus([]ops.VolumeEvidence{v}, nil) != ops.ObservationStatusOK {
			t.Errorf("cache=%q: %+v; want informational deleting", cached, v)
		}
		for _, condition := range v.Conditions {
			if strings.Contains(condition.Message, "attach") {
				t.Errorf("delete recommends attach: %+v", condition)
			}
		}
	}
	// The static topology can outlive retirement; it must not resurrect the row.
	h.topo.Volumes = append(h.topo.Volumes, authority.VolumeExpected{VolumeID: "vs"})
	if err := h.Lifecycle().Placements.DeletePlacement("vs"); err != nil {
		t.Fatal(err)
	}
	if err := h.Lifecycle().Volumes.DeleteVolume("vs"); err != nil {
		t.Fatal(err)
	}
	h.noWork.Delete("vs")
	for _, v := range h.ObservationSnapshot(time.Now()).Volumes {
		if v.VolumeID == "vs" {
			t.Fatalf("retired volume resurrected from topology: %+v", v)
		}
	}
}
