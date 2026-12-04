package master

import (
	"context"
	"errors"
	"fmt"
	"log"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// The standalone default has no lifecycle product tick. After the startup
// sweep meets the conservative reload floor, retirement must still run again.
func TestStandaloneRestartRetriesSpecRetirementAfterLeaseFloor(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Linux lifecycle/authority directory fsync restart witness")
	}
	var now atomic.Int64
	now.Store(time.Now().Add(-2 * time.Minute).UnixNano())
	first, conn, ctx := reviewBindingHostBeforeStart(t, func(context.Context, string) (authority.WorkspaceHead, error) {
		return authority.WorkspaceHead{Gen: 2}, authority.ErrWorkspaceHeadUnclaimed
	}, func(h *Host) {
		authority.WithWorkspaceLeaseConfig(30*time.Second, func() time.Time { return time.Unix(0, now.Load()) })(h.Publisher())
	})
	reviewCreate(t, conn, ctx, "gone")
	ws := control.NewWorkspaceServiceClient(conn)
	if _, err := ws.RegisterWorkspaceBinding(ctx, &control.WorkspaceBinding{VolumeId: "gone", ServerId: "node-a", DataAddr: "127.0.0.1:10000", CtrlAddr: "127.0.0.1:10001"}); err != nil {
		t.Fatal(err)
	}
	if _, err := ws.PlaceWorkspace(ctx, &control.WorkspacePlacement{VolumeId: "gone", ServerId: "node-a", ReplicaId: "r1"}); err != nil {
		t.Fatal(err)
	}
	reviewHeartbeat(t, conn, ctx, "gone", "node-a", "127.0.0.1:10000", "127.0.0.1:10001")
	if _, err := first.RunLifecycleProductTick(); err != nil {
		t.Fatal(err)
	}
	line := waitAuthorityLine(t, first.Publisher(), "gone")
	if _, err := ws.RenewWorkspaceLease(ctx, &control.WorkspaceIdentity{VolumeId: "gone", ReplicaId: "r1", Epoch: line.Epoch, ServerId: "node-a"}); err != nil {
		t.Fatal(err)
	}
	// The original grant really ended before the terminal delete. The fresh
	// publisher below uses its normal clock and reconstructs its own floor.
	now.Store(time.Now().UnixNano())
	if err := first.VolumeDeleteAuthority("gone", "delete-gone").Reserve(ctx); err != nil {
		t.Fatal(err)
	}
	if err := first.Publisher().NoLiveWorkspaceLease(ctx, "gone"); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Lifecycle().Volumes.CreateVolume(lifecycle.VolumeSpec{VolumeID: "live", SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Lifecycle().Placements.ApplyPlan(lifecycle.PlacementPlan{VolumeID: "live", DesiredRF: 1, Candidates: []lifecycle.PlacementCandidate{{VolumeID: "live", ServerID: "node-b", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}}); err != nil {
		t.Fatal(err)
	}
	cfg := first.cfg
	logs := &syncBuffer{}
	cfg.Logger = log.New(logs, "", 0)
	cfg.LifecycleProductLoop = false
	var headReads atomic.Int32
	cfg.LayoutReadHead = func(_ context.Context, spec lifecycle.VolumeSpec) (layout.Head, error) {
		if spec.VolumeID != "gone" {
			t.Errorf("read unrelated unreserved volume %q", spec.VolumeID)
		}
		headReads.Add(1)
		return layout.Head{State: layout.StateDeleted}, nil
	}
	closeTestMaster(t, first)
	fresh, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeTestMaster(t, fresh) })
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	if err := fresh.Publisher().NoLiveWorkspaceLease(ctx, "gone"); err == nil {
		t.Fatal("fixture did not reconstruct the restart floor")
	}
	if err := fresh.PruneUnusedSpecPlacements(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := fresh.ReconcileDeletedSpecVolumes(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := fresh.Lifecycle().Volumes.GetVolume("gone"); !ok {
		t.Fatal("startup retired before the reload floor")
	}
	if headReads.Load() != 0 {
		t.Fatal("startup read HEAD before proving the lease ended")
	}
	fresh.Start()
	// No RetireHost RPC or product tick: either one would exercise a different
	// path and could hide a missing standalone retry.
	poll := time.NewTicker(20 * time.Millisecond)
	defer poll.Stop()
	for {
		if _, ok := fresh.Lifecycle().Volumes.GetVolume("gone"); !ok {
			break
		}
		select {
		case <-poll.C:
		case <-ctx.Done():
			t.Fatal("deleted spec-removed record remains after the restart floor without a product tick")
		}
	}
	if _, ok := fresh.Lifecycle().Placements.GetPlacement("gone"); ok {
		t.Fatal("retired volume still has a placement")
	}
	if _, ok := fresh.Publisher().VolumeAuthorityLine("gone"); ok {
		t.Fatal("retired volume still has authority")
	}
	if !fresh.Lifecycle().Deletions.CommittedSnapshot("gone") {
		t.Fatal("retirement removed the permanent tombstone")
	}
	if headReads.Load() != 1 {
		t.Fatalf("retirement HEAD reads=%d, want one post-floor read", headReads.Load())
	}
	if _, ok := fresh.Lifecycle().Volumes.GetVolume("live"); !ok {
		t.Fatal("retirement removed an unreserved volume")
	}
	if work := fresh.volumesServedBy("node-a"); len(work) != 0 {
		t.Fatalf("retired volume still holds host work: %v", work)
	}
	if work := fresh.volumesServedBy("node-b"); !slices.Equal(work, []string{"live"}) {
		t.Fatalf("unrelated host work after retirement=%v, want only live", work)
	}
	for _, volume := range fresh.ObservationSnapshot(time.Now()).Volumes {
		if volume.VolumeID == "gone" {
			t.Fatalf("retired volume remains in status: %+v", volume)
		}
	}
	freshConn, err := grpc.NewClient(fresh.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer freshConn.Close()
	if _, err := control.NewLifecycleServiceClient(freshConn).RetireHost(ctx, &control.RetireHostRequest{ServerId: "node-a", Confirm: "node-a"}); err != nil {
		t.Fatalf("retired volume still blocks retire-host: %v", err)
	}
	for _, reason := range []string{"reason=lease_not_proven_ended", "reason=not_reserved"} {
		if !strings.Contains(logs.String(), reason) {
			t.Fatalf("startup silently skipped work: missing %s in %s", reason, logs.String())
		}
	}
}

func TestRetirementLeaseBarrierIsOnlyASchedulingHint(t *testing.T) {
	at := time.Now().Add(time.Minute).UTC()
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{fmt.Errorf("workspace delete: live until %s: lease expiry plus clock-skew margin has not elapsed", at.Format(time.RFC3339Nano)), true},
		{errors.New("workspace delete: authority records were skipped during recovery; lease absence is unknown"), false},
		{errors.New("workspace delete: lease persistence uncertain; restart required"), false},
		{errors.New("workspace delete: live until invalid: invalid hint"), false},
	} {
		got, ok := retirementLeaseBarrier(tc.err)
		if ok != tc.want || (ok && !got.Equal(at)) {
			t.Fatalf("%v -> %s, %v; want scheduling hint=%v", tc.err, got, ok, tc.want)
		}
	}
}

func TestPostFloorRetirementTimerJoinsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	h := &Host{specDesired: map[string]bool{}, retirementRetryAt: time.Now().Add(time.Hour), log: log.New(&syncBuffer{}, "", 0)}
	h.startPostFloorRetirement(ctx)
	cancel()
	done := make(chan struct{})
	go func() { h.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cancel did not join the post-floor timer")
	}
}
