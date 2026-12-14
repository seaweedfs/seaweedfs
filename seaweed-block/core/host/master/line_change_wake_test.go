package master

import (
	"context"
	"runtime"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// A published line wakes the observation build, through the master's
// wiring of the publisher's line-change hook. The publication is the
// product tick's bind of a created and placed volume, run by the test (the
// master runs no tick by itself), and the order leaves nothing else to wake
// the build:
//   - the master starts; its initial build (#1) and the 1 ms grace's
//     rebuild (#2) finish; the volume is created and placed and its holder's
//     heartbeat ingested; the observation host settles (every build taken
//     has finished, no wake is buffered, no deadline is due within the test:
//     a one-hour freshness window, no GC tick), all read under its lock: N
//     builds done;
//   - the test runs the product tick, which binds the volume;
//   - a build N+1 must follow: nothing but the hook can take it.
func TestMasterRebuildsObservationOnAPublishedLine(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the lifecycle stores need directory fsync")
	}
	h, err := New(Config{
		Listen: "127.0.0.1:0", AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(),
		WorkspaceRPC: true, LifecycleProductLoop: true, LayoutCreateVolume: testLayoutCreateVolume,
		WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) {
			return authority.WorkspaceHead{}, nil
		},
		Freshness: authority.FreshnessConfig{FreshnessWindow: time.Hour, PendingGrace: time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.Start()
	t.Cleanup(func() { closeTestMaster(t, h) })
	c, err := grpc.NewClient(h.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	if _, err := h.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-a", DataAddr: "127.0.0.1:9200", CtrlAddr: "127.0.0.1:9100"}); err != nil {
		t.Fatal(err)
	}
	// settle waits, under the host's lock, until every build taken has
	// finished, no wake is buffered and no deadline timer fires within a
	// minute, with at least atLeast builds done; it returns the builds done.
	settle := func(what string, atLeast uint64) uint64 {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			started, done, buffered, timerAt := h.obs.BuildsForTest()
			if started == done && done >= atLeast && !buffered && (timerAt.IsZero() || timerAt.After(time.Now().Add(time.Minute))) {
				return done
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("%s: the observation host did not settle", what)
		return 0
	}
	settle("startup", 2)
	reviewCreate(t, c, ctx, "v1")
	if _, err := h.Lifecycle().Placements.ApplyPlan(lifecycle.PlacementPlan{VolumeID: "v1", DesiredRF: 1, Candidates: []lifecycle.PlacementCandidate{{VolumeID: "v1", ServerID: "node-a", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}}); err != nil {
		t.Fatal(err)
	}
	reviewHeartbeat(t, c, ctx, "v1", "node-a", "127.0.0.1:10000", "127.0.0.1:10001")
	n := settle("after the heartbeat", 3)
	if _, ok := h.Publisher().VolumeAuthorityLine("v1"); ok {
		t.Fatal("v1 was bound before the product tick: the publication under test is not the test's")
	}
	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatal(err)
	}
	if line := waitAuthorityLine(t, h.Publisher(), "v1"); line.Epoch != 1 {
		t.Fatalf("the product tick bound %+v", line)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, done, _, _ := h.obs.BuildsForTest(); done > n {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no observation build followed the publication (still %d builds): the line-change hook did not wake it", n)
}
