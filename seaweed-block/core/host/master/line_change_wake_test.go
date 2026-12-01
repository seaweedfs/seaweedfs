package master

import (
	"runtime"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// A published line wakes the observation build, through the master's
// wiring of the publisher's line-change hook. The order is made
// deterministic so no other wake can stand in for the hook:
//   - the master starts with nothing ingested; its initial build runs, and
//     the 1 ms pending grace's deadline is consumed (its rebuild runs too);
//   - after the builds drain, one heartbeat is ingested: its single wake is
//     consumed by one build whose snapshot already holds it (the snapshot is
//     taken after the wake is received), showing v1 supported and unbound;
//   - the controller binds v1 after that build. No heartbeat follows, no
//     expiry is due (a one-hour window), and there is no GC tick: a later
//     build carrying the line can only come from the hook.
func TestMasterRebuildsObservationOnAPublishedLine(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the lifecycle stores need directory fsync")
	}
	h, err := New(Config{
		AuthorityStoreDir: t.TempDir(),
		LifecycleStoreDir: t.TempDir(),
		Listen:            "127.0.0.1:0",
		Freshness:         authority.FreshnessConfig{FreshnessWindow: time.Hour, PendingGrace: time.Millisecond},
		Topology: authority.AcceptedTopology{Volumes: []authority.VolumeExpected{{
			VolumeID: "v1",
			Slots:    []authority.ExpectedSlot{{ReplicaID: "r1", ServerID: "node-a"}},
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.Start()
	defer closeTestMaster(t, h)
	// settle waits until every build the loop took has finished, no wake is
	// buffered and no deadline timer fires within the test (the one-hour
	// expiry timer stays armed), all read under the host's lock; it returns
	// the builds done.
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
	waitDone := func(what string, n uint64, ok func(authority.BuildResult) bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			_, done, _, _ := h.obs.BuildsForTest()
			if b, have := h.obs.LastBuild(); have && done >= n && ok(b) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		b, _ := h.obs.LastBuild()
		t.Fatalf("%s: no build #%d satisfied it; last build %+v", what, n, b.Snapshot.Volumes)
	}
	carriesLine := func(epoch uint64) func(authority.BuildResult) bool {
		return func(b authority.BuildResult) bool {
			for _, v := range b.Snapshot.Volumes {
				if v.VolumeID == "v1" && v.Authority.Assigned && v.Authority.Epoch == epoch {
					return true
				}
			}
			return false
		}
	}
	// The initial build (#1) and the 1 ms grace's rebuild (#2, with nothing
	// ingested yet) both finished: the grace's deadline is consumed, so no
	// timer can arm after this point and see the heartbeat.
	n := settle("startup", 2)
	if err := h.obs.IngestHeartbeat(authority.HeartbeatMessage{
		ServerID: "node-a", SentAt: time.Now().UTC(), Reachable: true, Eligible: true,
		Slots: []authority.HeartbeatSlot{{VolumeID: "v1", ReplicaID: "r1", DataAddr: "127.0.0.1:9201", CtrlAddr: "127.0.0.1:9101", Reachable: true, ReadyForPrimary: true, Eligible: true}},
	}); err != nil {
		t.Fatal(err)
	}
	// The heartbeat's one build (#n+1) shows v1 supported and unbound: the
	// controller binds only after it.
	waitDone("the heartbeat's build", n+1, func(b authority.BuildResult) bool {
		for _, v := range b.Snapshot.Volumes {
			if v.VolumeID == "v1" {
				return true
			}
		}
		return false
	})
	for wait := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if line, ok := h.Publisher().VolumeAuthorityLine("v1"); ok && line.Assigned {
			break
		}
		if time.Now().After(wait) {
			t.Fatal("the controller did not bind v1")
		}
	}
	line, _ := h.Publisher().VolumeAuthorityLine("v1")
	// Every build after the heartbeat's was taken after the publication (no
	// other wake was left): the hook's. One must come and carry the line.
	waitDone("the hook's build", n+2, carriesLine(line.Epoch))
}
