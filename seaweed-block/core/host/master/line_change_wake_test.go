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
	// settle waits until no wake is buffered and no rebuild runs, twice in a
	// row with the same count (a deadline timer could fire in between), and
	// returns the count.
	settle := func(what string) uint64 {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			n1, ok1 := h.obs.BuildsForTest()
			time.Sleep(50 * time.Millisecond)
			n2, ok2 := h.obs.BuildsForTest()
			if ok1 && ok2 && n1 == n2 && n1 > 0 {
				return n2
			}
		}
		t.Fatalf("%s: the observation host did not settle", what)
		return 0
	}
	waitAfter := func(what string, after uint64, ok func(authority.BuildResult) bool) uint64 {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			n, _ := h.obs.BuildsForTest()
			if b, have := h.obs.LastBuild(); have && n > after && ok(b) {
				return n
			}
			time.Sleep(10 * time.Millisecond)
		}
		b, _ := h.obs.LastBuild()
		t.Fatalf("%s: no build after #%d satisfied it; last build %+v", what, after, b.Snapshot.Volumes)
		return 0
	}
	// The initial build and the 1 ms grace's rebuild, drained.
	before := settle("startup")
	if err := h.obs.IngestHeartbeat(authority.HeartbeatMessage{
		ServerID: "node-a", SentAt: time.Now().UTC(), Reachable: true, Eligible: true,
		Slots: []authority.HeartbeatSlot{{VolumeID: "v1", ReplicaID: "r1", DataAddr: "127.0.0.1:9201", CtrlAddr: "127.0.0.1:9101", Reachable: true, ReadyForPrimary: true, Eligible: true}},
	}); err != nil {
		t.Fatal(err)
	}
	// The heartbeat's build: a new build, v1 supported.
	waitAfter("the heartbeat's build", before, func(b authority.BuildResult) bool {
		for _, v := range b.Snapshot.Volumes {
			if v.VolumeID == "v1" {
				return true
			}
		}
		return false
	})
	// The controller binds v1; its publication is the only wake left.
	for wait := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if line, ok := h.Publisher().VolumeAuthorityLine("v1"); ok && line.Assigned {
			break
		}
		if time.Now().After(wait) {
			t.Fatal("the controller did not bind v1")
		}
	}
	line, _ := h.Publisher().VolumeAuthorityLine("v1")
	// Settled again: any build the heartbeat's wake caused has run. If the
	// last build already carries the line, it came after the publication,
	// so from the hook (the heartbeat's single wake was consumed by a build
	// that saw no line); otherwise a later build must bring it.
	settled := settle("after the publication")
	if b, have := h.obs.LastBuild(); have {
		for _, v := range b.Snapshot.Volumes {
			if v.VolumeID == "v1" && v.Authority.Assigned && v.Authority.Epoch == line.Epoch {
				return
			}
		}
	}
	waitAfter("the build after the publication", settled, func(b authority.BuildResult) bool {
		for _, v := range b.Snapshot.Volumes {
			if v.VolumeID == "v1" && v.Authority.Assigned && v.Authority.Epoch == line.Epoch {
				return true
			}
		}
		return false
	})
}
