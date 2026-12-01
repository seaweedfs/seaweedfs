package master

import (
	"runtime"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// A published line wakes the observation build, through the master's
// wiring of the publisher's line-change hook: a volume reported once (no
// heartbeat follows) is bound by the controller, and the next build carries
// that line. Timestamp-only heartbeats wake nothing, so without the wiring
// the build would keep the unbound basis until some unrelated change.
func TestMasterRebuildsObservationOnAPublishedLine(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the lifecycle stores need directory fsync")
	}
	h, err := New(Config{
		AuthorityStoreDir: t.TempDir(),
		LifecycleStoreDir: t.TempDir(),
		Listen:            "127.0.0.1:0",
		// No expiry and no GC wake within the test.
		Freshness: authority.FreshnessConfig{FreshnessWindow: time.Hour},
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
	if err := h.obs.IngestHeartbeat(authority.HeartbeatMessage{
		ServerID: "node-a", SentAt: time.Now().UTC(), Reachable: true, Eligible: true,
		Slots: []authority.HeartbeatSlot{{VolumeID: "v1", ReplicaID: "r1", DataAddr: "127.0.0.1:9201", CtrlAddr: "127.0.0.1:9101", Reachable: true, ReadyForPrimary: true, Eligible: true}},
	}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if line, ok := h.Publisher().VolumeAuthorityLine("v1"); ok && line.Assigned {
			if b, have := h.obs.LastBuild(); have {
				for _, v := range b.Snapshot.Volumes {
					if v.VolumeID == "v1" && v.Authority.Assigned && v.Authority.Epoch == line.Epoch {
						return
					}
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	line, ok := h.Publisher().VolumeAuthorityLine("v1")
	b, _ := h.obs.LastBuild()
	t.Fatalf("published line %+v (%v), but the last build's volumes are %+v", line, ok, b.Snapshot.Volumes)
}
