package master

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/authority"
)

// An iSCSI login portal asks for the address of a volume by its target name.
// It gets the one of the primary, the next primary's after a failover, and
// never the one of another replica.
func TestISCSITargetIsWhereThePrimaryTakesLogins(t *testing.T) {
	const name = "iqn.2026-05.io.seaweedfs:pvc-a"
	h := newTestMasterWithControllerConfig(t, t.TempDir(), authority.TopologyControllerConfig{ExpectedSlotsPerVolume: 3})
	defer closeTestMaster(t, h)
	check := func(when, name, addr string, known bool) {
		t.Helper()
		if gotAddr, gotKnown := h.ISCSITarget(name); gotAddr != addr || gotKnown != known {
			t.Errorf("%s: %s is at %q, known %v; want %q, %v", when, name, gotAddr, gotKnown, addr, known)
		}
	}
	check("before the volume is made", name, "", false)
	seedObservationSnapshotVolume(t, h)
	check("before it has nodes", name, "", true)
	seedRF3PlacementForServers(t, h, "pvc-a", "node-a", "node-b", "node-c")
	check("before it has a primary", name, "", true)

	ingestObservationSnapshotRF3(t, h, true, true, true)
	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatal(err)
	}
	waitAuthorityReplica(t, h.Publisher(), "pvc-a", "r1")
	check("primary r1", name, "192.168.1.181:3260", true)
	check("primary r1", "iqn.2026-05.example:pvc-a", "", false)
	check("primary r1", "iqn.2026-05.io.seaweedfs:pvc-b", "", false)

	if err := h.Controller().SubmitAssignmentAsk(authority.AssignmentAsk{
		VolumeID: "pvc-a", ReplicaID: "r2", DataAddr: "192.168.1.184:19101", CtrlAddr: "192.168.1.184:19102",
		Intent: authority.IntentReassign, Evidence: adapter.PrimaryEvidence{Kind: adapter.PrimaryKindForced},
	}); err != nil {
		t.Fatal(err)
	}
	waitAuthorityReplica(t, h.Publisher(), "pvc-a", "r2")
	check("primary r2", name, "192.168.1.184:3260", true)

	// The process of r2 is up again and does not take logins yet.
	if err := ingestV11(h, authority.Observation{ServerID: "node-b", ObservedAt: time.Now().UTC().Add(time.Second),
		Server: authority.ServerFact{Reachable: true, Eligible: true},
		Slots: []authority.SlotFact{{VolumeID: "pvc-a", ReplicaID: "r2", DataAddr: "192.168.1.184:19101", CtrlAddr: "192.168.1.184:19102",
			Reachable: true, Eligible: true, EvidenceScore: 29}}}); err != nil {
		t.Fatal(err)
	}
	check("primary r2 without a frontend", name, "", true)
}
