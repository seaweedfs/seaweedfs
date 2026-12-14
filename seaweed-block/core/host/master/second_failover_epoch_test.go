package master

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// rf3SecondFailover is an RF3 snapshot after one failover: the line is at
// epoch 2 with primary r2 (A), which is not acceptable; r1 (P, the epoch-1
// primary, returned) and r3 (B) survive.
func rf3SecondFailover() authority.ClusterSnapshot {
	slot := func(r, s string, up bool) authority.ReplicaCandidate {
		return authority.ReplicaCandidate{ReplicaID: r, ServerID: s, DataAddr: "d-" + r, CtrlAddr: "c-" + r, Reachable: up, ReadyForPrimary: up, Eligible: true}
	}
	return authority.ClusterSnapshot{
		Servers: []authority.ServerObservation{{ServerID: "s1", Reachable: true, Eligible: true}, {ServerID: "s2", Reachable: true, Eligible: true}, {ServerID: "s3", Reachable: true, Eligible: true}},
		Volumes: []authority.VolumeTopologySnapshot{{
			VolumeID:  "vol-rf3",
			Authority: authority.AuthorityBasis{Assigned: true, ReplicaID: "r2", Epoch: 2, EndpointVersion: 2, DataAddr: "d-r2", CtrlAddr: "c-r2"},
			Slots:     []authority.ReplicaCandidate{slot("r1", "s1", true), slot("r2", "s2", false), slot("r3", "s3", true)},
		}},
	}
}

// The second failover of an RF3 sync_quorum volume. P (r1) served at epoch 1
// and wrote unshipped entries before it died; A (r2) was promoted at epoch 2
// on an empty volume and wrote LSN 1, acknowledged with B (r3); P returned
// as a replica; A died. In the epoch-3 fencing round both survivors answer
// ready on valid tables. B's entry at LSN 1 is the acknowledged one (data
// epoch 2); P's entries are from epoch 1 and were never acknowledged. The
// gate must not hand the volume to P: that loses the acknowledged write.
func TestPromotionGate_SecondFailoverDoesNotPromoteAnUnshippedOlderEpoch(t *testing.T) {
	b := PromotionCandidateEvidence{ReplicaID: "r3", Ready: true, DurableLSN: 1, LastDataEpoch: 2, LastDataFirstLSN: 1, Floor: 3, TableValid: true}
	for _, c := range []struct {
		name string
		p    PromotionCandidateEvidence
	}{
		{"one unshipped entry: a tie at LSN 1", PromotionCandidateEvidence{ReplicaID: "r1", Ready: true, DurableLSN: 1, LastDataEpoch: 1, LastDataFirstLSN: 1, Floor: 3, TableValid: true}},
		{"two unshipped entries: a longer stale tail", PromotionCandidateEvidence{ReplicaID: "r1", Ready: true, DurableLSN: 2, LastDataEpoch: 1, LastDataFirstLSN: 1, Floor: 3, TableValid: true}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newTestMasterWithControllerConfig(t, t.TempDir(), authority.TopologyControllerConfig{ExpectedSlotsPerVolume: 3})
			defer closeTestMaster(t, h)
			plain := PromotionProbeResult{AckProfile: "sync_quorum", SyncAckKnown: true, SyncAckLSN: 1, Candidates: []PromotionCandidateEvidence{
				{ReplicaID: "r1", Ready: true, DurableLSN: c.p.DurableLSN, LastDataEpoch: 1, LastDataFirstLSN: 1},
				{ReplicaID: "r3", Ready: true, DurableLSN: 1, LastDataEpoch: 2, LastDataFirstLSN: 1},
			}}
			h.SetPromotionEvidenceProvider(&fenceProbe{plain: plain, fenced: fencedAs(c.p, b)})
			snap := rf3SecondFailover()
			h.applyPromotionEvidenceGate(&snap)
			allowed := map[string]bool{}
			for _, s := range snap.Volumes[0].Slots {
				if s.ReplicaID != "r2" && s.ReadyForPrimary {
					allowed[s.ReplicaID] = true
				}
			}
			if allowed["r1"] {
				t.Errorf("the gate allows r1 (unshipped epoch-1 entries, end %d) to take the volume over r3's acknowledged epoch-2 write at LSN 1: allowed %v", c.p.DurableLSN, allowed)
			}
			if pick, ok := chooseAllowedPromotionTarget(snap.Volumes[0], PromotionProbeResult{Candidates: []PromotionCandidateEvidence{c.p, b}}, allowed); ok && pick.ReplicaID == "r1" {
				t.Errorf("the promotion target is r1; want r3 (the acknowledged write)")
			}
		})
	}
}
