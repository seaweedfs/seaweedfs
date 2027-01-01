package master

import (
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// diskNodes are the three nodes of vol-rf3 on the real probe round. r1 is the primary, r2 has all that r1
// acknowledged, to entry 100, and r3 is ready but has only 95.
type diskNodes struct {
	profile    string
	r1, r3     control.ProbeAnswer // what these two answer; round, ids and floor are filled in
	r2Plain    atomic.Bool         // r2 answers the plain round
	r2Fence    atomic.Bool         // r2 answers the fencing round
	fencesOfR1 atomic.Int32
	highest    atomic.Uint64 // the highest epoch that a round fenced
}

func startDiskNodes(t *testing.T, h *Host, n *diskNodes) {
	t.Helper()
	h.SetPromotionEvidenceProvider(h.NewRoundPromotionEvidenceProvider(n.profile, nil)) // as blockmaster has it: no known frontier
	node := func(server string, answers func(fence bool) *control.ProbeAnswer) {
		roundNode(t, h.probeHub, server, func(r *control.ProbeRound) *control.ProbeAnswer {
			if r.ReplicaId == "r1" && r.FenceEpoch > 0 {
				n.fencesOfR1.Add(1)
			}
			if r.FenceEpoch > n.highest.Load() {
				n.highest.Store(r.FenceEpoch)
			}
			from := answers(r.FenceEpoch > 0)
			if from == nil {
				return nil
			}
			id := storeOf(r.ReplicaId)
			a := &control.ProbeAnswer{ServerId: server, VolumeId: r.VolumeId, ReplicaId: r.ReplicaId, RoundId: r.RoundId, AckProfile: n.profile, StoreId: id[:], Floor: max(1, r.FenceEpoch),
				DurableEnd: from.DurableEnd, TablePresent: from.DurableEnd > 0, TableValid: from.DurableEnd > 0, ReplicaReady: from.ReplicaReady, PrimaryReady: from.PrimaryReady}
			if a.TableValid {
				a.LastDataEpoch, a.LastDataFirstLsn = 1, 1
			}
			return a
		})
	}
	node("node-a", func(bool) *control.ProbeAnswer { return &n.r1 })
	node("node-b", func(fence bool) *control.ProbeAnswer {
		if fence && !n.r2Fence.Load() || !fence && !n.r2Plain.Load() {
			return nil
		}
		return &control.ProbeAnswer{DurableEnd: 100, ReplicaReady: true}
	})
	node("node-c", func(bool) *control.ProbeAnswer { return &n.r3 })
}

func diskTick(t *testing.T, h *Host, r1, r2, r3 rf3Slot) {
	t.Helper()
	ingestRF3Incarnations(t, h, r1, r2, r3)
	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatal(err)
	}
}

// The disk of the primary failed. Its log can have the highest end, with an
// entry that nobody else has and that was never acknowledged. While r2 is
// silent nothing is published, although r3 is ready: r3 lacks entries that r1
// and r2 acknowledged. Each tick fences at the same epoch. Once r2 answers it is
// the primary: the end of r1 does not count.
func TestThePrimaryWithAFailedDiskIsReplacedByTheReplicaThatHasAll(t *testing.T) {
	failed := rf3Slot{incarnation: "r1-a", reachable: true}
	for _, c := range []struct {
		name  string
		slot  rf3Slot // r1's report: io_error, so not eligible
		r1End uint64
		r2    func(*diskNodes) rf3Slot // how r2 is silent
	}{
		{"r2 is not heard at all", failed, 101, func(*diskNodes) rf3Slot { return silent }},
		{"r2 reports, and answers no round", failed, 101, func(*diskNodes) rf3Slot { return readySlot("r2-a") }},
		{"r2 does not answer the fencing round", failed, 101, func(n *diskNodes) rf3Slot { n.r2Plain.Store(true); return readySlot("r2-a") }},
		{"the store of r1 failed at its start", rf3Slot{incarnation: "r1-b", reachable: true}, 0, func(n *diskNodes) rf3Slot { n.r2Plain.Store(true); return readySlot("r2-a") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newBootGraceMaster(t, Config{})
			defer closeTestMaster(t, h)
			n := &diskNodes{profile: "sync_quorum"}
			n.r1.DurableEnd = c.r1End
			n.r3.DurableEnd, n.r3.ReplicaReady = 95, true
			r2 := c.r2(n)
			startDiskNodes(t, h, n)
			for range 3 {
				diskTick(t, h, c.slot, r2, readySlot("r3-a"))
			}
			expectLineStaysR1(t, h, "r2 is silent")
			if e := n.highest.Load(); n.r2Plain.Load() != (e == 2) || e > 2 {
				t.Errorf("the highest fenced epoch is %d; want 2 where both others answered the plain round, else no fence", e)
			}

			n.r2Plain.Store(true)
			n.r2Fence.Store(true)
			diskTick(t, h, c.slot, readySlot("r2-a"), readySlot("r3-a"))
			expectFailoverToR2(t, h, "r2 answers")
			if info, _ := h.Publisher().LastPublished("vol-rf3", "r2"); info.Primary.FencedEpoch != 2 || info.Primary.DurableLSN != 100 {
				t.Errorf("the evidence of the new line: %+v; want end 100, fenced at 2", info.Primary)
			}
			if f := n.fencesOfR1.Load(); f != 0 {
				t.Errorf("r1 was asked in %d fencing rounds; its answer must not count", f)
			}
		})
	}
}

// The disk of a supporting replica failed: the primary goes on, and nobody is
// fenced against it.
func TestAReplicaWithAFailedDiskDoesNotMoveThePrimary(t *testing.T) {
	for _, profile := range []string{"sync_quorum", "sync_all"} {
		t.Run(profile, func(t *testing.T) {
			h := newBootGraceMaster(t, Config{})
			defer closeTestMaster(t, h)
			n := &diskNodes{profile: profile}
			n.r1.DurableEnd, n.r1.PrimaryReady = 100, true
			n.r3.DurableEnd = 101
			n.r2Plain.Store(true)
			n.r2Fence.Store(true)
			startDiskNodes(t, h, n)
			for range 3 {
				diskTick(t, h, readySlot("r1-a"), readySlot("r2-a"), rf3Slot{incarnation: "r3-a", reachable: true})
			}
			expectLineStaysR1(t, h, "the disk of r3 failed")
			if e := n.highest.Load(); e != 0 {
				t.Errorf("a round fenced at epoch %d; want none", e)
			}
		})
	}
}

// An assignment counts the replicas that are no peers yet: blockmaster needs
// them too when it replaces the primary.
func TestAssignmentFactCountsTheReplicasWithoutAnAddress(t *testing.T) {
	h := newTestMaster(t, t.TempDir())
	defer closeTestMaster(t, h)
	seedRF3Placement(t, h)
	f := newServices(h).assignmentFact(adapter.AssignmentInfo{VolumeID: "vol-rf3", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})
	if f.GetReplicaCount() != 3 || len(f.GetPeers()) != 0 {
		t.Fatalf("replica_count %d with %d peers; want 3 with none, before any heartbeat", f.GetReplicaCount(), len(f.GetPeers()))
	}
}
