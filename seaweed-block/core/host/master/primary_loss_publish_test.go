package master

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/authority"
)

// lineReader lets the controller read the publisher it feeds.
type lineReader struct {
	mu  sync.Mutex
	pub *authority.Publisher
}

func (r *lineReader) LastAuthorityBasis(volumeID, replicaID string) (authority.AuthorityBasis, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.pub.LastAuthorityBasis(volumeID, replicaID)
}

func (r *lineReader) VolumeAuthorityLine(volumeID string) (authority.AuthorityBasis, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.pub.VolumeAuthorityLine(volumeID)
}

// loadOnS1 is an RF3 volume whose only placeable replica lives on s1: its
// primary adds load to s1 for the controller's rebalance check, and nothing
// else about it can move.
func loadOnS1(volume string) authority.VolumeTopologySnapshot {
	slot := func(r, s string, up bool) authority.ReplicaCandidate {
		return authority.ReplicaCandidate{ReplicaID: volume + "-" + r, ServerID: s, DataAddr: "d-" + volume + r, CtrlAddr: "c-" + volume + r, Reachable: up, ReadyForPrimary: up, Eligible: true}
	}
	return authority.VolumeTopologySnapshot{VolumeID: volume, Slots: []authority.ReplicaCandidate{slot("r1", "s1", true), slot("r2", "s2", false), slot("r3", "s3", false)}}
}

// lossCluster is a controller and an in-memory publisher with vol-rf3 bound
// to r1 at epoch 1 on s1, plus extra volumes whose primaries are on s1 (load). The publisher
// runs until stop is called.
func lossCluster(t *testing.T, cfg authority.TopologyControllerConfig, extra ...string) (*authority.TopologyController, *authority.Publisher, func()) {
	t.Helper()
	reader := &lineReader{}
	ctrl := authority.NewTopologyController(cfg, reader)
	pub := authority.NewPublisher(ctrl)
	reader.mu.Lock()
	reader.pub = pub
	reader.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = pub.Run(ctx); close(done) }()
	seed := silentPrimary()
	for i := 1; i < 3; i++ { // only r1 placeable: the bind picks it
		seed.Volumes[0].Slots[i].Reachable = false
	}
	seed.Volumes[0].Authority = authority.AuthorityBasis{}
	for _, v := range extra {
		seed.Volumes = append(seed.Volumes, loadOnS1(v))
	}
	if err := ctrl.SubmitClusterSnapshot(seed); err != nil {
		t.Fatal(err)
	}
	waitLossLine(t, pub, "vol-rf3", func(l authority.AuthorityBasis) bool { return l.Assigned && l.ReplicaID == "r1" && l.Epoch == 1 })
	for _, v := range extra {
		waitLossLine(t, pub, v, func(l authority.AuthorityBasis) bool { return l.Assigned })
	}
	stop := func() { cancel(); <-done }
	t.Cleanup(func() {
		select {
		case <-done:
		default:
			stop()
		}
	})
	return ctrl, pub, stop
}

func waitLossLine(t *testing.T, pub *authority.Publisher, volume string, ok func(authority.AuthorityBasis) bool) authority.AuthorityBasis {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		l, _ := pub.VolumeAuthorityLine(volume)
		if ok(l) {
			return l
		}
		if time.Now().After(deadline) {
			t.Fatalf("volume %s: line %+v never matched", volume, l)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// lossTicks runs the loss bookkeeping and the gate for vol-rf3 bound to r1
// at epoch 1 whose flags still read acceptable, at t0 (the line's
// sighting), half a window and a window later, and returns the last snapshot
// as the controller would get it.
func lossTicks(h *Host, extra ...string) authority.ClusterSnapshot {
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	last := map[string]time.Time{"r1": t0, "r2": t0, "r3": t0}
	var snap authority.ClusterSnapshot
	for _, now := range []time.Time{t0, t0.Add(time.Second), t0.Add(2 * time.Second)} {
		snap = silentPrimary()
		snap.Volumes[0].Authority = authority.AuthorityBasis{Assigned: true, ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, DataAddr: "d-r1", CtrlAddr: "c-r1"}
		for _, v := range extra {
			snap.Volumes = append(snap.Volumes, loadOnS1(v))
			last[v+"-r1"] = now // the load volumes' primaries keep reporting
		}
		h.notePrimaryLosses(rx(last, now), &snap)
		h.applyPromotionEvidenceGate(&snap)
	}
	return snap
}

// A fenced replacement of a lost primary whose flags still read acceptable
// is published: the controller and publisher fed with the gate's snapshot
// move vol-rf3 to a survivor at the fenced epoch 2. Control: when the
// fencing round counts too few, nothing is published and r1 keeps epoch 1.
func TestALostPrimarysFencedReplacementIsPublished(t *testing.T) {
	t.Run("fenced: published at the fenced epoch", func(t *testing.T) {
		ctrl, pub, _ := lossCluster(t, authority.TopologyControllerConfig{})
		h, _ := lossMaster(t, &fenceProbe{plain: lossPlain, fenced: lossFenced})
		snap := lossTicks(h)
		snap.Volumes[0].Authority, _ = pub.VolumeAuthorityLine("vol-rf3")
		if err := ctrl.SubmitClusterSnapshot(snap); err != nil {
			t.Fatal(err)
		}
		l := waitLossLine(t, pub, "vol-rf3", func(l authority.AuthorityBasis) bool { return l.Epoch == 2 })
		if l.ReplicaID != "r2" && l.ReplicaID != "r3" {
			t.Fatalf("published %+v; want a fenced survivor at epoch 2", l)
		}
	})
	t.Run("too few: nothing published", func(t *testing.T) {
		ctrl, pub, _ := lossCluster(t, authority.TopologyControllerConfig{})
		h, _ := lossMaster(t, &fenceProbe{plain: lossPlain, fenced: fencedAs(PromotionCandidateEvidence{ReplicaID: "r2", Ready: true, DurableLSN: 10, Floor: 2, TableValid: true})})
		snap := lossTicks(h)
		snap.Volumes[0].Authority, _ = pub.VolumeAuthorityLine("vol-rf3")
		if err := ctrl.SubmitClusterSnapshot(snap); err != nil {
			t.Fatal(err)
		}
		time.Sleep(300 * time.Millisecond)
		if l, _ := pub.VolumeAuthorityLine("vol-rf3"); l.ReplicaID != "r1" || l.Epoch != 1 {
			t.Fatalf("a too-few round published %+v", l)
		}
	})
}

// Under load skew, with a profile that allows a planned move (sync_all), the
// fenced replacement still leaves the controller as a failover carrying the
// fenced epoch, never as a planned rebalance without it: the publisher then
// refuses it if the line moved on before it is applied (ErrFenceSuperseded,
// bind_volume_genesis_test.go).
func TestALostPrimarysReplacementKeepsItsFencedEpochUnderSkew(t *testing.T) {
	ctrl, pub, stop := lossCluster(t, authority.TopologyControllerConfig{RebalanceSkew: 1}, "load-a", "load-b")
	stop() // the next ask is taken here, not applied
	plain := lossPlain
	plain.AckProfile = "sync_all"
	h, _ := lossMaster(t, &fenceProbe{plain: plain, fenced: lossFenced})
	snap := lossTicks(h, "load-a", "load-b")
	snap.Volumes[0].Authority, _ = pub.VolumeAuthorityLine("vol-rf3")
	for i := 1; i < len(snap.Volumes); i++ {
		snap.Volumes[i].Authority, _ = pub.VolumeAuthorityLine(snap.Volumes[i].VolumeID)
	}
	if err := ctrl.SubmitClusterSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for {
		ask, err := ctrl.Next(ctx)
		if err != nil {
			t.Fatalf("no ask for vol-rf3: %v", err)
		}
		if ask.VolumeID != "vol-rf3" {
			continue
		}
		if ask.Intent != authority.IntentReassign || ask.Evidence.FencedEpoch != 2 || ask.Evidence.Basis != adapter.BasisFenced {
			t.Fatalf("ask %+v; want a reassign fenced at epoch 2 (BasisFenced), not a planned move", ask)
		}
		return
	}
}
