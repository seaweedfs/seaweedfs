package master

import (
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/host/bootstrap"
)

// A fenced replace decided by the gate reaches the controller as a failover
// whatever the gate's reason. Here the gate replaces a primary only it reads
// as unacceptable: its node reads format level 0 on a level-1 cluster (not
// placement-eligible), while the primary's own slot flags still read
// reachable and ready, and it still reports (no loss is recorded). The
// controller judges acceptability by those flags alone, so unless the gate
// marks the replaced primary unacceptable in what it submits, the controller
// answers "the current primary is acceptable" on every tick and the fenced
// decision never publishes.
func TestAFencedReplaceOfAPrimaryOnlyTheGateRejectsReachesAReassign(t *testing.T) {
	ctrl, pub, _ := lossCluster(t, authority.TopologyControllerConfig{})
	h, buf := lossMaster(t, &fenceProbe{plain: lossPlain, fenced: lossFenced})
	h.ctrl = ctrl
	h.boot = &bootstrap.DurableAuthorityBootstrap{Publisher: pub}
	h.reads = newReadsLevels(time.Hour)
	h.reads.note("s1", "vol-rf3", "p-r1", 0) // the primary's node reads the old level
	h.reads.note("s2", "vol-rf3", "p-r2", 1)
	h.reads.note("s3", "vol-rf3", "p-r3", 1)
	h.format.v.Store(1)
	t0 := time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC)
	for tick := range 3 {
		now := t0.Add(time.Duration(tick) * time.Second)
		snap := silentPrimary() // r1's flags read reachable and ready
		snap.Volumes[0].Authority, _ = pub.VolumeAuthorityLine("vol-rf3")
		if snap.Volumes[0].Authority.Epoch != 1 {
			break // published
		}
		heard := map[string]time.Time{"r1": now, "r2": now, "r3": now} // r1 still reports: no loss
		h.notePrimaryLosses(rx(heard, now), &snap)
		h.takeGateReplaces()
		h.applyPromotionEvidenceGate(&snap)
		if l := gateLine(t, buf.String(), "vol-rf3"); !regexp.MustCompile(`primary_lost=false decision=replace\(fenced_at=2\)$`).MatchString(l) {
			t.Fatalf("tick %d: gate line %q; want a fenced replace with no loss recorded", tick, l)
		}
		outcomes, err := ctrl.SubmitObservedStateOutcomes(snap, authority.SupportabilityReport{})
		if err != nil {
			t.Fatal(err)
		}
		h.reportReplaces("", nil, outcomes)
	}
	if strings.Contains(buf.String(), "controller: no ask: the current primary is acceptable") {
		t.Fatalf("the controller kept a primary the gate replaced:\n%s", buf.String())
	}
	if !regexp.MustCompile(`decision=replace\(fenced_at=2\) controller: enqueued Reassign r[23] \(failover\)`).MatchString(buf.String()) {
		t.Fatalf("the fenced replace was not enqueued as a failover:\n%s", buf.String())
	}
	waitLossLine(t, pub, "vol-rf3", func(l authority.AuthorityBasis) bool { return l.Epoch == 2 && l.ReplicaID != "r1" })
}
