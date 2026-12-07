package master

import (
	"log"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// stampFacts gives every slot of snap its process incarnation ("<replica>-a")
// and the observation time at.
func stampFacts(snap *authority.ClusterSnapshot, at time.Time) {
	for vi := range snap.Volumes {
		for si := range snap.Volumes[vi].Slots {
			s := &snap.Volumes[vi].Slots[si]
			s.Incarnation, s.ObservedAt = s.ReplicaID+"-a", at
		}
	}
}

// The gate's snapshot is taken before its (remote) probes and submitted
// after them; the background observation host shares the controller and
// may submit newer facts in between. A fenced replace survives newer facts
// that do not touch what the decision depends on: survivors heartbeating
// with the same process, or a survivor the round neither picked nor
// counted restarting. It is dropped when a fact it depends on is newer:
// the replaced primary reported again, or a new process of the target or
// of a member the round counted (its evidence came from a process that no
// longer exists); the next tick probes again.
func TestAFencedReplaceSurvivesNewerFactsItDoesNotDependOn(t *testing.T) {
	t1 := time.Date(2026, 12, 7, 2, 0, 0, 0, time.UTC)
	t2 := t1.Add(500 * time.Millisecond)
	// syncAll counts r2 alone (RF3 sync_all needs one fenced survivor): r3
	// answers the round without taking its floor, so it is not counted.
	syncAllPlain := lossPlain
	syncAllPlain.AckProfile = "sync_all"
	syncAllFenced := fencedAs(
		PromotionCandidateEvidence{ReplicaID: "r2", Ready: true, DurableLSN: 10, Floor: 2, TableValid: true},
		PromotionCandidateEvidence{ReplicaID: "r3", Ready: true, DurableLSN: 10, Floor: 1, TableValid: true})
	const kept = `decision=replace\(fenced_at=2\) controller: enqueued Reassign r[23] \(failover\)`
	const dropped = `decision=replace\(fenced_at=2\) controller: no ask: superseded slot facts`
	for _, c := range []struct {
		name      string
		plain     PromotionProbeResult
		fenced    func(authority.AuthorityBasis, []PromotionCandidateEvidence) (PromotionProbeResult, error)
		newer     []string // the replicas whose facts the intervening intake has at t2
		restarted []string // of those, the ones reporting a new process
		want      string
	}{
		{"newer survivor facts: still a failover", lossPlain, lossFenced, []string{"r2", "r3"}, nil, kept},
		{"the replaced primary reported again: dropped", lossPlain, lossFenced, []string{"r1"}, nil, dropped},
		{"a new process of the target: dropped", syncAllPlain, syncAllFenced, []string{"r2"}, []string{"r2"}, dropped},
		{"a new process of a counted member: dropped", lossPlain, lossFenced, []string{"r2", "r3"}, []string{"r2", "r3"}, dropped},
		{"a new process of an uncounted survivor: still a failover", syncAllPlain, syncAllFenced, []string{"r3"}, []string{"r3"}, `decision=replace\(fenced_at=2\) controller: enqueued Reassign r2 \(failover\)`},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctrl, pub, stop := lossCluster(t, authority.TopologyControllerConfig{})
			stop() // the enqueued ask stays queued: the outcome is the controller's alone
			h, buf := lossMaster(t, &fenceProbe{plain: c.plain, fenced: c.fenced})
			h.ctrl = ctrl
			line, _ := pub.VolumeAuthorityLine("vol-rf3")
			gated := lossTicks(h) // facts read before the probe
			gated.Volumes[0].Authority = line
			stampFacts(&gated, t1)
			if l := gateLine(t, buf.String(), "vol-rf3"); !strings.HasSuffix(l, "decision=replace(fenced_at=2)") {
				t.Fatalf("fixture: gate line %q; want a fenced replace", l)
			}
			// The background intake during the probe: the same flags, newer.
			bg := silentPrimary()
			bg.Volumes[0].Authority = line
			stampFacts(&bg, t1)
			for si := range bg.Volumes[0].Slots {
				s := &bg.Volumes[0].Slots[si]
				if slices.Contains(c.newer, s.ReplicaID) {
					s.ObservedAt = t2
				}
				if slices.Contains(c.restarted, s.ReplicaID) {
					s.Incarnation = s.ReplicaID + "-b"
				}
			}
			if err := ctrl.SubmitClusterSnapshot(bg); err != nil {
				t.Fatal(err)
			}
			outcomes, err := ctrl.SubmitObservedStateOutcomes(gated, authority.SupportabilityReport{})
			if err != nil {
				t.Fatal(err)
			}
			h.reportReplaces("", nil, outcomes)
			if !regexp.MustCompile(c.want).MatchString(buf.String()) {
				t.Fatalf("no line matching %q:\n%s", c.want, buf.String())
			}
		})
	}
}

// The same through the production tick: a survivor heartbeat that the
// background observation host submits while the gate's probe is in flight
// does not keep the volume on a primary the gate replaced.
func TestAProductTickReplaceSurvivesASurvivorHeartbeatDuringTheProbe(t *testing.T) {
	buf := &lockedBuffer{}
	h := newBootGraceMaster(t, Config{Logger: log.New(buf, "", 0)})
	defer closeTestMaster(t, h)
	p := probeOf(t, h)
	ineligible := restarting
	ineligible.eligible = false
	ingestRF3Incarnations(t, h, ineligible, readySlot("r2-a"), readySlot("r3-a"))
	p.holdNext()
	done := make(chan error, 1)
	go func() { _, err := h.RunLifecycleProductTick(); done <- err }()
	<-p.entered // the tick's snapshot is taken
	time.Sleep(2 * time.Millisecond)
	ingestRF3Incarnations(t, h, silent, readySlot("r2-a"), readySlot("r3-a"))
	topo, ok := acceptedTopologyFromPlacementIntents(h.Lifecycle().Placements.ListPlacements())
	if !ok {
		t.Fatal("no accepted topology from placements")
	}
	bg := authority.BuildSnapshot(h.obs.Store().Snapshot(), topo, h.Publisher())
	if err := h.ctrl.SubmitObservedState(bg.Snapshot, bg.Report); err != nil {
		t.Fatal(err)
	}
	close(p.release)
	if err := <-done; err != nil {
		t.Fatalf("product tick: %v", err)
	}
	waitLogLine(t, buf, `promotion gate volume=vol-rf3 decision=replace\(fenced_at=2\) controller: `, 5*time.Second)
	if strings.Contains(buf.String(), "controller: no ask: superseded slot facts") {
		t.Fatalf("the survivor heartbeat dropped the gate's replace:\n%s", buf.String())
	}
	expectFailoverToR2(t, h, "fenced survivors")
}
