package master

import (
	"log"
	"regexp"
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
// of the survivors: they do not touch what the decision depends on. It is
// dropped only when a fact it depends on is newer: the replaced primary
// reported again.
func TestAFencedReplaceSurvivesNewerSurvivorFactsOnly(t *testing.T) {
	t1 := time.Date(2026, 12, 7, 2, 0, 0, 0, time.UTC)
	t2 := t1.Add(500 * time.Millisecond)
	for _, c := range []struct {
		name  string
		newer []string // the replicas whose facts the intervening intake has at t2
		want  string
	}{
		{"newer survivor facts: still a failover", []string{"r2", "r3"}, `decision=replace\(fenced_at=2\) controller: enqueued Reassign r[23] \(failover\)`},
		{"the replaced primary reported again: dropped", []string{"r1"}, `decision=replace\(fenced_at=2\) controller: no ask: superseded slot facts`},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctrl, pub, stop := lossCluster(t, authority.TopologyControllerConfig{})
			stop() // the enqueued ask stays queued: the outcome is the controller's alone
			h, buf := lossMaster(t, &fenceProbe{plain: lossPlain, fenced: lossFenced})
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
				for _, r := range c.newer {
					if bg.Volumes[0].Slots[si].ReplicaID == r {
						bg.Volumes[0].Slots[si].ObservedAt = t2
					}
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
