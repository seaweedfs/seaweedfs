package master

import (
	"log"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/authority"
)

// A replace decision of the promotion gate is followed, on the master's
// log, by what became of it: the ask the controller enqueued, why it
// enqueued none, or that it was not submitted. A replace the controller
// does not act on is otherwise silent until the volume fails to fail over.
func TestAReplaceDecisionLogsWhatTheControllerDidWithIt(t *testing.T) {
	// The gate's replace of the lost r1, fed to a controller bound to r1@1.
	replaced := func(t *testing.T) (*Host, *lockedBuffer, *authority.TopologyController, authority.ClusterSnapshot) {
		t.Helper()
		ctrl, pub, stop := lossCluster(t, authority.TopologyControllerConfig{})
		stop() // the enqueued ask stays queued: the outcome is the controller's alone
		h, buf := lossMaster(t, &fenceProbe{plain: lossPlain, fenced: lossFenced})
		h.ctrl = ctrl
		snap := lossTicks(h)
		snap.Volumes[0].Authority, _ = pub.VolumeAuthorityLine("vol-rf3")
		return h, buf, ctrl, snap
	}
	submit := func(t *testing.T, h *Host, ctrl *authority.TopologyController, snap authority.ClusterSnapshot) {
		t.Helper()
		outcomes, err := ctrl.SubmitObservedStateOutcomes(snap, authority.SupportabilityReport{})
		if err != nil {
			t.Fatal(err)
		}
		h.reportReplaces("", nil, outcomes)
	}
	want := func(t *testing.T, buf *lockedBuffer, pattern string) {
		t.Helper()
		if !regexp.MustCompile(pattern).MatchString(buf.String()) {
			t.Fatalf("no log line matching %q:\n%s", pattern, buf.String())
		}
	}
	t.Run("enqueued", func(t *testing.T) {
		h, buf, ctrl, snap := replaced(t)
		submit(t, h, ctrl, snap)
		want(t, buf, `promotion gate volume=vol-rf3 decision=replace\(fenced_at=2\) controller: enqueued Reassign r[23] \(failover\)`)
	})
	t.Run("the same decision again: already desired", func(t *testing.T) {
		h, buf, ctrl, snap := replaced(t)
		submit(t, h, ctrl, snap)
		h.noteGateReplace("vol-rf3", "replace(fenced_at=2)") // the next tick decides the same
		submit(t, h, ctrl, snap)
		want(t, buf, `decision=replace\(fenced_at=2\) controller: already desired since \S+: Reassign r[23] \(failover\)`)
	})
	t.Run("not acted on: says why", func(t *testing.T) {
		h, buf, ctrl, snap := replaced(t)
		for i := range snap.Volumes[0].Slots {
			snap.Volumes[0].Slots[i].PromotionEvidence = adapter.PrimaryEvidence{}
		}
		submit(t, h, ctrl, snap)
		want(t, buf, `decision=replace\(fenced_at=2\) controller: no ask: failover target r[23] has no promotion evidence`)
	})
	t.Run("not submitted", func(t *testing.T) {
		h, buf, _, _ := replaced(t)
		h.reportReplaces("not submitted: the placements changed during the probe", nil, nil)
		want(t, buf, `decision=replace\(fenced_at=2\) not submitted: the placements changed during the probe`)
	})
	t.Run("an intake after the submission does not change its report", func(t *testing.T) {
		// The background observation host shares the controller: its intake
		// may land between the tick's submit and the report.
		h, buf, ctrl, snap := replaced(t)
		outcomes, err := ctrl.SubmitObservedStateOutcomes(snap, authority.SupportabilityReport{})
		if err != nil {
			t.Fatal(err)
		}
		stale := snap
		stale.Volumes = append([]authority.VolumeTopologySnapshot(nil), snap.Volumes...)
		stale.Volumes[0].Authority.Epoch++ // a basis the publisher does not hold
		if err := ctrl.SubmitClusterSnapshot(stale); err != nil {
			t.Fatal(err)
		}
		if o := ctrl.LastOutcome("vol-rf3"); !strings.HasPrefix(o, "no ask: stale snapshot basis") {
			t.Fatalf("fixture: the intervening intake did not record its own outcome: %q", o)
		}
		h.reportReplaces("", nil, outcomes)
		want(t, buf, `decision=replace\(fenced_at=2\) controller: enqueued Reassign r[23] \(failover\)`)
		if strings.Contains(buf.String(), "decision=replace(fenced_at=2) controller: no ask: stale") {
			t.Fatalf("the report took the later intake's outcome:\n%s", buf.String())
		}
	})
	t.Run("a submission that did not carry the volume", func(t *testing.T) {
		h, buf, _, _ := replaced(t)
		h.reportReplaces("", nil, map[string]string{})
		want(t, buf, `decision=replace\(fenced_at=2\) controller: no outcome \(the submission did not carry the volume\)`)
	})
	t.Run("one report per decision", func(t *testing.T) {
		h, buf, ctrl, snap := replaced(t)
		submit(t, h, ctrl, snap)
		h.reportReplaces("", nil, nil) // nothing decided since: nothing to report
		if n := strings.Count(buf.String(), "decision=replace(fenced_at=2) controller:"); n != 1 {
			t.Fatalf("%d reports of one decision:\n%s", n, buf.String())
		}
	})
}

// The same through the production tick on the supported gate: an
// established volume whose primary turns ineligible is replaced by a fencing
// round; the gate's replace is reported with the controller's enqueued
// failover, and the publication is logged. The publication line comes from
// the publisher's observer after the line is visible, so it is waited for
// (bounded); the two lines are not ordered against each other.
func TestAProductTickReplaceLogsTheControllerOutcomeAndThePublication(t *testing.T) {
	buf := &lockedBuffer{}
	h := newBootGraceMaster(t, Config{Logger: log.New(buf, "", 0)})
	defer closeTestMaster(t, h)
	ineligible := restarting
	ineligible.eligible = false
	supportedCreatingTick(t, h, ineligible)
	expectFailoverToR2(t, h, "fenced survivors")
	for _, pattern := range []string{
		`promotion gate volume=vol-rf3 decision=replace\(fenced_at=2\) controller: enqueued Reassign r2 \(failover\)`,
		`blockmaster: volume=vol-rf3 authority reassigned to replica r2 epoch=2 endpoint_version=1 \(Reassign\)`,
	} {
		waitLogLine(t, buf, pattern, 5*time.Second)
	}
}

// waitLogLine waits up to limit for a line of buf matching pattern.
func waitLogLine(t *testing.T, buf *lockedBuffer, pattern string, limit time.Duration) {
	t.Helper()
	re := regexp.MustCompile(pattern)
	for end := time.Now().Add(limit); !re.MatchString(buf.String()); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("no log line matching %q within %v:\n%s", pattern, limit, buf.String())
		}
	}
}

// Every publication is on the master's log, with or without an event log.
func TestAPublicationIsLogged(t *testing.T) {
	h, buf := lossMaster(t, &fenceProbe{})
	h.recordAuthorityPublishedEvent(authority.PublishEvent{
		Info: adapter.AssignmentInfo{VolumeID: "vol-rf3", ReplicaID: "r2", Epoch: 2, EndpointVersion: 1},
		Ask:  authority.AssignmentAsk{VolumeID: "vol-rf3", ReplicaID: "r2", Intent: authority.IntentReassign},
	})
	if !strings.Contains(buf.String(), "blockmaster: volume=vol-rf3 authority reassigned to replica r2 epoch=2 endpoint_version=1 (Reassign)") {
		t.Fatalf("publication not logged:\n%s", buf.String())
	}
}
