package authority

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// The same-ask dedupe holds a desired Reassign only while that ask is
// pending: queued, or taken by the publisher and still being applied. An
// ask the publisher took and ended without publishing (its apply refused
// it) is lost, and the next intake of the same state enqueues it again.
// Holding the lost ask as "already desired" would keep the volume on its
// old primary for good.
func TestALostReassignIsEnqueuedAgainOnTheNextIntake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := newFakeBasisReader()
		line := AuthorityBasis{Assigned: true, ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, DataAddr: "d1", CtrlAddr: "c1"}
		reader.Set("v1", "r1", line)
		ctrl := NewTopologyController(TopologyControllerConfig{}, reader)
		r1 := candidate("r1", "s1", "d1", "c1", 10)
		r1.Reachable = false
		snap := ClusterSnapshot{
			CollectedRevision: 2,
			Servers: []ServerObservation{
				{ServerID: "s1", Reachable: true, Eligible: true},
				{ServerID: "s2", Reachable: true, Eligible: true},
				{ServerID: "s3", Reachable: true, Eligible: true},
			},
			Volumes: []VolumeTopologySnapshot{clusterVolume("v1", line, r1, candidate("r2", "s2", "d2", "c2", 20), candidate("r3", "s3", "d3", "c3", 10))},
		}
		submit := func() {
			t.Helper()
			if err := ctrl.SubmitClusterSnapshot(snap); err != nil {
				t.Fatal(err)
			}
		}
		submit()
		if ask := nextAskOrFail(t, ctrl); ask.Intent != IntentReassign || ask.ReplicaID != "r2" {
			t.Fatalf("first intake: %+v, want Reassign r2", ask)
		}

		// The publisher holds the ask (applying it): the same state again is
		// deduplicated, nothing is queued twice.
		submit()
		if out := ctrl.LastOutcome("v1"); !strings.HasPrefix(out, "already desired since ") {
			t.Fatalf("while the ask is being applied: outcome %q, want already desired", out)
		}

		// The apply ended without a publication (the line is still r1@1) and
		// the publisher waits for its next ask: the ask is lost.
		next := make(chan AssignmentAsk, 1)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		go func() {
			if ask, err := ctrl.Next(ctx); err == nil {
				next <- ask
			}
		}()
		synctest.Wait() // the publisher is back in Next, holding nothing
		submit()
		select {
		case ask := <-next:
			if ask.Intent != IntentReassign || ask.ReplicaID != "r2" {
				t.Fatalf("after the loss: %+v, want Reassign r2 again", ask)
			}
		case <-ctx.Done():
			t.Fatalf("a lost Reassign was never enqueued again; the controller's outcome: %q", ctrl.LastOutcome("v1"))
		}
	})
}
