package authority

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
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

// A Reassign lost again and again keeps its first DesiredAt across every
// re-enqueue, so it still becomes Stuck once the retry window passes from
// that first desire: a retry that re-anchored DesiredAt would never report
// the volume stuck however long its asks keep failing.
func TestARepeatedlyLostReassignKeepsItsDesiredAtAndBecomesStuck(t *testing.T) {
	const window = 10 * time.Second
	reader := newFakeBasisReader()
	line := AuthorityBasis{Assigned: true, ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, DataAddr: "d1", CtrlAddr: "c1"}
	reader.Set("v1", "r1", line)
	ctrl := NewTopologyController(TopologyControllerConfig{RetryWindow: window}, reader)
	clk := newFakeClock(time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC))
	ctrl.SetNowForTest(clk.Now)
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
	first := clk.Now()
	ended, cancel := context.WithCancel(context.Background())
	cancel() // the publisher's next call after an apply that published nothing
	for cycle := 0; cycle < 4; cycle++ {
		if err := ctrl.SubmitClusterSnapshot(snap); err != nil {
			t.Fatal(err)
		}
		if cycle > 0 && !strings.HasPrefix(ctrl.LastOutcome("v1"), "enqueued again Reassign r2") {
			t.Fatalf("cycle %d: outcome %q, want the lost ask enqueued again", cycle, ctrl.LastOutcome("v1"))
		}
		if d, ok := ctrl.DesiredFor("v1"); !ok || !d.DesiredAt.Equal(first) {
			t.Fatalf("cycle %d at +%v: desired %+v (ok=%v), want DesiredAt kept at the first desire %v", cycle, clk.Now().Sub(first), d, ok, first)
		}
		if ask := nextAskOrFail(t, ctrl); ask.Intent != IntentReassign || ask.ReplicaID != "r2" {
			t.Fatalf("cycle %d: took %+v, want Reassign r2", cycle, ask)
		}
		_, _ = ctrl.Next(ended) // the apply ended without a publication: the ask is lost
		clk.Advance(4 * time.Second)
	}
	// +16 s since the first desire, past the 10 s window: the latest intake
	// (+12 s) found the desire unconfirmed past the window.
	ev, stuck := ctrl.LastConvergenceStuck("v1")
	if !stuck {
		t.Fatalf("a Reassign lost on every apply for %v is not reported stuck (window %v)", clk.Now().Sub(first), window)
	}
	if !ev.DesiredAt.Equal(first) || ev.Ask.ReplicaID != "r2" {
		t.Fatalf("stuck evidence %+v, want the first desire (%v) of Reassign r2", ev, first)
	}
}

// publishOnRead runs publish once, right after the controller's skip+1-th
// line read: the publisher applies its ask between the read an intake decides
// against and that intake's dedupe.
type publishOnRead struct {
	*fakeBasisReader
	skip    int
	publish func()
}

func (r *publishOnRead) VolumeAuthorityLine(volumeID string) (AuthorityBasis, bool) {
	line, ok := r.fakeBasisReader.VolumeAuthorityLine(volumeID)
	if r.publish != nil {
		if r.skip > 0 {
			r.skip--
		} else {
			p := r.publish
			r.publish = nil
			p()
		}
	}
	return line, ok
}

// An ask the publisher publishes, and then asks past, while an intake is
// deciding against the line read before that publication is not lost: the
// intake must not enqueue it again, or a planned move would be minted twice.
func TestAnAskPublishedDuringTheIntakeIsNotEnqueuedAgain(t *testing.T) {
	reader := newFakeBasisReader()
	line := AuthorityBasis{Assigned: true, ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, DataAddr: "d1", CtrlAddr: "c1"}
	reader.Set("v1", "r1", line)
	publishing := &publishOnRead{fakeBasisReader: reader}
	ctrl := NewTopologyController(TopologyControllerConfig{}, publishing)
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
	if err := ctrl.SubmitClusterSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	if ask := nextAskOrFail(t, ctrl); ask.Intent != IntentReassign || ask.ReplicaID != "r2" {
		t.Fatalf("first intake: %+v, want Reassign r2", ask)
	}
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	publishing.skip = 1 // the intake's load count reads the line first
	publishing.publish = func() {
		reader.Set("v1", "r2", AuthorityBasis{Assigned: true, ReplicaID: "r2", Epoch: 2, EndpointVersion: 1, DataAddr: "d2", CtrlAddr: "c2"})
		_, _ = ctrl.Next(ended) // published: the publisher is back for its next ask
	}
	if err := ctrl.SubmitClusterSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	if out := ctrl.LastOutcome("v1"); strings.HasPrefix(out, "enqueued again") {
		t.Fatalf("an ask published during the intake was enqueued again: %q", out)
	}
	expectNoNext(t, ctrl)
}

// A controller Reassign waits in the queue until the publisher takes it. A
// publication that lands meanwhile outside the queue (an operator's failback)
// is not overwritten by the ask decided against the older line, whether the
// ask is a first one or a lost one enqueued again.
func TestAQueuedReassignDoesNotOverwriteALaterPublication(t *testing.T) {
	for _, lost := range []bool{false, true} {
		holder := &basisReaderHolder{}
		ctrl := NewTopologyController(TopologyControllerConfig{}, holder)
		pub := NewPublisher(ctrl)
		holder.set(pub)
		if err := pub.apply(AssignmentAsk{VolumeID: "v1", ReplicaID: "r1", DataAddr: "d1", CtrlAddr: "c1", Intent: IntentBind}); err != nil {
			t.Fatal(err)
		}
		line, _ := pub.VolumeAuthorityLine("v1")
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
		if err := ctrl.SubmitClusterSnapshot(snap); err != nil {
			t.Fatal(err)
		}
		if lost {
			nextAskOrFail(t, ctrl)
			ended, cancel := context.WithCancel(context.Background())
			cancel()
			_, _ = ctrl.Next(ended) // the apply ended without a publication
			if err := ctrl.SubmitClusterSnapshot(snap); err != nil {
				t.Fatal(err)
			}
			if out := ctrl.LastOutcome("v1"); !strings.HasPrefix(out, "enqueued again Reassign r2") {
				t.Fatalf("outcome %q, want the lost ask enqueued again", out)
			}
		}
		if err := pub.apply(AssignmentAsk{VolumeID: "v1", ReplicaID: "r3", DataAddr: "d3", CtrlAddr: "c3", Intent: IntentReassign,
			Evidence:      adapter.PrimaryEvidence{Kind: adapter.PrimaryKindPromotion, DurableLSN: 10, Basis: adapter.BasisPlanned},
			ExpectCurrent: &ExpectedLine{ReplicaID: line.ReplicaID, Epoch: line.Epoch}}); err != nil {
			t.Fatalf("failback: %v", err)
		}
		ask := nextAskOrFail(t, ctrl)
		if ask.Intent != IntentReassign || ask.ReplicaID != "r2" {
			t.Fatalf("lost=%v: took %+v, want Reassign r2", lost, ask)
		}
		if err := pub.apply(ask); !errors.Is(err, ErrExpectedLineMoved) {
			t.Fatalf("lost=%v: the queued Reassign decided against %s@%d: err=%v, want ErrExpectedLineMoved", lost, line.ReplicaID, line.Epoch, err)
		}
		if after, _ := pub.VolumeAuthorityLine("v1"); after.ReplicaID != "r3" || after.Epoch != line.Epoch+1 {
			t.Fatalf("lost=%v: line %+v, want the failback's r3@%d", lost, after, line.Epoch+1)
		}
	}
}
