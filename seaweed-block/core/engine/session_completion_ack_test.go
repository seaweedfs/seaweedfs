package engine

import "testing"

// A completed session's barrier answer is a durable acknowledgement at the
// achieved LSN: the highest durable ack the engine holds becomes at least
// that LSN, so an ack from before the session cannot ask for recovery from
// below it.
func TestSessionCompletionRaisesTheDurableAck(t *testing.T) {
	st := &ReplicaState{}
	assignAndProbe(st)
	Apply(st, RecoveryFactsObserved{ReplicaID: "r1", R: 0, S: 1, H: 100})
	Apply(st, SessionPrepared{ReplicaID: "r1", SessionID: 1, Kind: SessionRebuild, FrontierHint: 100, TargetLSN: 100})
	Apply(st, SessionStarted{ReplicaID: "r1", SessionID: 1})
	Apply(st, SessionClosedCompleted{ReplicaID: "r1", SessionID: 1, AchievedLSN: 100})
	if !st.Recovery.DurableAckKnown || st.Recovery.DurableAckR != 100 {
		t.Fatalf("after completion at 100: DurableAckR=%d known=%t, want 100", st.Recovery.DurableAckR, st.Recovery.DurableAckKnown)
	}
	// Stale acks (from before the session) while the head moves, the
	// primary retaining from 50: neither a rebuild nor a catch-up from
	// below 100.
	for i := uint64(0); i < 3; i++ {
		r := Apply(st, DurableAckObserved{ReplicaID: "r1", EndpointVersion: 1, TransportEpoch: 1,
			DurableLSN: 0, PrimaryTailLSN: 50, PrimaryHeadLSN: 101 + i})
		assertNoCommand(t, r, "StartRebuild")
		for _, c := range r.Commands {
			if cu, ok := c.(StartCatchUp); ok && cu.FromLSN <= 100 {
				t.Fatalf("stale ack %d started a catch-up from %d, at or below the completed 100", i, cu.FromLSN)
			}
		}
	}
	if st.Recovery.DurableAckR != 100 {
		t.Fatalf("stale acks moved DurableAckR to %d, want 100", st.Recovery.DurableAckR)
	}
}

// A failed session answered nothing: it leaves the durable ack where it was.
func TestSessionFailureLeavesTheDurableAck(t *testing.T) {
	st := &ReplicaState{}
	assignAndProbe(st)
	Apply(st, RecoveryFactsObserved{ReplicaID: "r1", R: 0, S: 1, H: 100})
	Apply(st, DurableAckObserved{ReplicaID: "r1", EndpointVersion: 1, TransportEpoch: 1,
		DurableLSN: 5, PrimaryTailLSN: 1, PrimaryHeadLSN: 100})
	before := st.Recovery.DurableAckR
	Apply(st, SessionPrepared{ReplicaID: "r1", SessionID: 1, Kind: SessionRebuild, FrontierHint: 100, TargetLSN: 100})
	Apply(st, SessionStarted{ReplicaID: "r1", SessionID: 1})
	Apply(st, SessionProgressObserved{ReplicaID: "r1", SessionID: 1, AchievedLSN: 90})
	Apply(st, SessionClosedFailed{ReplicaID: "r1", SessionID: 1, Reason: "test"})
	if st.Recovery.DurableAckR != before {
		t.Fatalf("a failed session moved DurableAckR %d -> %d", before, st.Recovery.DurableAckR)
	}
}

// The completion is a durable ack for recovery decisions only: it is not
// the post-close acknowledgement. A replica completed by a rebuild stays
// unpublished until an ack it sends after the close arrives.
func TestSessionCompletionIsNotThePostCloseAck(t *testing.T) {
	st := &ReplicaState{}
	assignAndProbe(st)
	Apply(st, RecoveryFactsObserved{ReplicaID: "r1", R: 0, S: 1, H: 100})
	Apply(st, SessionPrepared{ReplicaID: "r1", SessionID: 1, Kind: SessionRebuild, FrontierHint: 100, TargetLSN: 100})
	Apply(st, SessionStarted{ReplicaID: "r1", SessionID: 1})
	r := Apply(st, SessionClosedCompleted{ReplicaID: "r1", SessionID: 1, AchievedLSN: 100})
	assertNoCommand(t, r, "PublishHealthy")
	assertTraceContains(t, r, "publish_healthy_held")
	if r.Projection.Mode == ModeHealthy {
		t.Fatal("published healthy on the completion alone")
	}
	if st.Recovery.PostCloseDurableAckKnown {
		t.Fatal("the completion was taken as the post-close ack")
	}

	r = Apply(st, DurableAckObserved{ReplicaID: "r1", EndpointVersion: 1, TransportEpoch: 1,
		DurableLSN: 100, PrimaryTailLSN: 50, PrimaryHeadLSN: 100})
	assertHasCommand(t, r, "PublishHealthy")
}
