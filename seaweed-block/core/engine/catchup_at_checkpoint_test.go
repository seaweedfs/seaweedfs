package engine

import "testing"

// R is the replica's last durable LSN, S the first LSN the primary's WAL
// holds and H the primary's last LSN. A replica can be caught up when its
// next LSN, R + 1, is still in the WAL (R + 1 >= S). A replica at exactly
// the primary's checkpoint has R = S - 1: its next LSN is the WAL's first,
// so it needs a catch-up from S, not a rebuild.

func TestClassifyProgressReplicaAtTheCheckpointCatchesUp(t *testing.T) {
	for _, c := range []struct {
		name    string
		r, s, h uint64
		want    RecoveryDecision
	}{
		{"next_lsn_is_the_wal_first", 9, 10, 20, DecisionCatchUp},
		{"next_lsn_was_recycled", 8, 10, 20, DecisionRebuild},
		{"next_lsn_inside_the_wal", 10, 10, 20, DecisionCatchUp},
		{"caught_up", 20, 10, 20, DecisionNone},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := ReplicaProgressFact{
				ReplicaR: c.r, ReplicaRKnown: true,
				PrimaryS: c.s, PrimaryH: c.h, PrimaryBoundsKnown: true,
			}
			if got := ClassifyProgress(f); got != c.want {
				t.Fatalf("R=%d S=%d H=%d: ClassifyProgress()=%s want %s", c.r, c.s, c.h, got, c.want)
			}
		})
	}
}

func TestReplicaAtTheCheckpointDispatchesCatchUpFromS(t *testing.T) {
	st := &ReplicaState{}
	assignAndProbe(st)
	r := Apply(st, RecoveryFactsObserved{ReplicaID: "r1", R: 9, S: 10, H: 20})
	if r.Projection.RecoveryDecision != DecisionCatchUp {
		t.Fatalf("R=9 S=10 H=20: Decision = %s, want %s", r.Projection.RecoveryDecision, DecisionCatchUp)
	}
	assertNoCommand(t, r, "StartRebuild")
	if got := findStartCatchUp(t, r.Commands); got.FromLSN != 10 {
		t.Fatalf("StartCatchUp.FromLSN = %d, want 10 (R + 1 = S)", got.FromLSN)
	}
}
