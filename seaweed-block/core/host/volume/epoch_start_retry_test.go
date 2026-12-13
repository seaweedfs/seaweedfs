package volume

import (
	"testing"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// The interleaving of a refused epoch start that finishes late: an older
// attempt reaches the replica-set install, a newer fact (a replacement peer
// store at the same epoch and endpoint version) is applied, then the older
// attempt's epoch start fails and it would keep its fact. It must not be
// kept, and a kept fact must not be replayed once a newer one was applied:
// the replay would restore the replaced store as the expected one.
func TestAnEpochStartRetryNeverReplaysOverANewerApply(t *testing.T) {
	h := &Host{}
	old := &control.AssignmentFact{Epoch: 3, EndpointVersion: 1}
	oldSeq, _ := h.noteApplyLineage(3, 1)
	h.noteApplyLineage(3, 2) // the newer fact, applied
	h.retainEpochStartRetry(old, oldSeq)
	if h.epochStartRetryFact != nil {
		t.Fatalf("kept %+v taken before a newer apply", h.epochStartRetryFact)
	}

	// A fact refused at the current sequence is kept; once another fact is
	// applied, its replay is stale.
	cur := &control.AssignmentFact{Epoch: 3, EndpointVersion: 3}
	curSeq, _ := h.noteApplyLineage(3, 3)
	h.retainEpochStartRetry(cur, curSeq)
	if h.epochStartRetryFact == nil || h.epochStartRetrySeq != curSeq {
		t.Fatalf("the current refused fact was not kept (%+v at %d)", h.epochStartRetryFact, h.epochStartRetrySeq)
	}
	h.noteApplyLineage(4, 1) // another fact applied before the retry
	if !h.staleApply(curSeq) {
		t.Fatal("the kept fact's replay was not stale after a newer apply")
	}

	// A late older fact does not bump: the kept newer fact stays replayable.
	last, _ := h.noteApplyLineage(4, 1)
	if got, ok := h.noteApplyLineage(2, 9); ok || got != last || h.staleApply(last) {
		t.Fatalf("a late older fact was accepted (%v) or moved the sequence (%d -> %d)", ok, last, got)
	}
}
