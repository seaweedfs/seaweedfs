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
	oldSeq, ok := h.noteApply(0)
	if !ok {
		t.Fatal("the first apply was refused")
	}
	if _, ok := h.noteApply(0); !ok { // the newer fact, applied
		t.Fatal("the newer apply was refused")
	}
	h.retainEpochStartRetry(old, oldSeq)
	if h.epochStartRetryFact != nil {
		t.Fatalf("kept %+v taken before a newer apply", h.epochStartRetryFact)
	}

	// A fact refused at the current sequence is kept; once another fact is
	// applied, its replay is refused at the install point.
	cur := &control.AssignmentFact{Epoch: 3, EndpointVersion: 2}
	curSeq, _ := h.noteApply(0)
	h.retainEpochStartRetry(cur, curSeq)
	if h.epochStartRetryFact == nil || h.epochStartRetrySeq != curSeq {
		t.Fatalf("the current refused fact was not kept (%+v at %d)", h.epochStartRetryFact, h.epochStartRetrySeq)
	}
	if _, ok := h.noteApply(0); !ok { // another fact applied before the retry
		t.Fatal("the apply was refused")
	}
	if _, ok := h.noteApply(curSeq); ok {
		t.Fatal("the kept fact's replay was allowed after a newer apply")
	}

	// With nothing applied since, the replay goes through.
	last, _ := h.noteApply(0)
	if _, ok := h.noteApply(last); !ok {
		t.Fatal("the replay of the latest kept fact was refused with nothing applied since")
	}
}
