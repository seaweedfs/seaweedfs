package storage

import (
	"errors"
	"testing"
)

// A cut whose budget asks it to yield ends its attempt at the next staging
// batch boundary with ErrCutYielded: an outcome of its own (never a failed
// cut in status), it publishes nothing, and the chunks it staged are kept,
// so the next attempt stages only the rest.
func TestCutYieldsAtABatchBoundaryAndKeepsItsStaging(t *testing.T) {
	_, l := zeroStagedLayer(t, 6)
	b := &testCutBudget{yield: true}
	l.cfg.Budget = b
	before := l.Stats()
	if _, err := l.Cut(ctTimeout(t)); !errors.Is(err, ErrCutYielded) {
		t.Fatalf("cut: %v; want it to yield at a staging batch boundary", err)
	}
	after := l.Stats()
	if after.CutsYielded != before.CutsYielded+1 || after.CutsFailed != before.CutsFailed || after.LastCutFailure != nil {
		t.Fatalf("a yield counted yielded %d->%d, failed %d->%d, failure %+v; want one yield and no failure",
			before.CutsYielded, after.CutsYielded, before.CutsFailed, after.CutsFailed, after.LastCutFailure)
	}
	staged := after.StagedChunks - before.StagedChunks
	if staged == 0 || after.CutSeq != before.CutSeq {
		t.Fatalf("the yielding attempt staged %d chunks and moved the cut sequence %d->%d; want a staged batch and no publication",
			staged, before.CutSeq, after.CutSeq)
	}
	b.mu.Lock()
	b.yield = false
	b.mu.Unlock()
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if again := l.Stats().StagedChunks - after.StagedChunks; again >= staged {
		t.Fatalf("the retry staged %d chunks again after the yield staged %d; want the yielded attempt's chunks kept", again, staged)
	}
}
