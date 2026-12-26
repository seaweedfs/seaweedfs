package storage

import (
	"errors"
	"testing"
)

// The staging yield gives the slot only at a batch boundary where another
// staging round is needed. One round that stages the whole remainder never
// yields, under a budget that always asks to.
func TestCutYieldsOnlyWhenAnotherStagingRoundIsNeeded(t *testing.T) {
	_, l := zeroStagedLayer(t, 6)
	l.cfg.Budget = &testCutBudget{yield: true}
	before := l.Stats()
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatalf("cut: %v; want one staging round and a commit, no yield", err)
	}
	if after := l.Stats(); after.CutsYielded != before.CutsYielded || after.CutSeq != before.CutSeq+1 {
		t.Fatalf("yielded %d->%d, cut seq %d->%d; want no yield and one commit", before.CutsYielded, after.CutsYielded, before.CutSeq, after.CutSeq)
	}
}

// A yield when a second round is needed: an outcome of its own (never a
// failed cut in status), it publishes nothing, and the attempt's session
// ends with what it staged; the next attempt stages again and commits.
func TestCutYieldsBeforeASecondStagingRoundAndEndsItsSession(t *testing.T) {
	s, f, l, w := precopyLayer(t, 2, 4)
	b := &testCutBudget{yield: true}
	l.cfg.Budget = b
	l.testAfterStageHook = func(round int) {
		if round == 0 { // three chunks dirty again: 3 > the bound 2, fewer than 4
			for c := 0; c < 3; c++ {
				w.write(t, s, uint32(c*ctChunkBlocks+2), byte(0x70+c))
			}
		}
	}
	before := l.Stats()
	if _, err := l.Cut(ctTimeout(t)); !errors.Is(err, ErrCutYielded) {
		t.Fatalf("cut: %v; want it to yield before the second staging round", err)
	}
	after := l.Stats()
	if after.CutsYielded != before.CutsYielded+1 || after.CutsFailed != before.CutsFailed || after.LastCutFailure != nil || after.CutSeq != before.CutSeq {
		t.Fatalf("a yield counted yielded %d->%d, failed %d->%d, failure %+v, cut seq %d->%d; want one yield, no failure, no publication",
			before.CutsYielded, after.CutsYielded, before.CutsFailed, after.CutsFailed, after.LastCutFailure, before.CutSeq, after.CutSeq)
	}
	if s := f.openSession(); s != "" {
		t.Fatalf("the yielded attempt left session %q open", s)
	}
	l.testAfterStageHook = nil
	b.mu.Lock()
	b.yield = false
	b.mu.Unlock()
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	assertEveryHeadIsPrefixImage(t, f, w)
}
