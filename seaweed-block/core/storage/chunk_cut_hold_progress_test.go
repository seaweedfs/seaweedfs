package storage

import (
	"testing"
)

// A cut reports its progress to its budget at least once per chunk it
// uploads, so a hold renewed by progress is never revoked while it works.
func TestCutReportsProgressToItsBudget(t *testing.T) {
	_, l, f, gate := cowFixture(t)
	gate.unblock()
	b := &testCutBudget{}
	l.cfg.Budget = b
	before := f.stats().puts
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	uploaded := f.stats().puts - before
	b.mu.Lock()
	progressed := b.progressed
	b.mu.Unlock()
	if uploaded < 1 || progressed < uploaded {
		t.Fatalf("the cut uploaded %d chunks and reported progress %d times, want at least once per chunk", uploaded, progressed)
	}
}
