package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// A status read and an attached recovery run with a forced overlap and
// both finish. Recover holds WALStore.mu while its deferred
// noteChunkRecovery takes stMu (recoveredLocked); the test holds s.mu the
// same way and makes that call itself, with Stats running meanwhile. Stats
// must not hold stMu while it waits for WALStore.mu (the order is
// WALStore.mu -> stMu, never reversed). Today's red is a failure after a
// bound, not a hung run: releasing s.mu breaks the cycle.
func TestCutTrigger_StatusAndAttachedRecoveryBothFinish(t *testing.T) {
	s, l, _ := filledFreshVolume(t)
	if _, err := s.Write(ctChunkBlocks, makeBlock(ctBlockSize, 0x91)); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock() // as Recover holds it
	locked := true
	defer func() {
		if locked {
			s.mu.Unlock()
		}
	}()
	statsDone := make(chan struct{})
	go func() { defer close(statsDone); _ = l.Stats() }()
	// Let Stats reach its wait: it either holds stMu (the reversed order)
	// or waits for WALStore.mu without it. Bounded either way.
	held, cancelHeld := context.WithTimeout(context.Background(), 300*time.Millisecond)
	_ = waits.Poll(held, "Stats holding stMu", time.Millisecond, func(context.Context) (bool, error) {
		if l.stMu.TryLock() {
			l.stMu.Unlock()
			return false, nil
		}
		return true, nil
	})
	cancelHeld()
	recDone := make(chan struct{})
	go func() { defer close(recDone); s.noteChunkRecovery() }() // Recover's deferred call, under s.mu
	bound, cancel := waits.Deadline(t, context.Background(), 3*time.Second)
	recErr := waits.Closed(bound, "the recovery's stMu while Stats runs", recDone)
	cancel()
	s.mu.Unlock()
	locked = false
	end, cancelEnd := waits.Deadline(t, context.Background(), 10*time.Second)
	defer cancelEnd()
	if err := waits.Closed(end, "Stats after the recovery", statsDone); err != nil {
		t.Fatal(err)
	}
	if err := waits.Closed(end, "the recovery", recDone); err != nil {
		t.Fatal(err)
	}
	if recErr != nil {
		t.Fatalf("deadlock under the forced overlap (broken only by releasing WALStore.mu): %v", recErr)
	}
}

// A commit whose reply is lost and that is installed later (resolvePending)
// advances P without a barrier time this layer saw: UnprotectedSince is
// then unknown (0), not the older committed cut's barrier, until the next
// committed cut sets it again.
func TestCutTrigger_ADelayedInstallLeavesUnprotectedSinceUnknown(t *testing.T) {
	s, l, f := filledFreshVolume(t)
	if _, err := s.Write(ctChunkBlocks, makeBlock(ctBlockSize, 0x92)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	first := l.Stats().UnprotectedSinceNs
	if first == 0 {
		t.Fatal("setup: a committed cut left UnprotectedSince unknown")
	}
	if _, err := s.Write(ctChunkBlocks+1, makeBlock(ctBlockSize, 0x93)); err != nil {
		t.Fatal(err)
	}
	h := l.HeadLSN()
	f.mu.Lock()
	f.casModes = []fakeCASMode{casDeferred} // retained: the reply says unknown
	f.mu.Unlock()
	if _, err := l.Cut(ctTimeout(t)); !errors.Is(err, errChunkCASOutcomeUnknown) {
		t.Fatalf("setup: a cut whose reply is lost: %v", err)
	}
	if st := l.Stats(); st.UnprotectedSinceNs != first || l.RemoteLSN() == h {
		t.Fatalf("an unresolved commit: since %d (want %d unchanged), P %d", st.UnprotectedSinceNs, first, l.RemoteLSN())
	}
	if f.releaseDeferredCAS() != 1 { // the commit lands later
		t.Fatal("setup: the retained commit did not apply")
	}
	r, err := l.Cut(ctTimeout(t)) // settles it: resolvePending installs the landed commit
	if err != nil {
		t.Fatal(err)
	}
	st := l.Stats()
	if l.RemoteLSN() != h || st.UnprotectedSinceNs != 0 {
		t.Fatalf("after the delayed install (noop=%t): P %d (want %d), since %d; want 0 (unknown), not the older barrier %d", r.Noop, l.RemoteLSN(), h, st.UnprotectedSinceNs, first)
	}
	if _, err := s.Write(ctChunkBlocks+2, makeBlock(ctBlockSize, 0x94)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if again := l.Stats().UnprotectedSinceNs; again <= first {
		t.Fatalf("the next committed cut: since %d; want its barrier, after %d", again, first)
	}
}
