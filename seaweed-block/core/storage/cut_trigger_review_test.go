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

// A commit whose answer is lost is settled later, a detach by its own
// settlement and any other by the next cut (resolvePending). If the
// record shows it, or it is sent again as it was, the moment at which its
// content was fixed counts, also with a later write. If it can never land, the
// moment goes with it.
func TestCutTrigger_ALateSettlementHasTheMomentOfItsContent(t *testing.T) {
	for _, c := range []struct {
		name   string
		mode   fakeCASMode
		before func(t *testing.T, f *fakeChunkRemote)
		landed bool
		detach bool
	}{
		{"it had landed", casAppliedLost, func(*testing.T, *fakeChunkRemote) {}, true, false},
		{"it lands before the settlement", casDeferred, func(t *testing.T, f *fakeChunkRemote) {
			if f.releaseDeferredCAS() != 1 {
				t.Fatal("setup: the retained commit did not apply")
			}
		}, true, false},
		{"it is sent again", casUnknownNotApplied, func(*testing.T, *fakeChunkRemote) {}, true, false},
		{"it can never land", casUnknownNotApplied, func(_ *testing.T, f *fakeChunkRemote) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.installLocked(copyHead(f.head)) // the same content at the next generation
		}, false, false},
		{"a detach had landed", casAppliedLost, func(*testing.T, *fakeChunkRemote) {}, true, true},
		{"a detach is cancelled", casUnknownNotApplied, func(*testing.T, *fakeChunkRemote) {}, false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, l, f := filledFreshVolume(t)
			write := func(lba uint32, b byte) {
				t.Helper()
				if _, err := s.Write(lba, makeBlock(ctBlockSize, b)); err != nil {
					t.Fatal(err)
				}
			}
			write(ctChunkBlocks, 0x92)
			if _, err := l.Cut(ctTimeout(t)); err != nil {
				t.Fatal(err)
			}
			first := l.Stats().UnprotectedSinceNs
			write(ctChunkBlocks+1, 0x93)
			h := l.HeadLSN()
			f.mu.Lock()
			f.casModes = []fakeCASMode{c.mode}
			// The cut's own reading of the record fails too, so it stays open.
			f.afterCAS = func(f *fakeChunkRemote) { f.failGet = errors.New("test: the record cannot be read") }
			f.mu.Unlock()
			from := time.Now()
			cut, settle := l.Cut, l.resolvePending
			if c.detach {
				cut = l.Detach
				settle = func(ctx context.Context) error { _, _, err := l.SettleDetach(ctx); return err }
			}
			if _, err := cut(ctTimeout(t)); !errors.Is(err, errChunkCASOutcomeUnknown) {
				t.Fatalf("setup: a cut whose answer is lost: %v", err)
			}
			to := time.Now()
			f.mu.Lock()
			f.failGet = nil
			f.mu.Unlock()
			if since := l.Stats().UnprotectedSinceNs; since != first || !l.Stats().PendingUnresolved {
				t.Fatalf("while it is open: since %d; want %d, unchanged", since, first)
			}
			write(ctChunkBlocks+2, 0x94)
			c.before(t, f)
			if err := settle(ctTimeout(t)); err != nil {
				t.Fatal(err)
			}
			since := l.Stats().UnprotectedSinceNs
			if !c.landed {
				if since != first || l.RemoteLSN() == h {
					t.Errorf("a commit that never lands: since %d, P %d; want %d and not %d", since, l.RemoteLSN(), first, h)
				}
				return
			}
			if l.RemoteLSN() != h {
				t.Fatalf("P %d; want %d", l.RemoteLSN(), h)
			}
			if since < from.UnixNano() || since > to.UnixNano() {
				t.Errorf("since %d; want the moment of its content, between %d and %d", since, from.UnixNano(), to.UnixNano())
			}
		})
	}
}

// A layer that lost its claim knows nothing of the volume: an idle one does not
// say that all is saved.
func TestCutTrigger_AFencedLayerIsNotSaved(t *testing.T) {
	_, l, _ := filledFreshVolume(t)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	was, _, saved := l.Unsaved()
	if !saved || was.IsZero() {
		t.Fatalf("setup: idle after a cut: saved %t, since %v", saved, was)
	}
	l.fencePublication(chunkHead{})
	if since, _, saved := l.Unsaved(); saved || !since.Equal(was) {
		t.Errorf("fenced: saved %t, since %v; want false, and %v unmoved", saved, since, was)
	}
}
