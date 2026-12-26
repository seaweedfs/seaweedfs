package storage

import (
	"bytes"
	"context"
	"testing"
)

// ROW 7 of the quiet opening: Quiet reads both equalities, fail-safe. A
// copy seeded at P is quiet (head = remote = the attach position); the first
// write ends it (head above remote); its cut does not bring it back (head =
// remote, above the attach position); a head below the remote is not quiet.
func TestChunkQuietReadsBothEqualities(t *testing.T) {
	s, l := triggerLayer(t)
	var q ChunkQuiet = l
	if !q.Quiet() {
		t.Fatalf("a copy seeded at P (H %d, P %d) is not quiet", l.HeadLSN(), l.RemoteLSN())
	}
	if _, err := s.Write(3, bytes.Repeat([]byte{1}, 4096)); err != nil {
		t.Fatal(err)
	}
	if q.Quiet() {
		t.Fatalf("after a write (H %d, P %d) the layer is still quiet", l.HeadLSN(), l.RemoteLSN())
	}
	if _, err := l.Cut(context.Background()); err != nil {
		t.Fatal(err)
	}
	if h, p := l.HeadLSN(), l.RemoteLSN(); h != p {
		t.Fatalf("after the cut H %d, P %d; want equal", h, p)
	}
	if q.Quiet() {
		t.Fatal("after a write and its cut (H = P, above the attach position) the layer is quiet again")
	}
	l.stMu.Lock()
	l.remoteLSN, l.headAtAttach = l.HeadLSN()+1, l.HeadLSN()
	l.stMu.Unlock()
	if q.Quiet() {
		t.Fatal("a head below the remote position reads quiet")
	}
}

// ROW 14 of the quiet opening: Quiet and the periodic cut's idle test are
// ONE definition. Over the layer's states (seeded, a pending proposal, all
// dirty, a dirty chunk, an unknown head generation, written and cut), Quiet
// is true exactly when idleTimerCut answers its no-op AND the head is at the
// attach position.
func TestChunkQuietIsThePeriodicCutsIdleTest(t *testing.T) {
	periodic := WithCutReason(context.Background(), CutReasonPeriodic)
	agree := func(t *testing.T, l *chunkLayerImpl, what string) {
		t.Helper()
		_, noop := l.idleTimerCut(periodic, false)
		l.stMu.Lock()
		at := l.headAtAttach
		l.stMu.Unlock()
		want := noop && l.HeadLSN() == at
		if got := l.Quiet(); got != want {
			t.Fatalf("%s: Quiet() = %t, but the periodic cut's idle test says no-op %t with H %d at the attach %d: two definitions of idle", what, got, noop, l.HeadLSN(), at)
		}
	}
	for _, c := range []struct {
		what  string
		state func(l *chunkLayerImpl)
	}{
		{"seeded at P", func(*chunkLayerImpl) {}},
		{"a pending proposal", func(l *chunkLayerImpl) { p := copyHead(l.head); l.pending = &p }},
		{"all dirty", func(l *chunkLayerImpl) { l.allDirty = true }},
		{"a dirty chunk", func(l *chunkLayerImpl) { l.dirty[3] = true }},
		{"an unknown head generation", func(l *chunkLayerImpl) { l.head.Gen = 0 }},
	} {
		t.Run(c.what, func(t *testing.T) {
			_, l := triggerLayer(t)
			l.stMu.Lock()
			if l.dirty == nil {
				l.dirty = map[uint64]bool{}
			}
			c.state(l)
			l.stMu.Unlock()
			agree(t, l, c.what)
		})
	}
	t.Run("written and cut", func(t *testing.T) {
		s, l := triggerLayer(t)
		if _, err := s.Write(3, bytes.Repeat([]byte{1}, 4096)); err != nil {
			t.Fatal(err)
		}
		agree(t, l, "written")
		if _, err := l.Cut(context.Background()); err != nil {
			t.Fatal(err)
		}
		agree(t, l, "written and cut")
	})
}

// A NO-OP cut does not clear the store_not_synced refusal (it
// uploaded nothing under the rule); only a cut that commits an upload does.
func TestStoreSyncRefusalIsNotClearedByANoOpCut(t *testing.T) {
	s, l := triggerLayer(t)
	l.stMu.Lock()
	l.noteCutFailureLocked(errChunkStoreNotSynced, "")
	l.stMu.Unlock()
	if !l.Stats().StoreSyncRefused {
		t.Fatal("a store_not_synced failure did not set the refusal")
	}
	if _, err := l.Cut(context.Background()); err != nil { // nothing written: a no-op
		t.Fatal(err)
	}
	if !l.Stats().StoreSyncRefused {
		t.Fatal("a no-op cut cleared the refusal; want it kept until a cut commits an upload")
	}
	if _, err := s.Write(3, bytes.Repeat([]byte{1}, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Cut(context.Background()); err != nil {
		t.Fatal(err)
	}
	if l.Stats().StoreSyncRefused {
		t.Fatal("a cut that committed an upload kept the refusal")
	}
}
