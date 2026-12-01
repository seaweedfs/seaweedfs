package storage

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
)

// v11ReportLayer is a v1.1 layer over a fake remote with chunks 0 and 1
// published, recording every publication report from then on.
func v11ReportLayer(t *testing.T) (*WALStore, *fakeChunkRemote, *chunkLayerImpl, *writeLog, func() [][2]chunkHead) {
	t.Helper()
	withV11Format(t)
	s, _ := v11Store(t)
	f := newFakeChunkRemote()
	l := v11Attach(t, s, f)
	w := newWriteLog()
	w.write(t, s, 0, 0x10)
	w.write(t, s, ctChunkBlocks, 0x11)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var got [][2]chunkHead
	l.cfg.OnPublishSettled = func(_ context.Context, prev, next ChunkHead) {
		mu.Lock()
		got = append(got, [2]chunkHead{prev, next})
		mu.Unlock()
	}
	return s, f, l, w, func() [][2]chunkHead { mu.Lock(); defer mu.Unlock(); return append([][2]chunkHead(nil), got...) }
}

// checkReportedWhole: the first report after the hook went on names the
// remote's HEAD before the settled one as prev, whole, and the settled one
// as next, whole.
func checkReportedWhole(t *testing.T, f *fakeChunkRemote, reports [][2]chunkHead) {
	t.Helper()
	if len(reports) == 0 {
		t.Fatal("the settlement reported no publication")
	}
	prev, next := reports[0][0], reports[0][1]
	heads := f.installedHeads()
	var before, settled chunkHead
	for _, h := range heads {
		if h.Gen == next.Gen {
			settled = h
		}
		if h.Gen == prev.Gen {
			before = h
		}
	}
	if len(before.Chunks) == 0 || !reflect.DeepEqual(prev.Chunks, before.Chunks) {
		t.Fatalf("the report's prev (gen %d) names %d chunks; the remote's HEAD then named %d", prev.Gen, len(prev.Chunks), len(before.Chunks))
	}
	if !reflect.DeepEqual(next.Chunks, settled.Chunks) {
		t.Fatalf("the report's next (gen %d) names %d chunks; the remote's HEAD names %d", next.Gen, len(next.Chunks), len(settled.Chunks))
	}
}

// On the v1.1 format, where the layer's HEAD keeps no chunk map, every
// settlement that installs a HEAD read whole reports the previous image
// whole, from the ref table: a lost reply read back, a re-proposal read
// back, a detach settled.
func TestV11SettlementsReportTheWholePreviousImage(t *testing.T) {
	t.Run("lost reply read back", func(t *testing.T) {
		s, f, l, w, reports := v11ReportLayer(t)
		w.write(t, s, 2*ctChunkBlocks, 0x22)
		f.mu.Lock()
		f.casModes = []fakeCASMode{casAppliedLost}
		f.mu.Unlock()
		if _, err := l.Cut(ctTimeout(t)); err != nil {
			t.Fatal(err)
		}
		checkReportedWhole(t, f, reports())
	})
	t.Run("re-proposal read back", func(t *testing.T) {
		s, f, l, w, reports := v11ReportLayer(t)
		w.write(t, s, 2*ctChunkBlocks, 0x22)
		f.mu.Lock()
		f.casModes = []fakeCASMode{casUnknownNotApplied, casAppliedLost}
		f.mu.Unlock()
		if _, err := l.Cut(ctTimeout(t)); !errors.Is(err, errChunkCASOutcomeUnknown) {
			t.Fatalf("cut with an unknown outcome: %v", err)
		}
		if _, err := l.Cut(ctTimeout(t)); err != nil {
			t.Fatalf("settling cut: %v", err)
		}
		checkReportedWhole(t, f, reports())
	})
	t.Run("detach settled", func(t *testing.T) {
		s, f, l, w, reports := v11ReportLayer(t)
		w.write(t, s, 2*ctChunkBlocks, 0x22)
		f.mu.Lock()
		f.casModes = []fakeCASMode{casAppliedLost}
		f.beforeCAS = func(f *fakeChunkRemote) { f.failGet = errFakeRemoteDown }
		f.mu.Unlock()
		if _, err := l.Detach(ctTimeout(t)); !errors.Is(err, errChunkCASOutcomeUnknown) {
			t.Fatalf("detach with an unresolved CAS: %v", err)
		}
		healRemote(f)
		if settled, _, err := l.SettleDetach(ctTimeout(t)); err != nil || settled != detachApplied {
			t.Fatalf("SettleDetach: %v %v, want applied", settled, err)
		}
		checkReportedWhole(t, f, reports())
	})
}

// On the v1.1 format every outcome reports and keeps HEAD's identity only:
// a no-op cut, a lost reply read back, a detach and its repeat, a settled
// detach; a detached layer holds no chunk map.
func TestV11OutcomesKeepNoChunkMap(t *testing.T) {
	noMap := func(t *testing.T, what string, h chunkHead) {
		t.Helper()
		if h.Gen == 0 || h.Chunks != nil || h.Segments != nil {
			t.Fatalf("%s: gen %d, %d chunks, %d segments; want HEAD's identity only", what, h.Gen, len(h.Chunks), len(h.Segments))
		}
	}
	t.Run("no-op and read back", func(t *testing.T) {
		s, f, l, w, _ := v11ReportLayer(t)
		r, err := l.Cut(ctTimeout(t))
		if err != nil || !r.Noop {
			t.Fatalf("no-op cut: %+v %v", r, err)
		}
		noMap(t, "a no-op cut", r.Head)
		w.write(t, s, 2*ctChunkBlocks, 0x22)
		f.mu.Lock()
		f.casModes = []fakeCASMode{casAppliedLost}
		f.mu.Unlock()
		if r, err = l.Cut(ctTimeout(t)); err != nil {
			t.Fatal(err)
		}
		noMap(t, "a lost reply read back", r.Head)
	})
	t.Run("detach", func(t *testing.T) {
		_, _, l, _, _ := v11ReportLayer(t)
		r, err := l.Detach(ctTimeout(t))
		if err != nil {
			t.Fatal(err)
		}
		noMap(t, "a detach", r.Head)
		again, err := l.Detach(ctTimeout(t))
		if err != nil {
			t.Fatal(err)
		}
		noMap(t, "a repeated detach", again.Head)
		l.stMu.Lock()
		kept := l.detached.Head
		l.stMu.Unlock()
		noMap(t, "the detached layer's kept result", kept)
	})
	t.Run("detach settled", func(t *testing.T) {
		s, f, l, w, _ := v11ReportLayer(t)
		w.write(t, s, 2*ctChunkBlocks, 0x22)
		f.mu.Lock()
		f.casModes = []fakeCASMode{casAppliedLost}
		f.beforeCAS = func(f *fakeChunkRemote) { f.failGet = errFakeRemoteDown }
		f.mu.Unlock()
		if _, err := l.Detach(ctTimeout(t)); !errors.Is(err, errChunkCASOutcomeUnknown) {
			t.Fatalf("detach with an unresolved CAS: %v", err)
		}
		healRemote(f)
		_, r, err := l.SettleDetach(ctTimeout(t))
		if err != nil {
			t.Fatal(err)
		}
		noMap(t, "a settled detach", r.Head)
		l.stMu.Lock()
		kept := l.detached.Head
		l.stMu.Unlock()
		noMap(t, "the settled layer's kept result", kept)
	})
}

// A no-op cut on the v1.1 format that reads HEAD whole and finds it moved,
// at this holder's own identity, to another chunk root is fenced, as on the
// v1.0 format: its captured chunks alone (none here) cannot tell that HEAD
// no longer names what the layer holds. A HEAD moved with the same root
// (only its generation) completes.
func TestV11NoOpCutFencesAForeignRootAtItsOwnIdentity(t *testing.T) {
	t.Run("foreign root", func(t *testing.T) {
		_, f, l, _, _ := v11ReportLayer(t)
		f.mu.Lock()
		f.head = copyChunkHead(f.head)
		f.head.Gen++
		f.head.Chunks[0] = f.head.Chunks[1] // HEAD now names another chunk at 0
		f.mu.Unlock()
		if _, err := l.Cut(ctTimeout(t)); !errors.Is(err, errChunkLayerFenced) {
			t.Fatalf("a no-op cut over a foreign root at its own identity: %v, want fenced", err)
		}
	})
	t.Run("same root", func(t *testing.T) {
		_, f, l, _, _ := v11ReportLayer(t)
		f.mu.Lock()
		f.head = copyChunkHead(f.head)
		f.head.Gen++
		f.mu.Unlock()
		if r, err := l.Cut(ctTimeout(t)); err != nil || !r.Noop {
			t.Fatalf("a no-op cut over the same root at a newer generation: %+v %v, want a no-op", r, err)
		}
	})
}

// unresolvedV11Detach is a v1.1 layer with chunk 0 published and a detach
// (writing chunk 2) whose CAS by change was lost before it applied: HEAD
// is still the detach's base, and the outcome is unresolved.
func unresolvedV11Detach(t *testing.T) (*chunkLayerImpl, *deltaSpyRemote, chunkHead) {
	t.Helper()
	withV11Format(t)
	s, l, spy := deltaSpyLayer(t)
	w := newWriteLog()
	w.write(t, s, 0, 0x10)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	base, err := spy.GetHead(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	w.write(t, s, 2*ctChunkBlocks, 0x22)
	spy.mu.Lock()
	spy.lose = true
	spy.mu.Unlock()
	if _, err := l.Detach(ctTimeout(t)); !errors.Is(err, errChunkCASOutcomeUnknown) {
		t.Fatalf("detach with a lost CAS: %v, want an unresolved outcome", err)
	}
	return l, spy, base
}

// On the v1.1 format a detach settlement whose detach did not land cancels
// it with a commit by change carrying no change, at the detach's base: HEAD
// keeps the base's chunks and returns to this holder's active identity. A
// cancel that lands is installed in place (the layer stays unfenced and its
// table is the remote's HEAD); a cancel whose reply is lost after it applied
// is read back and adopted, as before.
func TestV11DetachCancelGoesByChangeAndInstallsInPlace(t *testing.T) {
	settleAndCheck := func(t *testing.T, l *chunkLayerImpl, spy *deltaSpyRemote, base chunkHead) {
		t.Helper()
		settled, _, err := l.SettleDetach(ctTimeout(t))
		if err != nil || settled != detachNotPublished {
			t.Fatalf("SettleDetach: %v %v, want the detach cancelled (not published)", settled, err)
		}
		spy.mu.Lock()
		last, full := spy.deltas[len(spy.deltas)-1], spy.fullCAS
		spy.mu.Unlock()
		if len(last) != 0 || full != 0 {
			t.Fatalf("the cancel carried %d changes and %d whole-image CASes; want one commit by change with none", len(last), full)
		}
		head, err := spy.GetHead(ctTimeout(t))
		if err != nil {
			t.Fatal(err)
		}
		if head.Gen != base.Gen+1 || chunkHeadIsDetached(head) || head.Holder != base.Holder || !reflect.DeepEqual(head.Chunks, base.Chunks) {
			t.Fatalf("HEAD after the cancel: gen %d detached %v holder %q, %d chunks; want gen %d active with the base's %d chunks", head.Gen, chunkHeadIsDetached(head), head.Holder, len(head.Chunks), base.Gen+1, len(base.Chunks))
		}
		l.stMu.Lock()
		fenced, whole := l.fenced, l.wholeHeadLocked()
		l.stMu.Unlock()
		if fenced {
			t.Fatal("a cancelled detach fenced the layer")
		}
		if whole.Gen != head.Gen || !reflect.DeepEqual(whole.Chunks, head.Chunks) {
			t.Fatalf("the layer's HEAD after the cancel is gen %d with %d chunks; the remote's gen %d with %d", whole.Gen, len(whole.Chunks), head.Gen, len(head.Chunks))
		}
	}
	t.Run("cancel lands", func(t *testing.T) {
		l, spy, base := unresolvedV11Detach(t)
		settleAndCheck(t, l, spy, base)
	})
	t.Run("cancel reply lost after it applied", func(t *testing.T) {
		l, spy, base := unresolvedV11Detach(t)
		spy.fakeChunkRemote.mu.Lock()
		spy.fakeChunkRemote.casModes = []fakeCASMode{casAppliedLost}
		spy.fakeChunkRemote.mu.Unlock()
		settleAndCheck(t, l, spy, base)
	})
}
