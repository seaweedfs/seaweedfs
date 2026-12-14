package chunkstore

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// c1Layer is c1Cut's setup without its cut: a fresh volume with one block
// written in every chunk, its chunk layer over a c1Remote (the real
// pre-check), and pool lookups made inside CASHead counted.
func c1Layer(t *testing.T) (*layoutHost, *c1Remote, storage.ChunkLayer) {
	t.Helper()
	lh := newLayoutHost(t)
	s, err := storage.CreateWALStoreWithOptions(filepath.Join(lh.dir, "a"), lrBlocks, 4096, storage.WALStoreOptions{ChunkBlocks: lrChunkBlocks})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	r, err := NewLayoutRemote(lh.cat, lh.v, lh.me)
	if err != nil {
		t.Fatal(err)
	}
	w := &c1Remote{LayoutRemote: r, ff: lh.ff}
	l, err := storage.AttachChunkLayer(s, w, storage.ChunkLayerConfig{ChunkBlocks: lrChunkBlocks, Epoch: lh.me.Epoch, Holder: lh.me.Holder, FreshFromHead: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close(); _ = s.Close() })
	blocks := map[uint32][]byte{}
	for c := uint32(0); c < lrBlocks/lrChunkBlocks; c++ {
		blocks[c*lrChunkBlocks] = block(byte(c + 1))
	}
	writeSync(t, s, blocks)
	lh.ff.afterLookup = func(p string) {
		if strings.Contains(p, "/pool/") && w.inCAS.Load() {
			w.casGot.Add(1)
		}
	}
	return lh, w, l
}

// A HEAD update whose outcome is unknown is proposed again in the same open
// session; that attempt keeps the passed object check and its plan, so it
// looks up no chunk, neither in its check nor in its CAS. Clearing the check
// before the commit made every re-proposal of a 1 TiB cut redo all its
// lookups inside the HEAD update's budget, so the commit never finished;
// redoing them in the re-proposal's check wastes the same work outside it.
func TestReproposalAfterAnUnknownCommitOutcomeLooksUpNothing(t *testing.T) {
	lh, w, l := c1Layer(t)
	var total atomic.Int64
	inCAS := lh.ff.afterLookup
	lh.ff.afterLookup = func(p string) {
		inCAS(p)
		if strings.Contains(p, "/pool/") {
			total.Add(1)
		}
	}
	var lost atomic.Bool
	lh.ff.failUpdate = func(p string) error { // under ff.mu: the update is lost before it applies
		if strings.HasSuffix(p, "/HEAD") && w.inCAS.Load() && !lost.Load() {
			lost.Store(true)
			return errors.New("connection reset: the update's reply is lost")
		}
		return nil
	}
	if _, err := l.Cut(context.Background()); err == nil {
		t.Fatal("setup: the cut whose HEAD update was lost reported success")
	}
	if !lost.Load() {
		t.Fatal("setup: no HEAD update was lost")
	}
	if n := w.casGot.Load(); n != 0 {
		t.Fatalf("setup: the first CAS looked up %d chunks after a passed pre-check", n)
	}
	if total.Load() == 0 {
		t.Fatal("setup: the first cut's check looked up no chunk")
	}
	total.Store(0)
	if _, err := l.Cut(context.Background()); err != nil {
		t.Fatalf("the re-proposal after the unknown outcome: %v", err)
	}
	if n := w.casGot.Load(); n != 0 {
		t.Fatalf("the re-proposal in the same session looked up %d chunks in its CAS; the passed check was dropped", n)
	}
	if n := total.Load(); n != 0 {
		t.Fatalf("the re-proposal in the same session looked up %d chunks in all; the passed check was redone", n)
	}
	if lh.head().Current == nil {
		t.Fatal("no commit landed")
	}
}

// A detach whose HEAD update is lost before it applies is settled by
// cancelling it: the chunk layer publishes the base image again. That
// cancellation is a commit of its own, with no new chunk but a new root
// over the open snapshot session's segments; it is checked before its CAS
// like every HEAD commit, so the CAS (the HEAD step under the fixed limit)
// looks up no chunk, segment or root.
func TestDetachCancellationAfterALostUpdateLooksUpNothingInTheHeadStep(t *testing.T) {
	lh, w, l := c1Layer(t)
	var inStep atomic.Int64
	lh.ff.afterLookup = func(p string) {
		if w.inCAS.Load() && (strings.Contains(p, "/pool/") || strings.Contains(p, "/seg/") || strings.Contains(p, "/root/")) {
			inStep.Add(1)
		}
	}
	var lost atomic.Bool
	lh.ff.failUpdate = func(p string) error { // under ff.mu: the update is lost before it applies
		if strings.HasSuffix(p, "/HEAD") && w.inCAS.Load() && !lost.Load() {
			lost.Store(true)
			return errors.New("connection reset: the update's reply is lost")
		}
		return nil
	}
	if _, err := l.Detach(context.Background()); err == nil {
		t.Fatal("setup: the detach whose HEAD update was lost reported success")
	}
	if !lost.Load() {
		t.Fatal("setup: no HEAD update was lost")
	}
	inStep.Store(0)
	settled, _, err := l.SettleDetach(context.Background())
	if err != nil {
		t.Fatalf("settling the detach: %v", err)
	}
	if settled != storage.DetachNotPublished {
		t.Fatalf("settled %v, want the detach cancelled (not published)", settled)
	}
	if n := inStep.Load(); n != 0 {
		t.Fatalf("the cancellation's HEAD step looked up %d chunks, segments or roots; want 0 (checked before its CAS)", n)
	}
}
