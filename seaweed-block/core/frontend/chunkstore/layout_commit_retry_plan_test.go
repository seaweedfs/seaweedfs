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
// looks up no chunk. Clearing the check before the commit made every
// re-proposal of a 1 TiB cut redo all its lookups inside the HEAD update's
// budget, so the commit never finished.
func TestReproposalAfterAnUnknownCommitOutcomeLooksUpNothing(t *testing.T) {
	lh, w, l := c1Layer(t)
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
	if _, err := l.Cut(context.Background()); err != nil {
		t.Fatalf("the re-proposal after the unknown outcome: %v", err)
	}
	if n := w.casGot.Load(); n != 0 {
		t.Fatalf("the re-proposal in the same session looked up %d chunks; the passed check was dropped", n)
	}
	if lh.head().Current == nil {
		t.Fatal("no commit landed")
	}
}
