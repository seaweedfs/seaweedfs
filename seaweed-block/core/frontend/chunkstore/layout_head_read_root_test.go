package chunkstore

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// afterCASRemote is the holder's layout remote, marking when a HEAD write
// has returned, so a test can count what the layer reads after it.
type afterCASRemote struct {
	*LayoutRemote
	after   atomic.Bool
	onAfter func()
}

func (r *afterCASRemote) CASHead(ctx context.Context, e storage.ChunkHeadVersion, n storage.ChunkHead) (uint64, error) {
	gen, err := r.LayoutRemote.CASHead(ctx, e, n)
	r.after.Store(true)
	if r.onAfter != nil {
		r.onAfter()
	}
	return gen, err
}

// manifestReads attaches a chunk layer over the holder's layout remote, one
// block written in every chunk, and counts every lookup of a root or a
// segment made while counting is on.
func manifestReads(t *testing.T) (*storage.WALStore, *afterCASRemote, storage.ChunkLayer, *atomic.Bool, *atomic.Int64) {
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
	w := &afterCASRemote{LayoutRemote: r}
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
	var counting atomic.Bool
	var reads atomic.Int64
	lh.ff.afterLookup = func(p string) {
		if counting.Load() && (strings.Contains(p, "/root/") || strings.Contains(p, "/seg/")) {
			reads.Add(1)
		}
	}
	return s, w, l, &counting, &reads
}

// The confirmation after a HEAD write compares HEAD's generation, epoch and
// holder only, inside the HEAD step's fixed 2 s limit, so it reads HEAD and
// nothing else: no root and no segment, whose number grows with the volume.
func TestTheConfirmationAfterAHeadWriteReadsNoManifest(t *testing.T) {
	_, w, l, counting, reads := manifestReads(t)
	w.onAfter = func() { counting.Store(true) } // count what is read once the HEAD write returns
	if _, err := l.Cut(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !w.after.Load() {
		t.Fatal("setup: the cut wrote no HEAD")
	}
	if n := reads.Load(); n != 0 {
		t.Fatalf("the confirmation after the HEAD write read %d roots or segments; want 0 (HEAD only)", n)
	}
}

// A cut with nothing new (a no-op cut, run each interval on an idle volume)
// still reads HEAD to observe authority. While HEAD is the image the layer
// already holds, it reads HEAD only and keeps its chunk list: no root and no
// segment.
func TestANoOpCutReadsNoManifestWhileHeadIsUnchanged(t *testing.T) {
	_, remote, l, counting, reads := manifestReads(t)
	if _, err := l.Cut(context.Background()); err != nil { // publish the written chunks
		t.Fatal(err)
	}
	counting.Store(true)
	res, err := l.Cut(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !res.Noop {
		t.Fatalf("setup: the second cut was not a no-op: %+v", res)
	}
	if n := reads.Load(); n != 0 {
		t.Fatalf("a no-op cut over an unchanged HEAD read %d roots or segments; want 0", n)
	}
	if res.Head.Chunks == nil {
		// The v1.1 format: a cut's result reports HEAD's identity only. HEAD
		// itself, read once the cut's reads are counted, still names every
		// chunk at the result's generation.
		counting.Store(false)
		h, err := remote.GetHead(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if h.Gen != res.Head.Gen || len(h.Chunks) != lrBlocks/lrChunkBlocks {
			t.Fatalf("after the no-op cut HEAD is gen %d with %d chunks; want the result's gen %d with the %d it already held", h.Gen, len(h.Chunks), res.Head.Gen, lrBlocks/lrChunkBlocks)
		}
	} else if len(res.Head.Chunks) != lrBlocks/lrChunkBlocks {
		t.Fatalf("the no-op cut's HEAD names %d chunks; want the %d it already held", len(res.Head.Chunks), lrBlocks/lrChunkBlocks)
	}
}

// A no-op cut over a HEAD another holder has claimed since the last cut reads
// HEAD's identity through the root reader, finds it changed, and fences: it
// never keeps its base over a changed HEAD.
func TestANoOpCutOverAForeignClaimFences(t *testing.T) {
	ctx := context.Background()
	_, w, l, _, _ := manifestReads(t)
	if _, err := l.Cut(ctx); err != nil { // publish the written chunks
		t.Fatal(err)
	}
	if _, err := layout.RunClaim(ctx, w.st, okClaimLease{}, layout.HolderID{Epoch: w.me.Epoch + 1, Holder: "foreign", ClaimID: "foreign-claim"}); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Cut(ctx); !errors.Is(err, storage.ErrChunkLayerFenced) {
		t.Fatalf("a no-op cut over a foreign claim: %v; want ErrChunkLayerFenced", err)
	}
	if !l.Fenced() {
		t.Fatal("the layer is not fenced after a no-op cut over a foreign claim")
	}
}

// The generation token can move while HEAD keeps this holder's own identity
// and image: a session ended without its commit (a stop's abort), seen by a
// HEAD read before the abandonment notice, forces the view. A no-op cut then reads the whole HEAD and completes on the newer
// generation; keeping the base because epoch and holder still match would
// leave the layer on a generation HEAD no longer has.
func TestANoOpCutAfterTheTokenMovedUnderTheHoldersOwnIdentityReadsTheWholeHead(t *testing.T) {
	ctx := context.Background()
	lh := newLayoutHost(t)
	s, l, r := lh.attach("a", true, true)
	defer s.Close()
	writeSync(t, s, map[uint32][]byte{2: block(2)})
	first, err := l.Cut(ctx)
	if err != nil {
		t.Fatal(err)
	}
	session, err := r.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	st, err := lh.cat.Store(lh.v)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := layout.RunAbort(ctx, st, lh.me, session, layout.CauseSessionRollback); err != nil {
		t.Fatal(err)
	}
	// An adapter HEAD read in progress observes the ended session before the
	// abandonment notice and forces the view: the token moves, identity and
	// image stay.
	if _, err := r.GetHead(ctx); err != nil {
		t.Fatal(err)
	}
	r.Abort()
	var reads atomic.Int64
	lh.ff.afterLookup = func(p string) {
		if strings.Contains(p, "/root/") || strings.Contains(p, "/seg/") {
			reads.Add(1)
		}
	}
	second, err := l.Cut(ctx)
	if err != nil {
		t.Fatalf("no-op cut after the token moved: %v", err)
	}
	if !second.Noop {
		t.Fatalf("setup: the cut after the abort was not a no-op: %+v", second)
	}
	if second.Head.Gen == first.Head.Gen {
		t.Fatalf("the no-op cut kept generation %d; HEAD's token moved, so it must complete on the newer one", first.Head.Gen)
	}
	if reads.Load() == 0 {
		t.Fatal("the no-op cut read no root or segment although HEAD's token moved; want the whole HEAD")
	}
	if e, h := second.Head.Epoch, second.Head.Holder; e != first.Head.Epoch || h != first.Head.Holder {
		t.Fatalf("setup: the holder's identity changed: %d/%s, was %d/%s", e, h, first.Head.Epoch, first.Head.Holder)
	}
}
