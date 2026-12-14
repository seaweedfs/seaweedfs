package chunkstore

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// requestDuringCutRemote is the holder's layout remote whose first commit
// check runs a snapshot request: the cut is then past its barrier.
type requestDuringCutRemote struct {
	*LayoutRemote
	request func()
	done    atomic.Bool
}

func (r *requestDuringCutRemote) CheckCommit(ctx context.Context, e storage.ChunkHeadVersion, n storage.ChunkHead) error {
	if r.request != nil && r.done.CompareAndSwap(false, true) {
		r.request()
	}
	return r.LayoutRemote.CheckCommit(ctx, e, n)
}

func positionLayer(t *testing.T) (*layoutHost, *storage.WALStore, *requestDuringCutRemote, storage.ChunkLayer) {
	t.Helper()
	lh := newLayoutHost(t)
	s, err := storage.CreateWALStoreWithOptions(filepath.Join(lh.dir, "a"), lrBlocks, 4096, storage.WALStoreOptions{ChunkBlocks: lrChunkBlocks})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	inner, err := NewLayoutRemote(lh.cat, lh.v, lh.me)
	if err != nil {
		t.Fatal(err)
	}
	r := &requestDuringCutRemote{LayoutRemote: inner}
	l, err := storage.AttachChunkLayer(s, r, storage.ChunkLayerConfig{ChunkBlocks: lrChunkBlocks, Epoch: lh.me.Epoch, Holder: lh.me.Holder, FreshFromHead: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close(); _ = s.Close() })
	return lh, s, r, l
}

// A snapshot request that arrives while a cut is already past its barrier
// is not named by that cut: its image is older than the request (a write
// acknowledged just before the request is not in it). That cut commits
// unnamed; the request's own cut takes the name, at or past the request.
func TestASnapshotNameIsNotTakenByACutPastItsBarrier(t *testing.T) {
	ctx := context.Background()
	lh, s, r, l := positionLayer(t)
	writeSync(t, s, map[uint32][]byte{0: block(1)})
	var from uint64
	r.request = func() {
		// The write acknowledged just before the request, then the request.
		writeSync(t, s, map[uint32][]byte{lrChunkBlocks: block(2)})
		from = s.NextLSN() - 1
		r.SetSnapshot("daily", layout.SnapshotMeta{CreatedNs: 1}, from)
	}
	first, err := l.Cut(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if first.H >= from {
		t.Fatalf("setup: the first cut at %d covers the request's position %d; want it past its barrier before the request", first.H, from)
	}
	if _, named := lh.head().Snapshots["daily"]; named {
		t.Fatalf("the cut at %d took the name of a request at %d: its image is older than the request", first.H, from)
	}
	second, err := l.Cut(ctx)
	if err != nil {
		t.Fatal(err)
	}
	h := lh.head()
	if _, named := h.Snapshots["daily"]; !named {
		t.Fatalf("the request's own cut (at %d) did not take the name; snapshots %v", second.H, h.Snapshots)
	}
	if second.H < from || h.Position < from {
		t.Fatalf("the named image is at %d (HEAD %d); want at or past the request's %d", second.H, h.Position, from)
	}
	// The named snapshot is this image itself: its own root and position,
	// not an older root kept under the name.
	snap := h.Snapshots["daily"]
	if h.Current == nil || snap.Root != *h.Current || snap.Position != h.Position || snap.Position < from {
		t.Fatalf("snapshot daily: root %v position %d; want HEAD's root %v and position %d (>= %d)", snap.Root, snap.Position, h.Current, h.Position, from)
	}
	lh.readBack("reader", map[uint32][]byte{0: block(1), lrChunkBlocks: block(2)})
}

// A request that gives up withdraws its name: no later cut names an image
// for it, even one at or past its position.
func TestAWithdrawnSnapshotNameIsNeverRecorded(t *testing.T) {
	ctx := context.Background()
	lh, s, r, l := positionLayer(t)
	writeSync(t, s, map[uint32][]byte{0: block(1)})
	r.SetSnapshot("daily", layout.SnapshotMeta{CreatedNs: 1}, s.NextLSN()-1)
	r.DropSnapshot()
	if _, err := l.Cut(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.CommitPendingSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if _, named := lh.head().Snapshots["daily"]; named {
		t.Fatal("a withdrawn name was recorded by a later cut")
	}
}

// Naming the current image without a cut is refused when HEAD is older
// than the request: it would leave out writes acknowledged before it.
func TestAPendingNameIsNotPutOnAnImageOlderThanTheRequest(t *testing.T) {
	ctx := context.Background()
	lh, s, r, l := positionLayer(t)
	writeSync(t, s, map[uint32][]byte{0: block(1)})
	if _, err := l.Cut(ctx); err != nil {
		t.Fatal(err)
	}
	writeSync(t, s, map[uint32][]byte{lrChunkBlocks: block(2)})
	r.SetSnapshot("daily", layout.SnapshotMeta{CreatedNs: 1}, s.NextLSN()-1)
	if err := r.CommitPendingSnapshot(ctx); !errors.Is(err, storage.ErrChunkHeadPrecondition) {
		t.Fatalf("naming HEAD older than the request: %v; want refused (precondition)", err)
	}
	if _, named := lh.head().Snapshots["daily"]; named {
		t.Fatal("the name was put on an image older than its request")
	}
}
