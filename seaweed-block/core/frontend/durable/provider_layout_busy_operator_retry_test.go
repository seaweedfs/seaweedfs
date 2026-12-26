package durable_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// busyOperatorFiler is the holder's filer: while armed, before each HEAD
// write that commits the snapshot named want, an operator deletes one of the
// spare snapshots through its own catalog (a genuine store-direct HEAD write
// that leaves the image in place), so the holder's conditional update loses.
type busyOperatorFiler struct {
	chunkstore.Filer
	mu      sync.Mutex
	armed   bool
	want    string
	spares  []string
	deletes int
	op      func(name string) error
	id      layout.VolumeID
}

func (f *busyOperatorFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	f.mu.Lock()
	inject := ""
	if f.armed && e.GetName() == layout.HeadName && len(f.spares) > 0 {
		gen, _ := strconv.ParseUint(string(expected["swb.layout.gen"]), 10, 64)
		if h, err := layout.DecodeHead(e.GetContent(), gen+1, f.id); err == nil {
			if _, ok := h.Snapshots[f.want]; ok {
				inject, f.spares = f.spares[0], f.spares[1:]
				f.deletes++
			}
		}
	}
	f.mu.Unlock()
	if inject != "" {
		if err := f.op(inject); err != nil {
			return fmt.Errorf("operator delete of %s: %w", inject, err)
		}
	}
	return f.Filer.UpdateEntry(ctx, dir, e, expected)
}

// A snapshot whose commit loses to a genuine concurrent HEAD writer (a busy
// operator deleting snapshots during it, more often than the commit's
// bounded retry) answers head_conflict and names nothing. The IMMEDIATE
// retry is a fresh attempt: it names the snapshot, at the image that holds
// the data written before the lost commit, and that data reads back from the
// store alone. Asked once more, the same name is answered from HEAD without
// another commit.
//
// In v1 the immediate retry committed the requeued data without the name and
// answered "not in HEAD after its commit"; this test pinned that defect until
// the retry named the snapshot.
func TestSnapshotRetryAfterAGenuineConflictNamesTheSnapshotWithItsData(t *testing.T) {
	ctx := context.Background()
	mem := chunkstore.NewMemFiler()
	blobs := &layoutProviderBlobs{blobs: map[string][]byte{}}
	op, err := chunkstore.NewBCatalog(mem, blobs, "/layout-test")
	if err != nil {
		t.Fatal(err)
	}
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	v := chunkstore.VolumeRef{Name: "v1", ID: id}
	if _, err = op.CreateVolume(ctx, v, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	busy := &busyOperatorFiler{Filer: mem, want: "b", id: id, op: func(name string) error { _, err := op.DeleteSnapshot(ctx, v, name); return err }}
	cat, err := chunkstore.NewBCatalog(busy, blobs, "/layout-test")
	if err != nil {
		t.Fatal(err)
	}
	view := newStubView(healthyProj(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1}))
	p, err := durable.NewDurableProvider(durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), NumBlocks: 64, BlockSize: 4096, ChunkBlocks: 4, ChunkHolder: "s/r1",
		ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(v) },
		ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
			return chunkstore.NewLayoutRemote(cat, v, me)
		},
	}, view)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	s, err := p.EnsureStorage("v1")
	if err != nil {
		t.Fatal(err)
	}
	ws := s.(*storage.WALStore)
	if _, err = p.RecoverVolume(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	head := func() layout.Head {
		h, _, err := op.ReadHead(ctx, v)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	write := func(lba uint32, tag string) []byte {
		b := bytes.Repeat([]byte(fmt.Sprintf("%-16s", tag)), 4096/16)
		if _, err := ws.Write(lba, b); err != nil {
			t.Fatal(err)
		}
		if _, err := ws.Sync(); err != nil {
			t.Fatal(err)
		}
		return b
	}
	write(0, "first")
	spares := []string{"x1", "x2", "x3", "x4", "x5", "x6"}
	for _, n := range append([]string{"s0"}, spares...) {
		if _, err := p.SnapshotVolume(ctx, "v1", n, layout.SnapshotMeta{CreatedNs: 1}); err != nil {
			t.Fatalf("setup snapshot %s: %v", n, err)
		}
	}
	data := write(1, "during-the-busy")
	before := head()
	busy.mu.Lock()
	busy.armed, busy.spares = true, spares
	busy.mu.Unlock()

	_, err = p.SnapshotVolume(ctx, "v1", "b", layout.SnapshotMeta{CreatedNs: 2})
	busy.mu.Lock()
	busy.armed = false
	deletes := busy.deletes
	busy.mu.Unlock()
	if !errors.Is(err, storage.ErrChunkHeadPrecondition) {
		t.Fatalf("snapshot b with a busy operator (%d deletes during its commit): %v; want head_conflict (ErrChunkHeadPrecondition)", deletes, err)
	}
	if h := head(); h.Position != before.Position || h.Current == nil || *h.Current != *before.Current {
		t.Fatalf("the lost commit moved HEAD's image: position %d -> %d", before.Position, h.Position)
	} else if _, named := h.Snapshots["b"]; named {
		t.Fatal("the lost commit named b")
	}

	// The immediate retry is a fresh attempt: no error, and b is in HEAD at
	// the current image, one position past the one before, HEAD idle.
	hd, err := p.SnapshotVolume(ctx, "v1", "b", layout.SnapshotMeta{CreatedNs: 3})
	if err != nil {
		t.Fatalf("immediate retry of b: %v; want no error", err)
	}
	after := head()
	sn, named := after.Snapshots["b"]
	if !named || after.Current == nil || sn.Root != *after.Current {
		t.Fatalf("immediate retry of b: named %t at %v, current %v; want b in HEAD at the current image", named, sn.Root, after.Current)
	}
	if after.Position != before.Position+1 || after.Activity.Kind != layout.ActIdle {
		t.Fatalf("immediate retry of b: position %d -> %d, activity %s; want one past the one before, HEAD idle", before.Position, after.Position, after.Activity.Kind)
	}
	if hb, ok := hd.Snapshots["b"]; !ok || hb.Root != sn.Root {
		t.Fatalf("the retry's answer names b at %v, HEAD names it at %v", hb.Root, sn.Root)
	}
	// The other snapshots are what the operator's deletes left.
	busy.mu.Lock()
	left := append([]string{"s0", "b"}, busy.spares...)
	busy.mu.Unlock()
	if len(after.Snapshots) != len(left) {
		t.Fatalf("after the retry HEAD holds %d snapshots, want %d: %v", len(after.Snapshots), len(left), left)
	}
	for _, n := range left {
		if _, ok := after.Snapshots[n]; !ok {
			t.Fatalf("after the retry HEAD does not hold %q; want %v", n, left)
		}
	}

	// The data: block 1 of the image that b names, read from the store alone.
	// A name without its data would be worse than the old defect, and the
	// holder's local read cannot show it.
	if got := coldBlock(t, ctx, op, v, "/layout-test", sn.Root, 1, 4096, 4); !bytes.Equal(got, data) {
		t.Fatalf("block 1 of the image that b names, read cold from the store: %d bytes, not the block written before the lost commit", len(got))
	}
	if got := coldBlock(t, ctx, op, v, "/layout-test", *before.Current, 1, 4096, 4); bytes.Equal(got, data) {
		t.Fatal("control: the image before the lost commit already holds the block, so the cold read above shows nothing")
	}
	if got, err := ws.Read(1); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("block 1 from the holder after the snapshots: %v", err)
	}

	// The same name once more: answered from HEAD, and HEAD is not written.
	again, err := p.SnapshotVolume(ctx, "v1", "b", layout.SnapshotMeta{CreatedNs: 4})
	if err != nil {
		t.Fatalf("b asked once more: %v", err)
	}
	if ab, ok := again.Snapshots["b"]; !ok || ab.Root != sn.Root {
		t.Fatalf("b asked once more is answered with %+v; want the snapshot at %v", again.Snapshots["b"], sn.Root)
	}
	if h := head(); h.Gen != after.Gen || h.Position != after.Position || len(h.Snapshots) != len(after.Snapshots) {
		t.Fatalf("b asked once more wrote HEAD: generation %d -> %d, position %d -> %d", after.Gen, h.Gen, after.Position, h.Position)
	}
	t.Logf("operator deletes during the lost commit: %d", deletes)
}

// coldBlock reads one block of the image root from the store alone: a reader
// over the operator's catalog, nothing of the holder's.
func coldBlock(t *testing.T, ctx context.Context, cat *chunkstore.BCatalog, v chunkstore.VolumeRef, base string, root layout.RootName, block, blockSize, chunkBlocks int) []byte {
	t.Helper()
	st, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	rd, err := layout.NewReader(base, v.Dir(), st.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	var out []byte
	var readErr error
	if err := rd.EachRef(ctx, root, layout.AllShards, func(i uint64, r layout.Ref) bool {
		if i != uint64(block/chunkBlocks) {
			return true
		}
		c, e := rd.ReadRef(ctx, r)
		if e != nil {
			readErr = e
			return false
		}
		off := (block % chunkBlocks) * blockSize
		if len(c) >= off+blockSize {
			out = c[off : off+blockSize]
		}
		return false
	}); err != nil {
		t.Fatalf("cold read of %v: %v", root, err)
	}
	if readErr != nil {
		t.Fatalf("cold read of %v: %v", root, readErr)
	}
	return out
}
