package durable_test

import (
	"context"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// writeCountingFiler counts every mutating filer call.
type writeCountingFiler struct {
	*chunkstore.MemFiler
	writes atomic.Int64
}

func (f *writeCountingFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error {
	f.writes.Add(1)
	return f.MemFiler.CreateEntry(ctx, dir, e, oExcl)
}

func (f *writeCountingFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	f.writes.Add(1)
	return f.MemFiler.UpdateEntry(ctx, dir, e, expected)
}

func (f *writeCountingFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	f.writes.Add(1)
	return f.MemFiler.DeleteEntry(ctx, dir, name, expected)
}

// countingStartStore counts the HEAD reads a holder's Start makes.
type countingStartStore struct {
	layout.StartStore
	reads *atomic.Int64
}

func (s countingStartStore) ReadHead(ctx context.Context) (layout.Head, bool, error) {
	s.reads.Add(1)
	return s.StartStore.ReadHead(ctx)
}

// A v1.0.x holder meeting a HEAD written by a newer format refuses it once
// and finally: its recovery answers the newer-version refusal (use a newer
// binary), the volume is not served, no Start is retried (the HEAD reads
// stay at one across a wait), and nothing is written to the filer.
func TestLayoutProviderRefusesANewerHeadOnceAndWritesNothing(t *testing.T) {
	ctx := context.Background()
	f := &writeCountingFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, err := chunkstore.NewBCatalog(f, &layoutProviderBlobs{blobs: map[string][]byte{}}, "/layout-test")
	if err != nil {
		t.Fatal(err)
	}
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	v := chunkstore.VolumeRef{Name: "v1", ID: id}
	if _, err = cat.CreateVolume(ctx, v, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	dir := path.Join("/layout-test", v.Dir())
	e, err := f.LookupEntry(ctx, dir, layout.HeadName)
	if err != nil {
		t.Fatal(err)
	}
	b := e.Content
	e.Content = append(append([]byte(`{"version":1,`), b[1:len(b)-1]...), []byte(`,"current_bytes":10,"ext":{"later":1}}`)...)
	if err := f.MemFiler.UpdateEntry(ctx, dir, e, nil); err != nil {
		t.Fatal(err)
	}
	writes := f.writes.Load()
	var reads atomic.Int64
	view := newStubView(healthyProj(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1}))
	p, err := durable.NewDurableProvider(durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), NumBlocks: 64, BlockSize: 4096, ChunkBlocks: 4, ChunkHolder: "s/r1",
		ChunkLayoutHeadFor: func(string) (layout.StartStore, error) {
			st, err := cat.Store(v)
			if err != nil {
				return nil, err
			}
			return countingStartStore{StartStore: st, reads: &reads}, nil
		},
		ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
			return chunkstore.NewLayoutRemote(cat, v, me)
		},
	}, view)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	_, err = p.RecoverVolume(ctx, "v1")
	if err == nil || !strings.Contains(err.Error(), "written by a newer version: use a newer binary") {
		t.Fatalf("recovery over a newer HEAD: %v; want the newer-version refusal", err)
	}
	time.Sleep(500 * time.Millisecond) // a retry loop would read HEAD again
	if n := reads.Load(); n != 1 {
		t.Fatalf("%d HEAD reads; want one Start attempt, no retry", n)
	}
	if n := f.writes.Load() - writes; n != 0 {
		t.Fatalf("%d filer writes; want none", n)
	}
}
