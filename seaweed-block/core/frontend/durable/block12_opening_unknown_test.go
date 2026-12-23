package durable

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// openingLossFiler: once armed, the first HEAD update (the opening write) is
// applied or not (landed) and its answer is lost; it counts every armed
// HEAD update.
type openingLossFiler struct {
	*chunkstore.MemFiler
	armed  atomic.Bool
	landed bool
	sends  atomic.Int64
}

func (f *openingLossFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if !f.armed.Load() || !isRecordEntry(dir, e.GetName()) {
		return f.MemFiler.UpdateEntry(ctx, dir, e, expected)
	}
	if f.sends.Add(1) == 1 {
		if f.landed {
			if err := f.MemFiler.UpdateEntry(ctx, dir, e, expected); err != nil {
				return err
			}
		}
		return errors.New("connection reset: the opening write's answer is lost")
	}
	return f.MemFiler.UpdateEntry(ctx, dir, e, expected)
}

// grantView is a projection the test changes (the master's grant arriving).
type grantView struct{ p atomic.Value }

func (v *grantView) Projection() frontend.Projection { return v.p.Load().(frontend.Projection) }

// A volume WITHOUT a name keeps the public line's opening: a claim whose answer
// is lost (landed or not) during the deferred attach (started without
// authority, then granted) is retried by the attach loop (a landed one reads
// as this holder's own replay, one that did not land is sent again), and the
// volume then serves in this process. A named volume's lost opening stops its
// process (the named opening tests).
func TestBlock12UnknownOpeningOfAVolumeWithoutANameIsRetried(t *testing.T) {
	for _, landed := range []bool{true, false} {
		t.Run(map[bool]string{true: "landed", false: "not landed"}[landed], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			f := &openingLossFiler{MemFiler: chunkstore.NewMemFiler(), landed: landed}
			b := &kzLayoutBlobs{b: map[string][]byte{}}
			cat, err := chunkstore.NewBCatalog(f, b, "/opening")
			if err != nil {
				t.Fatal(err)
			}
			id, err := layout.NewVolumeID()
			if err != nil {
				t.Fatal(err)
			}
			ref := chunkstore.VolumeRef{Name: "v1", ID: id}
			if _, err := cat.CreateVolume(ctx, ref, layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096}); err != nil {
				t.Fatal(err)
			}
			view := &grantView{}
			view.p.Store(frontend.Projection{VolumeID: "v1", ReplicaID: "r1"}) // no authority yet
			p, err := NewDurableProvider(ProviderConfig{
				Impl: ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16,
				ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(ref) },
				ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
					return chunkstore.NewLayoutRemote(cat, ref, me)
				},
			}, view)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Close() })
			if _, err := p.EnsureStorage("v1"); err != nil {
				t.Fatal(err)
			}
			if _, err := p.RecoverVolume(ctx, "v1"); err != nil {
				t.Fatalf("recover without authority: %v (it should wait)", err)
			}
			f.armed.Store(true)
			view.p.Store(frontend.Projection{VolumeID: "v1", ReplicaID: "r1", Epoch: 3, EndpointVersion: 1, Healthy: true}) // the grant
			wctx, wcancel := waits.Deadline(t, ctx, 20*time.Second)
			defer wcancel()
			if err := waits.Poll(wctx, "the opening write is sent", 20*time.Millisecond, func(context.Context) (bool, error) {
				return f.sends.Load() >= 1, nil
			}); err != nil {
				t.Fatal(err)
			}
			// The host's assignment takes the granted line (a volume without a
			// name follows the master's line; no record binding latches it).
			p.Backend("v1").SetIdentity(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 3, EndpointVersion: 1})
			if err := waits.Poll(wctx, "the retried opening serves in this process", 50*time.Millisecond, func(ctx context.Context) (bool, error) {
				_, err := p.Backend("v1").Write(ctx, 0, bytes.Repeat([]byte{0x22}, 4096))
				return err == nil, nil
			}); err != nil {
				_, werr := p.Backend("v1").Write(ctx, 0, bytes.Repeat([]byte{0x22}, 4096))
				h, _, _ := cat.ReadHead(ctx, ref)
				t.Fatalf("%v (record writes sent: %d; the write: %v; the record: epoch %d holder %q state %s)", err, f.sends.Load(), werr, h.Epoch, h.Holder, h.State)
			}
			h, _, err := cat.ReadHead(ctx, ref)
			if err != nil || h.Epoch != 3 || h.State != layout.StateLive {
				t.Fatalf("the record after the retried opening: %+v %v; want Live at epoch 3", h, err)
			}
		})
	}
}
