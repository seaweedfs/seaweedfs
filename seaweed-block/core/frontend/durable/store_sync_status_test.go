package durable

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// refusingBlobs is the layout's object store whose uploads the test turns
// into a store_not_synced refusal (as the real client refuses them) or an
// unrelated failure.
type refusingBlobs struct {
	*kzLayoutBlobs
	mode atomic.Int32 // 0 upload, 1 store_not_synced, 2 an unrelated failure
}

func (b *refusingBlobs) Put(ctx context.Context, data []byte) (string, error) {
	switch b.mode.Load() {
	case 1:
		return "", &chunkstore.CatalogError{Code: chunkstore.CodeStoreNotSynced, Retryable: true, Err: storage.ErrChunkStoreNotSynced, Message: "the filer's storage rule does not fsync"}
	case 2:
		return "", errors.New("connection refused: the store is away")
	}
	return b.kzLayoutBlobs.Put(ctx, data)
}

// The status of a named volume whose uploads require the
// store's sync: fsync-required from the start, before any upload; after a cut
// refused for it, fsync-required-REFUSED, with the cause in the last
// failure; after an UNRELATED failure the last failure shows THAT cause and
// the status stays REFUSED (neither masks the other); after a cut that
// commits an upload, fsync-required again.
func TestBlock12StoreSyncStatusLastsFromARefusalToACommittedUpload(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	blobs := &refusingBlobs{kzLayoutBlobs: &kzLayoutBlobs{b: map[string][]byte{}}}
	cat, err := chunkstore.NewBCatalog(&openAtFiler{MemFiler: chunkstore.NewMemFiler()}, blobs, "/open-at")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "v1", quietGeometry())
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewDurableProvider(ProviderConfig{
		Impl: ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16, ChunkHolder: "srv-a",
		ChunkEndpoint:      layout.Endpoint{Data: "127.0.0.1:3260", Control: "127.0.0.1:3261"},
		ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(res.Ref) },
		ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
			return chunkstore.NewLayoutRemote(cat, res.Ref, me)
		},
		ChunkRequireStoreSync: true,
	}, noMaster)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	quietOpen(t, ctx, p, res.Ref, res.Gen)
	status := func() *ChunkStatus {
		t.Helper()
		for _, st := range p.DurableStatuses() {
			if st.Chunk != nil {
				return st.Chunk
			}
		}
		t.Fatal("no chunk status")
		return nil
	}
	if got := status().StoreSync; got != "fsync-required" {
		t.Fatalf("at the start, before any upload: storeSync %q; want the policy fsync-required", got)
	}
	cut := func(fill byte, mode int32) error {
		t.Helper()
		quietWrite(t, ctx, p, int64(fill)*4096, fill)
		blobs.mode.Store(mode)
		// An unreachable store is retried until the cut's deadline, as
		// today; a refusal ends the attempt at once.
		cutCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		_, err := p.CutVolume(cutCtx, "v1", 0)
		return err
	}
	if err := cut(1, 1); err == nil {
		t.Fatal("a cut under a rule that does not fsync committed")
	}
	cs := status()
	if cs.StoreSync != "fsync-required-REFUSED" || cs.Stats.LastCutFailure == nil || cs.Stats.LastCutFailure.Code != "store_not_synced" {
		t.Fatalf("after a refused cut: storeSync %q, last failure %+v; want REFUSED and store_not_synced", cs.StoreSync, cs.Stats.LastCutFailure)
	}
	if err := cut(2, 2); err == nil {
		t.Fatal("a cut with the store away committed")
	}
	cs = status()
	if cs.StoreSync != "fsync-required-REFUSED" || cs.Stats.LastCutFailure == nil || cs.Stats.LastCutFailure.Code == "store_not_synced" {
		t.Fatalf("after an unrelated failure: storeSync %q, last failure %+v; want REFUSED kept and the later cause shown", cs.StoreSync, cs.Stats.LastCutFailure)
	}
	if err := cut(3, 0); err != nil {
		t.Fatalf("a cut once the rule syncs: %v", err)
	}
	if got := status().StoreSync; got != "fsync-required" {
		t.Fatalf("after a cut that committed an upload: storeSync %q; want fsync-required", got)
	}
}

// At the provider: a DIRTY PLAIN DETACH whose upload
// the store's rule refuses ABORTS, confirmed: the error names
// ErrDetachAborted with the store_not_synced cause, the record stays LIVE at
// its checkpoint (no new image), and the guest's I/O continues.
func TestBlock12DetachUnderARuleThatDoesNotSyncAbortsAndServes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	blobs := &refusingBlobs{kzLayoutBlobs: &kzLayoutBlobs{b: map[string][]byte{}}}
	cat, err := chunkstore.NewBCatalog(&openAtFiler{MemFiler: chunkstore.NewMemFiler()}, blobs, "/open-at")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "v1", quietGeometry())
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewDurableProvider(ProviderConfig{
		Impl: ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16, ChunkHolder: "srv-a",
		ChunkEndpoint:      layout.Endpoint{Data: "127.0.0.1:3260", Control: "127.0.0.1:3261"},
		ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(res.Ref) },
		ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
			return chunkstore.NewLayoutRemote(cat, res.Ref, me)
		},
		ChunkRequireStoreSync: true,
	}, noMaster)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	quietOpen(t, ctx, p, res.Ref, res.Gen)
	quietWrite(t, ctx, p, 0, 0x11)
	before := quietRecord(t, ctx, cat, res.Ref)
	blobs.mode.Store(1)
	dctx, stop := context.WithTimeout(ctx, 30*time.Second)
	_, _, derr := p.DetachVolumePlain(dctx, "v1")
	stop()
	if !errors.Is(derr, ErrDetachAborted) || !errors.Is(derr, storage.ErrChunkStoreNotSynced) {
		t.Fatalf("a dirty plain detach under a rule that does not fsync: %v; want a confirmed abort naming store_not_synced", derr)
	}
	after := quietRecord(t, ctx, cat, res.Ref)
	if after.State != layout.StateLive || after.Position != before.Position || after.Current == nil || before.Current == nil || *after.Current != *before.Current {
		t.Fatalf("after the refused detach: state %s, position %d -> %d; want LIVE at the unchanged checkpoint", after.State, before.Position, after.Position)
	}
	blobs.mode.Store(0)
	quietWrite(t, ctx, p, 4096, 0x22) // the guest's I/O continues
}
