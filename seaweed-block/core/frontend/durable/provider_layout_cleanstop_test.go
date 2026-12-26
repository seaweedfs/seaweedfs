package durable

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// startLayoutRoot hands the chunk layer the clean stop its claim was built
// on: a restart at a higher epoch on HEAD detached (committed, idle) by this
// root's lineage reports HEAD's position and the lineage; a restart that
// continues its own live claim reports none.
func TestStartLayoutRootReportsTheCleanStop(t *testing.T) {
	ctx := context.Background()
	cat, err := chunkstore.NewBCatalog(chunkstore.NewMemFiler(), &layoutCrashBlobs{b: map[string][]byte{}}, "/clean-stop")
	if err != nil {
		t.Fatal(err)
	}
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	ref := chunkstore.VolumeRef{Name: "v", ID: id}
	if _, err := cat.CreateVolume(ctx, ref, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	st, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	ws, err := storage.CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "store"), 64, 4096, storage.WALStoreOptions{ChunkBlocks: 4})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.Close() })
	if err := ws.SetLayoutIdentity("k1", true); err != nil {
		t.Fatal(err)
	}
	h, proof, err := startLayoutRoot(ctx, ws, st, layout.HolderID{Epoch: 1, Holder: "s/r"}, 1)
	if err != nil {
		t.Fatalf("first claim: %v", err)
	}
	if proof != nil {
		t.Fatalf("a claim of an unclaimed HEAD reported a clean stop %+v", proof)
	}
	// HEAD detached by this lineage at position 0, committed and idle.
	rn := layout.RootName{Hash: layout.Sum([]byte("image"))}
	det := h
	det.State, det.Current = layout.StateDetached, &rn
	if err := st.UpdateHead(ctx, h.Gen, det, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	if err := ws.SetLayoutIdentity("k1", false); err != nil {
		t.Fatal(err)
	}
	if _, proof, err = startLayoutRoot(ctx, ws, st, layout.HolderID{Epoch: 2, Holder: "s/r"}, 1); err != nil {
		t.Fatalf("restart: %v", err)
	}
	if proof == nil || *proof != (storage.ChunkCleanStop{Position: det.Position, ClaimID: "k1"}) {
		t.Fatalf("clean stop %+v, want {%d k1}", proof, det.Position)
	}
	if _, proof, err = startLayoutRoot(ctx, ws, st, layout.HolderID{Epoch: 2, Holder: "s/r"}, 1); err != nil || proof != nil {
		t.Fatalf("a restart continuing its own live claim: %+v %v, want no clean stop", proof, err)
	}
}
