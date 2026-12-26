package volume

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// Through the holder's entry: on a named volume a
// snapshot delete names the snapshot's generation; a name-only request is
// refused; a delayed duplicate of a delete of s@10 replayed after s was
// created again at another generation deletes nothing.
func TestBlock12NamedSnapshotDeleteBindsItsGeneration(t *testing.T) {
	ctx := context.Background()
	mf := chunkstore.NewMemFiler()
	cat, err := chunkstore.NewBCatalog(mf, mf.Blobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	ref := res.Ref
	s, _ := cat.Store(ref)
	put := func(gen uint64) {
		h, _, err := cat.ReadHead(ctx, ref)
		if err != nil {
			t.Fatal(err)
		}
		r := layout.RootName{Hash: layout.Sum([]byte("root")), SessionGen: 3}
		h.Version = layout.HeadVersion1
		h.Snapshots = map[string]layout.Snapshot{"s": {Root: r, Gen: gen}}
		if err := s.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
			t.Fatal(err)
		}
	}
	snapGen := func() uint64 {
		h, _, err := cat.ReadHead(ctx, ref)
		if err != nil {
			t.Fatal(err)
		}
		return h.Snapshots["s"].Gen
	}
	ctl := NewChunkControl(&fakeChunkProvider{}, cat, ref)
	// The entry is its HOLDER's: this process claims the record and binds it
	// (the entry writes only through that binding).
	born, _, err := s.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	live, err := layout.StartAt(ctx, s, "s1/r1", layout.Endpoint{}, layout.LocalRoot{Geometry: res.Geometry, ClaimID: "k", Fresh: true, Position: born.Position}, layout.At{VolumeID: ref.ID, Gen: born.Gen})
	if err != nil {
		t.Fatal(err)
	}
	defer cat.BindVolume(ref, live)()
	// Limit: a named volume's snapshot is the synchronous one only; one by
	// request id is refused before any read or write.
	if _, err := ctl.(*chunkControl).startSnapshotOperation(ctx, "v1", ChunkSnapshotRequest{Name: "r", RequestID: "req-1"}); !errors.Is(err, chunkstore.ErrNamedVolume) {
		t.Fatalf("a snapshot by request id on a named volume: %v; want ErrNamedVolume", err)
	}
	put(10)
	if _, err := ctl.DeleteSnapshot(ctx, "v1", "s"); !errors.Is(err, chunkstore.ErrSnapshotNeedsGen) || snapGen() != 10 {
		t.Fatalf("name-only delete on a named volume: %v, snapshot at %d; want ErrSnapshotNeedsGen, kept", err, snapGen())
	}
	if _, err := ctl.DeleteSnapshotAt(ctx, "v1", "s", 10); err != nil || snapGen() != 0 {
		t.Fatalf("delete s@10: %v, snapshot at %d; want gone", err, snapGen())
	}
	put(14) // s created again
	if _, err := ctl.DeleteSnapshotAt(ctx, "v1", "s", 10); err != nil || snapGen() != 14 {
		t.Fatalf("replay of s@10 after s@14 exists: %v, snapshot at %d; want no change, s@14 kept", err, snapGen())
	}
}

// On an UNNAMED volume the snapshot
// delete request is UNCHANGED: a "gen" field is refused as
// before (400, bad request, not retryable) at the HTTP entry, so a delayed
// duplicate "s at 10" never becomes a name-only delete of a later s.
func TestBlock12GenerationFormRefusedOnAnUnnamedVolume(t *testing.T) {
	ctx := context.Background()
	mf := chunkstore.NewMemFiler()
	cat, err := chunkstore.NewBCatalog(mf, mf.Blobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	id, _ := layout.ParseVolumeID("00112233445566778899aabbccddeeff")
	ref := chunkstore.VolumeRef{Name: "v1", ID: id}
	if _, err := cat.CreateVolume(ctx, ref, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	h, _, err := cat.ReadHead(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	h.Snapshots = map[string]layout.Snapshot{"s": {Root: layout.RootName{Hash: layout.Sum([]byte("root"))}}} // version 0: by name
	st, _ := cat.Store(ref)
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	srv := chunkServer(t, NewChunkControl(&fakeChunkProvider{}, cat, ref), true)
	before, _, _ := cat.ReadHead(ctx, ref)
	for _, gen := range []string{"10", "0", "null", "-1", `"x"`} { // every present value
		w := serve(t, srv, http.MethodPost, "/chunk/snapshot/delete", `{"volumeID":"v1","name":"s","gen":`+gen+`}`, "")
		got, _, _ := cat.ReadHead(ctx, ref)
		if _, kept := got.Snapshots["s"]; w.Code != http.StatusBadRequest || !kept || got.Gen != before.Gen {
			t.Fatalf("gen %s on an unnamed volume: HTTP %d %s, snapshot kept %t, HEAD gen %d (was %d); want 400, kept, unchanged", gen, w.Code, w.Body.String(), kept, got.Gen, before.Gen)
		}
	}
	// The request as it always was (no gen field) still deletes by name.
	w := serve(t, srv, http.MethodPost, "/chunk/snapshot/delete", `{"volumeID":"v1","name":"s"}`, "")
	got, _, _ := cat.ReadHead(ctx, ref)
	if _, kept := got.Snapshots["s"]; w.Code != http.StatusOK || kept {
		t.Fatalf("the request with no gen field: HTTP %d %s, snapshot kept %t; want deleted", w.Code, w.Body.String(), kept)
	}
}
