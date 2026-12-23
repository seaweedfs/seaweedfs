package main

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// At the command: `sw-block ops chunk named-images` lists
// the published images (name, id, generation, geometry), against the store
// alone: a read. A volume that is not published is not listed.
func TestNamedImagesAtTheCommand(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	master, calls := countMaster(t)
	ctx := context.Background()
	list := func() []struct {
		Name       string `json:"name"`
		ID         string `json:"id"`
		Gen        uint64 `json:"gen"`
		SizeBytes  uint64 `json:"size_bytes"`
		ChunkBytes uint64 `json:"chunk_bytes"`
	} {
		t.Helper()
		code, out, errOut := runChunkWithin(t, 30*time.Second, "named-images", "--chunk-filer", "filer:18888", "--master", master)
		if code != 0 {
			t.Fatalf("named-images: exit %d: %s %s", code, out, errOut)
		}
		var doc struct {
			Images []struct {
				Name       string `json:"name"`
				ID         string `json:"id"`
				Gen        uint64 `json:"gen"`
				SizeBytes  uint64 `json:"size_bytes"`
				ChunkBytes uint64 `json:"chunk_bytes"`
			} `json:"images"`
		}
		if err := json.Unmarshal([]byte(out), &doc); err != nil {
			t.Fatalf("named-images: stdout is not the answer: %q (%v)", out, err)
		}
		return doc.Images
	}
	for _, n := range []string{"img", "plain"} {
		if code, _, out := namedCmd(t, master, "named-create", "--name", n, "--size-bytes", "268435456"); code != 0 {
			t.Fatalf("create %s: %d %s", n, code, out)
		}
	}
	if got := list(); len(got) != 0 {
		t.Fatalf("the listing before any publish: %+v; want none", got)
	}
	cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	ref, born, err := cat.OpenNamed(ctx, "img")
	if err != nil {
		t.Fatal(err)
	}
	st, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	image := layout.RootName{Hash: layout.Sum([]byte("an image")), SessionGen: 2}
	next := born
	next.Current, next.Position, next.Gen = &image, 7, born.Gen+1
	if err := st.UpdateHead(ctx, born.Gen, next, layout.CauseCommit); err != nil {
		t.Fatalf("fixture: the record with an image: %v", err)
	}
	code, a, out := namedCmd(t, master, "named-publish", "--name", "img", "--at", ref.ID.String()+",2")
	if code != 0 {
		t.Fatalf("publish: %d %s", code, out)
	}
	got := list()
	if len(got) != 1 || got[0].Name != "img" || got[0].ID != ref.ID.String() || got[0].Gen != a.Gen || got[0].SizeBytes != 268435456 || got[0].ChunkBytes != 4<<20 {
		t.Fatalf("the listing: %+v; want exactly img (id %s, generation %d, its geometry)", got, ref.ID, a.Gen)
	}
	if _, h, err := cat.OpenNamed(ctx, "img"); err != nil || h.Gen != a.Gen {
		t.Fatalf("the listing wrote the image's record: generation %d (%v); want %d", h.Gen, err, a.Gen)
	}
	if n := calls.Load(); n != 0 {
		t.Fatalf("the listing reached the master %d times", n)
	}
}
