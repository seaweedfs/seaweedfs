package main

import (
	"context"
	"errors"
	"path"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// At the command: `sw-block ops chunk
// named-start-from --name N --image IMG` starts the named volume N from the
// published image IMG, against the store alone (no master call). The image is
// named by its NAME; the answer prints the image's id and the new volume's
// own id, generation 1, Detached, with the image's geometry. A source that
// is not Published is refused and nothing is written. A rerun answers EXISTS
// (exit 0); a name held by another birth answers CONFLICT (non-zero). The
// command takes no geometry. The started volume's delete removes only what
// is under its own id: the image still reads.
func TestNamedStartFromAtTheCommand(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	master, calls := countMaster(t)
	ctx := context.Background()
	const size = "268435456"
	code, a, out := namedCmd(t, master, "named-create", "--name", "img", "--size-bytes", size)
	if code != 0 || a.Outcome != "CREATED" {
		t.Fatalf("create: %d %s", code, out)
	}
	imageID := a.ID
	cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	absent := func(name string) {
		t.Helper()
		if _, _, err := cat.OpenNamed(ctx, name); !errors.Is(err, layout.ErrHeadAbsent) {
			t.Fatalf("a record is at %q: %v; want none", name, err)
		}
	}
	// The source is Detached: not an image.
	if code, _, out = namedCmd(t, master, "named-start-from", "--name", "w", "--image", "img"); code == 0 || !strings.Contains(out, "published image") {
		t.Fatalf("a start from a Detached volume: %d %s; want a refusal: only from a published image", code, out)
	}
	absent("w")
	// The volume gets an image (a segment and a root under its id, and the
	// record naming the root), as a holder's last cut and detach leave it.
	ref, born, err := cat.OpenNamed(ctx, "img")
	if err != nil {
		t.Fatal(err)
	}
	st, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	chunk := layout.NameChunk(3, []byte("a chunk of the image"))
	chunk.SessionGen = 2
	root, segs, err := layout.BuildAt(map[uint64]layout.Ref{3: {Owner: ref.ID.String(), OwnerID: ref.ID, Chunk: chunk}}, 2)
	if err != nil {
		t.Fatal(err)
	}
	rn, rb, err := layout.NameRootAt(root, 2)
	if err != nil {
		t.Fatal(err)
	}
	imageObjects := []string{rn.Path()}
	for n, b := range segs {
		imageObjects = append(imageObjects, n.Path())
		if err := layout.WriteObjectOnce(ctx, st, n.Path(), b, "s-2", nil); err != nil {
			t.Fatalf("fixture: the image's segment: %v", err)
		}
	}
	if err := layout.WriteObjectOnce(ctx, st, rn.Path(), rb, "s-2", nil); err != nil {
		t.Fatalf("fixture: the image's root: %v", err)
	}
	next := born
	next.Current, next.Position, next.Gen = &rn, 7, born.Gen+1
	if err := st.UpdateHead(ctx, born.Gen, next, layout.CauseCommit); err != nil {
		t.Fatalf("fixture: the record with an image: %v", err)
	}
	if code, a, out = namedCmd(t, master, "named-publish", "--name", "img", "--at", imageID+",2"); code != 0 || a.Outcome != "PUBLISHED" {
		t.Fatalf("publish: %d %s", code, out)
	}
	imageGen := a.Gen
	imageStill := func(what string) {
		t.Helper()
		_, h, err := cat.OpenNamed(ctx, "img")
		if err != nil || h.State != layout.StatePublished || h.Gen != imageGen {
			t.Fatalf("%s: the image's record: state %q generation %d (%v); want Published at generation %d", what, h.State, h.Gen, err, imageGen)
		}
		for _, rel := range imageObjects {
			if _, found, err := st.Fetch(ctx, path.Join(defaultChunkPathCLI, ref.Dir(), rel)); err != nil || !found {
				t.Fatalf("%s: the image's object %s: found %t %v", what, rel, found, err)
			}
		}
	}
	// The command takes no geometry, and needs its image.
	for what, args := range map[string][]string{
		"a geometry":            {"--name", "z", "--image", "img", "--size-bytes", size},
		"no image":              {"--name", "z"},
		"an image of no volume": {"--name", "z", "--image", "nobody"},
	} {
		if code, _, out := namedCmd(t, master, "named-start-from", args...); code == 0 {
			t.Fatalf("a start with %s: exit 0: %s", what, out)
		}
		absent("z")
	}
	code, a, out = namedCmd(t, master, "named-start-from", "--name", "w", "--image", "img")
	if code != 0 || a.Outcome != "CREATED" || a.ID == imageID || a.ID == "" || a.ImageID != imageID || a.State != layout.StateDetached || a.Gen != 1 || a.SizeBytes != 268435456 || a.ChunkBytes != 4<<20 {
		t.Fatalf("the start: %d %s; want CREATED: a new id, the image's id %s, Detached at generation 1, the image's geometry", code, out, imageID)
	}
	startedID := a.ID
	imageStill("after the start")
	// A rerun: EXISTS, the same volume, exit 0.
	if code, a, out = namedCmd(t, master, "named-start-from", "--name", "w", "--image", "img"); code != 0 || a.Outcome != "EXISTS" || a.ID != startedID || a.ImageID != imageID || a.Note == "" {
		t.Fatalf("the rerun: %d %s; want EXISTS of the same volume, with its note", code, out)
	}
	// Another birth at the name: CONFLICT, both ways.
	if code, _, out = namedCmd(t, master, "named-create", "--name", "w", "--size-bytes", size); code == 0 || !strings.Contains(out, "CONFLICT") {
		t.Fatalf("a plain create at the started volume's name: %d %s; want CONFLICT", code, out)
	}
	if code, _, out = namedCmd(t, master, "named-create", "--name", "plain", "--size-bytes", size); code != 0 {
		t.Fatalf("create: %d %s", code, out)
	}
	if code, _, out = namedCmd(t, master, "named-start-from", "--name", "plain", "--image", "img"); code == 0 || !strings.Contains(out, "CONFLICT") || !strings.Contains(out, "nothing written at the name") {
		t.Fatalf("a start at a plain volume's name: %d %s; want CONFLICT, nothing written at the name", code, out)
	}
	// The started volume reads the image's manifest from its own root.
	w, wh, err := cat.OpenNamed(ctx, "w")
	if err != nil {
		t.Fatal(err)
	}
	ws, _ := cat.Store(w)
	rd, err := layout.NewNamedReader(path.Join(defaultChunkPathCLI, layout.NamedObjectsDir), w.ID, ws.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	var got []layout.Ref
	if err := rd.EachRef(ctx, *wh.Current, layout.AllShards, func(_ uint64, r layout.Ref) bool { got = append(got, r); return true }); err != nil {
		t.Fatalf("reading the started volume's manifest: %v", err)
	}
	if len(got) != 1 || got[0].OwnerID != ref.ID || got[0].Chunk != chunk {
		t.Fatalf("the started volume's manifest: %+v; want the image's one reference, to the chunk under the image's id", got)
	}
	// Its delete removes what is under ITS id; the image still reads.
	if code, a, out = namedCmd(t, master, "named-delete", "--name", "w", "--at", startedID+",1"); code != 0 || a.Outcome != "DELETED" {
		t.Fatalf("delete of the started volume: %d %s", code, out)
	}
	if _, found, err := ws.Fetch(ctx, path.Join(defaultChunkPathCLI, w.Dir(), wh.Current.Path())); err != nil || found {
		t.Fatalf("the deleted volume's root: found %t %v; want removed", found, err)
	}
	imageStill("after the started volume's delete")
	if n := calls.Load(); n != 0 {
		t.Fatalf("the named start reached the master %d times", n)
	}
}
