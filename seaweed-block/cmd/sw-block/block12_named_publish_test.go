package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// At the command: `sw-block ops chunk named-publish
// --name N --at <id>,<generation>` publishes the named volume N at that exact
// version, against the store alone (the master is never called). Its answer
// is the Published record (id, generation, state). A rerun answers the same
// and writes nothing. A refusal is a non-zero exit that shows what the
// record is, and writes nothing.
func TestNamedPublishAtTheCommand(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	master, calls := countMaster(t)
	ctx := context.Background()
	code, a, out := namedCmd(t, master, "named-create", "--name", "n", "--size-bytes", "268435456")
	if code != 0 || a.Outcome != "CREATED" {
		t.Fatalf("create: %d %s", code, out)
	}
	id := a.ID
	cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	rec := func() layout.Head {
		_, h, err := cat.OpenNamed(ctx, "n")
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	shows := func(out string, h layout.Head) bool {
		return strings.Contains(out, "id "+id) && strings.Contains(out, "generation "+itoa(h.Gen)) && strings.Contains(out, "nothing written")
	}
	// A born record: no cut yet, nothing to publish.
	if code, _, out = namedCmd(t, master, "named-publish", "--name", "n", "--at", id+",1"); code == 0 || !strings.Contains(out, "nothing to publish") || !shows(out, rec()) {
		t.Fatalf("publish of a born record: %d %s; want a refusal (nothing to publish) that shows the record", code, out)
	}
	if h := rec(); h.Gen != 1 || h.State != layout.StateDetached {
		t.Fatalf("a refused publish changed the record: generation %d state %q", h.Gen, h.State)
	}
	// The volume gets an image and is Detached again (as a holder's last
	// cut and detach leave it): written here straight into the record.
	ref, born, err := cat.OpenNamed(ctx, "n")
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
	det := rec()
	for what, args := range map[string][]string{
		"no version":            {"named-publish", "--name", "n"},
		"an older generation":   {"named-publish", "--name", "n", "--at", id + ",1"},
		"another volume's id":   {"named-publish", "--name", "n", "--at", "00112233445566778899aabbccddeeff,2"},
		"a name with no volume": {"named-publish", "--name", "nobody", "--at", id + ",2"},
	} {
		code, _, out := namedCmd(t, master, args[0], args[1:]...)
		if code == 0 {
			t.Fatalf("publish with %s: exit 0: %s", what, out)
		}
		if what != "a name with no volume" && !shows(out, det) {
			t.Fatalf("publish with %s: %s; want a refusal that shows the record's id and generation and says nothing was written", what, out)
		}
		if h := rec(); h.Gen != det.Gen || h.State != layout.StateDetached {
			t.Fatalf("publish with %s changed the record: generation %d state %q", what, h.Gen, h.State)
		}
	}
	if _, _, err := cat.OpenNamed(ctx, "nobody"); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatalf("a publish of a name with no volume left something at the name: %v", err)
	}
	code, a, out = namedCmd(t, master, "named-publish", "--name", "n", "--at", id+","+itoa(det.Gen))
	if code != 0 || a.Outcome != "PUBLISHED" || a.ID != id || a.State != layout.StatePublished || a.Gen != det.Gen+1 || a.SizeBytes != 268435456 {
		t.Fatalf("publish: %d %s; want PUBLISHED of (id, %d)", code, out, det.Gen+1)
	}
	if h := rec(); h.State != layout.StatePublished || h.Gen != det.Gen+1 || h.Current == nil || *h.Current != image || h.Holder != "" {
		t.Fatalf("the record after the publish: state %q generation %d image %v holder %q", h.State, h.Gen, h.Current, h.Holder)
	}
	// The rerun: the same answer, no write.
	if code, a, out = namedCmd(t, master, "named-publish", "--name", "n", "--at", id+","+itoa(det.Gen)); code != 0 || a.Outcome != "PUBLISHED" || a.Gen != det.Gen+1 {
		t.Fatalf("the rerun: %d %s; want the same PUBLISHED answer", code, out)
	}
	if h := rec(); h.Gen != det.Gen+1 {
		t.Fatalf("the rerun wrote the record: generation %d", h.Gen)
	}
	// An image is not deleted.
	if code, _, out = namedCmd(t, master, "named-delete", "--name", "n", "--at", id+","+itoa(det.Gen+1)); code == 0 || !strings.Contains(out, "published image") {
		t.Fatalf("delete of the image: %d %s; want a refusal: a published image is not deleted", code, out)
	}
	if h := rec(); h.State != layout.StatePublished || h.Gen != det.Gen+1 {
		t.Fatalf("the image after the refused delete: state %q generation %d", h.State, h.Gen)
	}
	if n := calls.Load(); n != 0 {
		t.Fatalf("the named publish reached the master %d times", n)
	}
}
