package durable

import (
	"bytes"
	"context"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// What the named create writes is
// stored bytes of every named volume. A named record is BORN AT VERSION 1, and
// a start WITHOUT the master then runs the v1.1 state format on its local
// store (the store marked). A volume born by the create, claimed with no
// master, written and restarted: both still hold, and the data reads back.
func TestBlock12ANamedVolumeBornByTheCreateRunsTheV11FormatWithNoMaster(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	b := &kzLayoutBlobs{b: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(f, b, "/open-at")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096})
	if err != nil || res.Outcome != chunkstore.NamedCreated {
		t.Fatalf("create: %+v %v", res, err)
	}
	ref := res.Ref
	born, _, err := cat.ReadHead(ctx, ref)
	if err != nil || born.Version != layout.HeadVersion1 || born.State != layout.StateDetached || born.Gen != 1 {
		t.Fatalf("the born record: version %d state %q gen %d, %v; want version 1, Detached, generation 1", born.Version, born.State, born.Gen, err)
	}
	at := layout.At{VolumeID: ref.ID, Gen: born.Gen}
	check := func(p *DurableProvider, when string) {
		t.Helper()
		ws := p.volumes["v1"].storage.(*storage.WALStore)
		if marked, _ := ws.ChunkStateMarker(); !marked {
			t.Fatalf("%s: the local store is not marked: it does not run the v1.1 state format", when)
		}
		h, _, err := cat.ReadHead(ctx, ref)
		if err != nil || h.Version != layout.HeadVersion1 {
			t.Fatalf("%s: the record's version is %d (%v), want 1", when, h.Version, err)
		}
	}
	var out syncBuffer
	prior := log.Writer()
	log.SetOutput(&out)
	t.Cleanup(func() { log.SetOutput(prior) })
	root := t.TempDir()
	data := bytes.Repeat([]byte{0x5a}, 4096)
	p := openAtProvider(t, root, cat, ref, "srv-a", noMaster) // no master: no line, no level handed over
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := p.OpenAt(ctx, "v1", at); err != nil {
		t.Fatalf("the first open, at the born record's generation: %v", err)
	}
	if _, err := p.Backend("v1").Write(ctx, 0, data); err != nil {
		t.Fatal(err)
	}
	if err := p.Backend("v1").Sync(ctx); err != nil {
		t.Fatal(err)
	}
	check(p, "after the first open and a write")
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	q := openAtProvider(t, root, cat, ref, "srv-a", noMaster)
	if _, err := q.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := q.OpenAt(ctx, "v1", at); err != nil { // rule 4 first: the record names this host and copy
		t.Fatalf("the restart: %v", err)
	}
	got := make([]byte, 4096)
	if _, err := q.Backend("v1").Read(ctx, 0, got); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("the restart reads the written block: %v", err)
	}
	check(q, "after the restart")
	// Level 0 is this volume's normal state: no line warns of it, at the first
	// open or at the restart.
	if strings.Contains(out.String(), "format_level_behind_volume") {
		t.Fatalf("a named volume's start warns of its format level:\n%s", out.String())
	}
}
