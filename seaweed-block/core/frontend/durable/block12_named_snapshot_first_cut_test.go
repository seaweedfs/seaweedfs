package durable

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// The real sequence, through the provider, with no injected position: a
// volume BORN BY THE CREATE (its current root is the codec's empty root),
// claimed with no master; ONE guest write, acknowledged (synced); a SNAPSHOT
// BEFORE THE FIRST CUT. The snapshot cuts first: it names a session-named
// root, which is also the record's current root, and a COLD read of the
// snapshot's image holds the acknowledged block. A snapshot never names an
// image older than its request, shown here with a real guest write.
func TestBlock12ASnapshotBeforeTheFirstCutOnABornVolumeHoldsTheAcknowledgedWrite(t *testing.T) {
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
	if err != nil || born.Current == nil || *born.Current != layout.EmptyRoot || born.Position != 0 {
		t.Fatalf("the born record: current %v position %d (%v); want the empty root at position 0", born.Current, born.Position, err)
	}
	p := openAtProvider(t, t.TempDir(), cat, ref, "srv-a", noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := p.OpenAt(ctx, "v1", layout.At{VolumeID: ref.ID, Gen: born.Gen}); err != nil {
		t.Fatalf("the claim of the born record: %v", err)
	}
	data := bytes.Repeat([]byte{0x5a}, 4096)
	if _, err := p.Backend("v1").Write(ctx, 0, data); err != nil {
		t.Fatal(err)
	}
	if err := p.Backend("v1").Sync(ctx); err != nil { // the acknowledgement
		t.Fatal(err)
	}
	if h, _, _ := cat.ReadHead(ctx, ref); h.Current == nil || *h.Current != layout.EmptyRoot || h.Position != 0 {
		t.Fatalf("before the snapshot the record already moved (current %v, position %d): this is not a snapshot before the first cut", h.Current, h.Position)
	}
	h, err := p.SnapshotVolume(ctx, "v1", "s", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassSemantic})
	if err != nil {
		t.Fatalf("the snapshot before the first cut: %v", err)
	}
	s, ok := h.Snapshots["s"]
	if !ok || s.Root == layout.EmptyRoot || s.Root.SessionGen == 0 {
		t.Fatalf("the snapshot names %s (session generation %d); want a session-named root, not the born volume's empty root", s.Root, s.Root.SessionGen)
	}
	if h.Current == nil || *h.Current != s.Root || h.Position == 0 {
		t.Fatalf("the record after the snapshot: current %v, position %d; want the snapshot's root %s past position 0", h.Current, h.Position, s.Root)
	}
	st, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	rd, err := layout.NewNamedReader("/open-at/"+layout.NamedObjectsDir, ref.ID, st.Fetch) // cold: nothing of the holder's
	if err != nil {
		t.Fatal(err)
	}
	chunks, holds := 0, false
	var readErr error
	if err := rd.EachRef(ctx, s.Root, layout.AllShards, func(i uint64, r layout.Ref) bool {
		chunks++
		c, e := rd.ReadRef(ctx, r)
		if e != nil {
			readErr = e
			return false
		}
		if i == 0 && len(c) >= len(data) && bytes.Equal(c[:len(data)], data) {
			holds = true
		}
		return true
	}); err != nil || readErr != nil {
		t.Fatalf("the cold read of the snapshot's image: %v %v", err, readErr)
	}
	if chunks != 1 || !holds {
		t.Fatalf("the snapshot's image names %d chunks and holds the acknowledged block: %t; want 1 and true", chunks, holds)
	}
}
