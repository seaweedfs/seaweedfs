package chunkstore

import (
	"path"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A named record on the canonical empty root carries the encoded empty
// root's size (9 bytes); the first cut by change over it records the exact
// encoded size of what it names: its root and its segments, as stored.
func TestFirstCutOverTheBirthSizeIsExact(t *testing.T) {
	manifestSizesTestOverride = func() bool { return true }
	t.Cleanup(func() { manifestSizesTestOverride = nil })
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := cat.ReadHead(ctx, v)
	if err != nil {
		t.Fatal(err)
	}
	birth, err := layout.NamedBirth(h.VolumeID, layout.Geometry{SizeBytes: 2 * layout.ShardSize * 4096, BlockSize: 4096, ChunkBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	// The held record, on the birth's image and size.
	next := h
	next.Current, next.CurrentBytes, next.Version = birth.Current, birth.CurrentBytes, layout.HeadVersion1
	if err := s.UpdateHead(ctx, h.Gen, next, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	a := namedPut(t, ctx, r, 1, "a")
	b := namedPut(t, ctx, r, layout.ShardSize+2, "b") // a second shard
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &a, layout.ShardSize + 2: &b}); err != nil {
		t.Fatal(err)
	}
	after, _, err := cat.ReadHead(ctx, v)
	if err != nil {
		t.Fatal(err)
	}
	fetch := func(rel string) []byte {
		t.Helper()
		data, ok, err := s.Fetch(ctx, path.Join("/blocks", v.Dir(), rel))
		if err != nil || !ok {
			t.Fatalf("fetch %s: %t %v", rel, ok, err)
		}
		return data
	}
	rb := fetch(after.Current.Path())
	want := uint64(len(rb))
	root, err := layout.DecodeRoot(rb)
	if err != nil {
		t.Fatal(err)
	}
	if len(root.Segments) != 2 {
		t.Fatalf("root names %d segments; want 2", len(root.Segments))
	}
	for _, sn := range root.Segments {
		want += uint64(len(fetch(sn.Path())))
	}
	if after.CurrentBytes == nil || *after.CurrentBytes != want {
		t.Fatalf("size after the first cut %v; want the stored encoded size %d", after.CurrentBytes, want)
	}
}
