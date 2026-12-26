package chunkstore

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// Item 3 end to end: a named commit that sets a base position to zeros is
// accepted, and a cold reader sees the position gone (it reads as zeros).
func TestNamedCommitDropsAPositionEndToEnd(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	a := namedPut(t, ctx, r, 1, "a")
	b := namedPut(t, ctx, r, 2, "b")
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &a, 2: &b}); err != nil {
		t.Fatal(err)
	}
	if err := namedCommit(ctx, r, 2, map[uint64]*storage.ChunkRef{1: nil}); err != nil {
		t.Fatalf("dropping position 1: %v", err)
	}
	cold, err := NewLayoutRemote(cat, v, namedHolder)
	if err != nil {
		t.Fatal(err)
	}
	h, err := cold.GetHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, still := h.Chunks[1]; still || len(h.Chunks) != 1 {
		t.Fatalf("cold HEAD names %v; want only position 2", h.Chunks)
	}
	readBackAll(t, cat, v, map[uint64]string{2: "b"})
}
