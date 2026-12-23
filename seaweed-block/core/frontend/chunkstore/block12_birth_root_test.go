package chunkstore

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// The named cleaner on a never-written volume whose record is Detached on
// the canonical empty root deletes nothing and does not fail to read the
// image (no root object exists for it).
func TestCleanNamedOnTheBirthRecordDeletesNothing(t *testing.T) {
	// The record is the one the create persisted, not a patched one.
	ctx := context.Background()
	ff := newFakeFiler()
	cat, err := NewBCatalog(ff, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	v := createNamed(t, ctx, cat, "v", layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4096})
	poolDirs(t, ff, v)
	if h, _, err := cat.ReadHead(ctx, v); err != nil || h.State != layout.StateDetached || h.Current == nil || *h.Current != layout.EmptyRoot {
		t.Fatalf("the created record: %+v %v; want Detached on the canonical empty root", h, err)
	}
	ff.mu.Lock()
	deletes := ff.deletes
	ff.mu.Unlock()
	if _, err := cat.CleanNamed(ctx, v); err != nil {
		t.Fatalf("named clean of the birth record: %v", err)
	}
	ff.mu.Lock()
	deleted := ff.deletes - deletes
	ff.mu.Unlock()
	if deleted != 0 {
		t.Fatalf("named clean of the birth record deleted %d objects; want 0", deleted)
	}
}
