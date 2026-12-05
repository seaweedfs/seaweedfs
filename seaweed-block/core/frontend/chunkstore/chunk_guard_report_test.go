package chunkstore

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// ChunkGuard reports what changeMeta sends: a store over a filer that cannot
// carry the chunk condition reports the guard off even when it was set on.
func TestChunkGuardReportsOnlyAConditionTheFilerCanCarry(t *testing.T) {
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		filer Filer
		want  bool
	}{
		{"a filer that carries it", newFakeFiler(), true},
		{"a client wrapper that cannot send it", hidesChunkCondition{newFakeFiler()}, false},
	} {
		st, err := NewLayoutStore(tc.filer, newFakeBlobs(), "/blocks/v1", id)
		if err != nil {
			t.Fatal(err)
		}
		st.SetChunkGuard(true)
		if got := st.ChunkGuard(); got != tc.want {
			t.Fatalf("%s: ChunkGuard()=%v after SetChunkGuard(true), want %v", tc.name, got, tc.want)
		}
	}
}

// A probe that fails leaves the guard off even after an earlier probe of the
// same catalog turned it on.
func TestAFailedChunkGuardProbeLeavesTheGuardOff(t *testing.T) {
	f := newFakeFiler()
	cat, err := NewBCatalog(f, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	cat.ProbeChunkGuard(context.Background())
	if got := cat.MetadataGuard(); got != MetadataGuardChunks {
		t.Fatalf("first probe: guard %q, want %q", got, MetadataGuardChunks)
	}
	f.failCreate = func(string) error { return errors.New("transport: lost answer") }
	cat.ProbeChunkGuard(context.Background())
	if got := cat.MetadataGuard(); got != MetadataGuardReread {
		t.Fatalf("failed probe: guard %q, want %q", got, MetadataGuardReread)
	}
}
