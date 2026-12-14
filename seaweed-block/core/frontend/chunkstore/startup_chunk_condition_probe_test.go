package chunkstore

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// hidesChunkCondition is a Filer wrapper that does not forward
// UpdateEntryIfChunks: to the probe it is a filer without the condition.
type hidesChunkCondition struct{ Filer }

// chunkProbeFails answers every conditional update with err (the HEAD gate,
// an unconditional update, is unaffected): no definite refusal.
type chunkProbeFails struct {
	*fakeFiler
	err error
}

func (f chunkProbeFails) UpdateEntryIfChunks(context.Context, string, *filerpb.Entry, map[string][]byte, []string) error {
	return f.err
}

// The startup probe decides the metadata change guard from the filer's
// answer alone: a filer that refuses a mismatched IF_CHUNKS_EQUAL update turns
// the guard on for every store the catalog opens; a filer that drops the
// condition (or a client that cannot send it) leaves the page re-read as the
// only check. No version string is read.
func TestTheStartupProbeTurnsTheChunkGuardOnOnlyForAFilerThatEnforcesIt(t *testing.T) {
	for _, tc := range []struct {
		name   string
		filer  func() Filer
		guard  string
		storeG bool
	}{
		{"a filer that enforces the condition", func() Filer { return newFakeFiler() }, MetadataGuardChunks, true},
		{"a filer that drops the condition", func() Filer { f := newFakeFiler(); f.ignoreChunkCondition = true; return f }, MetadataGuardReread, false},
		{"a client wrapper that cannot send it", func() Filer { return hidesChunkCondition{newFakeFiler()} }, MetadataGuardReread, false},
		// Enforcement not established: the probe got no definite refusal.
		{"a probe that times out", func() Filer { return chunkProbeFails{newFakeFiler(), context.DeadlineExceeded} }, MetadataGuardReread, false},
		{"a probe whose answer is lost", func() Filer { return chunkProbeFails{newFakeFiler(), errors.New("transport: lost answer")} }, MetadataGuardReread, false},
		{"a probe whose entry vanished", func() Filer { return chunkProbeFails{newFakeFiler(), ErrNotFound} }, MetadataGuardReread, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cat, err := NewBCatalog(tc.filer(), newFakeBlobs(), "/blocks")
			if err != nil {
				t.Fatal(err)
			}
			if err := cat.checkConditionalHead(context.Background()); err != nil {
				t.Fatalf("the conditional HEAD probe failed: %v", err)
			}
			if got := cat.MetadataGuard(); got != tc.guard {
				t.Fatalf("metadata guard %q, want %q", got, tc.guard)
			}
			id, err := layout.NewVolumeID()
			if err != nil {
				t.Fatal(err)
			}
			v := VolumeRef{Name: "v1", ID: id}
			st, err := cat.Store(v)
			if err != nil {
				t.Fatal(err)
			}
			if st.ChunkGuard() != tc.storeG {
				t.Fatalf("a store opened by the catalog has chunk guard %v, want %v", st.ChunkGuard(), tc.storeG)
			}
			// /status/chunk answers the catalog's usage: it names the guard.
			ctx := context.Background()
			if _, err := cat.CreateVolume(ctx, v, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
				t.Fatal(err)
			}
			if u, err := cat.Usage(ctx, v); err != nil || u.MetadataGuard != tc.guard {
				t.Fatalf("usage names guard %q (%v), want %q", u.MetadataGuard, err, tc.guard)
			}
		})
	}
}
