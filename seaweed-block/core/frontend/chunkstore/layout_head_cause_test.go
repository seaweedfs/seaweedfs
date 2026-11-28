package chunkstore

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// The store writes a HEAD only as a census row: an update under a cause
// outside the census, a first HEAD not written as "create" and a tombstone
// not written as "tombstone" are refused, and none of them reaches the filer.
func TestLayoutStoreWritesAHeadOnlyAsACensusRow(t *testing.T) {
	s, f, _ := layoutStoreFixture(t)
	ctx := context.Background()
	h := layout.Unclaimed(s.id, nil)
	if err := s.CreateHead(ctx, h, layout.CauseCommit); err == nil {
		t.Fatal("a first HEAD written as commit was accepted")
	}
	if _, found, _ := s.ReadHead(ctx); found {
		t.Fatal("the refused create wrote a HEAD")
	}
	if err := s.CreateHead(ctx, h, layout.CauseCreate); err != nil {
		t.Fatal(err)
	}
	cur, _, err := s.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	writes := len(f.entries)
	next := cur
	if err := s.UpdateHead(ctx, cur.Gen, next, layout.HeadWriteCause("made-up")); err == nil {
		t.Fatal("an update under a cause outside the census was accepted")
	}
	if got, _, _ := s.ReadHead(ctx); got.Gen != cur.Gen || len(f.entries) != writes {
		t.Fatalf("the refused update wrote: gen %d -> %d", cur.Gen, got.Gen)
	}
	tomb := layout.Head{VolumeID: s.id, Activity: layout.Activity{Kind: layout.ActIdle}, State: layout.StateDeleted}
	if err := s.CreateDeletedHead(ctx, tomb, layout.CauseDependentRelease); err == nil {
		t.Fatal("a tombstone written as dependent-release was accepted")
	}
}
