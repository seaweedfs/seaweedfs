package chunkstore

import (
	"context"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// callCountingFiler counts every filer write CALL, accepted or not: an
// exclusive create that finds the entry, or an update that fails its
// precondition, is still a call.
type callCountingFiler struct {
	Filer
	mu    sync.Mutex
	calls int
}

func (f *callCountingFiler) n() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *callCountingFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, excl bool) error {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	return f.Filer.CreateEntry(ctx, dir, e, excl)
}

func (f *callCountingFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	return f.Filer.UpdateEntry(ctx, dir, e, expected)
}

func (f *callCountingFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	return f.Filer.DeleteEntry(ctx, dir, name, expected)
}

// causeStore is a layout store on a fresh directory (no HEAD) over a filer
// that counts write calls.
func causeStore(t *testing.T) (*LayoutStore, *callCountingFiler) {
	t.Helper()
	f := &callCountingFiler{Filer: newFakeFiler()}
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewLayoutStore(f, newFakeBlobs(), "/blocks/v-"+id.String(), id)
	if err != nil {
		t.Fatal(err)
	}
	return s, f
}

// The store writes a HEAD only as a census row. Each refusal happens before
// any filer call, on a store where the same write with the right cause then
// succeeds (so the refusal is the cause check, not an existing HEAD).
func TestLayoutStoreWritesAHeadOnlyAsACensusRow(t *testing.T) {
	ctx := context.Background()
	refused := func(t *testing.T, f *callCountingFiler, what string, err error, before int) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s was accepted", what)
		}
		if got := f.n(); got != before {
			t.Fatalf("%s made %d filer write call(s) before refusing", what, got-before)
		}
	}
	t.Run("first HEAD", func(t *testing.T) {
		s, f := causeStore(t)
		h := layout.Unclaimed(s.id, nil)
		refused(t, f, "a first HEAD written as commit", s.CreateHead(ctx, h, layout.CauseCommit), 0)
		if _, found, _ := s.ReadHead(ctx); found {
			t.Fatal("the refused create wrote a HEAD")
		}
		if err := s.CreateHead(ctx, h, layout.CauseCreate); err != nil {
			t.Fatalf("control: the same first HEAD written as create: %v", err)
		}
	})
	t.Run("tombstone", func(t *testing.T) {
		s, f := causeStore(t)
		tomb := layout.Head{VolumeID: s.id, Activity: layout.Activity{Kind: layout.ActIdle}, State: layout.StateDeleted}
		refused(t, f, "a tombstone written as dependent-release", s.CreateDeletedHead(ctx, tomb, layout.CauseDependentRelease), 0)
		if _, found, _ := s.ReadHead(ctx); found {
			t.Fatal("the refused tombstone wrote a HEAD")
		}
		if err := s.CreateDeletedHead(ctx, tomb, layout.CauseTombstone); err != nil {
			t.Fatalf("control: the same tombstone written as tombstone: %v", err)
		}
	})
	t.Run("update", func(t *testing.T) {
		s, f := causeStore(t)
		if err := s.CreateHead(ctx, layout.Unclaimed(s.id, nil), layout.CauseCreate); err != nil {
			t.Fatal(err)
		}
		cur, _, err := s.ReadHead(ctx)
		if err != nil {
			t.Fatal(err)
		}
		next := cur
		next.Activity = layout.Activity{Kind: layout.ActIdle}
		before := f.n()
		refused(t, f, "an update under a cause outside the census", s.UpdateHead(ctx, cur.Gen, next, layout.HeadWriteCause("made-up")), before)
		if got, _, _ := s.ReadHead(ctx); got.Gen != cur.Gen {
			t.Fatalf("the refused update moved HEAD: gen %d -> %d", cur.Gen, got.Gen)
		}
		if err := s.UpdateHead(ctx, cur.Gen, next, layout.CauseCommit); err != nil {
			t.Fatalf("control: the same update under a census cause: %v", err)
		}
	})
}
