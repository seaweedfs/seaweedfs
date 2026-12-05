package layout

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

// staleUpdateBeforeAdoption is the store as the second run of a snapshot
// delete sees it when the first run's stalled page update lands between the
// second run's read of one page (rel) and its adoption: the page then
// carries the first run's writer tag, and its data is whatever the update
// left. This is a consequence-level projection of that update: it edits the
// tag and decides what a later read of the page returns (mode). The backend
// mechanism itself, a tag-conditional whole-entry update writing a deleted
// object's chunk reference over a re-created one, is exercised on the real
// store in package chunkstore: refused with the filer's chunk condition
// (TestAStaleMetadataChangeDoesNotOverwriteARecreatedObject), and landing
// without it (TestWithoutTheChunkGuardAStaleMetadataChangeOverwritesARecreatedObject).
type staleUpdateBeforeAdoption struct {
	*chainStore
	rel      string
	staleTag string
	mode     string // "freed": the read fails; "wrong": it returns other bytes; "deadline": the caller's deadline ends the read; "valid": the bytes are intact
	wrong    []byte
	landed   bool
}

func (s *staleUpdateBeforeAdoption) Stat(ctx context.Context, rel string) (ObjectMeta, bool, error) {
	if rel == s.rel && !s.landed {
		s.landed = true
		if o, ok := s.objs[s.full(rel)]; ok {
			o.meta.Session = s.staleTag
		}
	}
	return s.chainStore.Stat(ctx, rel)
}

func (s *staleUpdateBeforeAdoption) ReadListPage(ctx context.Context, ref ListRef) ([]byte, bool, error) {
	if rel, _ := ref.Path(); s.landed && rel == s.rel {
		switch s.mode {
		case "freed":
			return nil, false, errors.New("the page's data was freed")
		case "wrong":
			return append([]byte(nil), s.wrong...), true, nil
		case "deadline":
			return nil, false, fmt.Errorf("lookup: %w", context.DeadlineExceeded)
		}
	}
	return s.chainStore.ReadListPage(ctx, ref)
}

// rerunFixture stages a snapshot delete's intent at the first base, lets a
// cleaning pass delete the unlinked pages, and stages them again at the new
// base: the second run. With twoPages the intent has two pages and the
// stale update hits the later one, the second page the chain visits.
func rerunFixture(t *testing.T, twoPages bool) (s *chainStore, c ListCursor, hit ListRef, other []byte, firstBase, secondBase uint64) {
	t.Helper()
	ctx := context.Background()
	s, c, p := deleteIntentFixture(t)
	firstBase = s.h.Gen
	pages := []ListPage{p}
	if twoPages {
		tail := p
		tail.Entries = p.Entries[1:]
		tailRef, err := tail.Ref()
		if err != nil {
			t.Fatal(err)
		}
		head := p
		head.Entries = p.Entries[:1]
		head.Pages = 2
		head.Next = &tailRef
		headRef, err := head.Ref()
		if err != nil {
			t.Fatal(err)
		}
		pages = []ListPage{tail, head}
		c.Ref = headRef
	}
	stage := func(base uint64) {
		for _, pg := range pages {
			if _, err := StageSnapshotDeletePage(ctx, s, base, pg); err != nil {
				t.Fatal(err)
			}
		}
	}
	stage(firstBase)
	s.h.Gen = firstBase + 2 // a cleaning pass
	for _, pg := range pages {
		ref, _ := pg.Ref()
		rel, _ := ref.Path()
		delete(s.objs, s.full(rel))
	}
	secondBase = s.h.Gen
	stage(secondBase)
	hit, _ = pages[0].Ref() // the only page, or the tail: the later page visited
	for _, pg := range pages {
		if ref, _ := pg.Ref(); ref != hit {
			other, _, _ = s.ReadListPage(ctx, ref)
		}
	}
	if other == nil {
		other = []byte(`{"pages":1,"entries":["not this page"]}`)
	}
	return s, c, hit, other, firstBase, secondBase
}

// The second run of a snapshot delete must not publish an intent whose page
// lost its data, or holds other bytes, after a stalled update from the first
// run landed between the second run's read of the page and its adoption.
// The refusal comes after the adoption (the page carries this run's tag), is
// a precondition, and writes nothing to HEAD: the snapshot stays. The same
// schedule with the page's bytes intact publishes.
func TestASnapshotDeleteIsNotPublishedOverAPageWhoseDataWasFreed(t *testing.T) {
	for _, tc := range []struct {
		name     string
		mode     string
		twoPages bool
		publish  bool
		cause    error
	}{
		{"freed, one page", "freed", false, false, nil},
		{"other bytes, one page", "wrong", false, false, nil},
		{"freed, the later of two pages", "freed", true, false, nil},
		{"other bytes, the later of two pages", "wrong", true, false, nil},
		{"the caller's deadline ends the re-read", "deadline", false, false, context.DeadlineExceeded},
		{"intact bytes after the stale tag, one page", "valid", false, true, nil},
		{"intact bytes after the stale tag, two pages", "valid", true, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s, c, hit, other, firstBase, secondBase := rerunFixture(t, tc.twoPages)
			rel, err := hit.Path()
			if err != nil {
				t.Fatal(err)
			}
			st := &staleUpdateBeforeAdoption{chainStore: s, rel: rel, staleTag: deleteIntentWriter(firstBase, hit), mode: tc.mode, wrong: other}
			updates := s.updates
			_, publishErr := RunDeleteSnapshotWithIntent(ctx, st, secondBase, c)
			if !st.landed {
				t.Fatal("fixture: the stale update never landed (the adoption did not Stat the page)")
			}
			if tc.publish {
				if publishErr != nil || s.h.List == nil {
					t.Fatalf("an intact page after the stale tag did not publish: %v, list %+v", publishErr, s.h.List)
				}
				if _, kept := s.h.Snapshots["daily"]; kept {
					t.Fatal("published, but the snapshot is still named")
				}
				return
			}
			if !errors.Is(publishErr, ErrPrecondition) {
				t.Fatalf("publishing over a page whose data changed answered %v, want ErrPrecondition", publishErr)
			}
			if tc.cause != nil && !errors.Is(publishErr, tc.cause) {
				t.Fatalf("the refusal dropped the re-read's cause: %v, want it to keep %v", publishErr, tc.cause)
			}
			if s.h.List != nil || s.updates != updates {
				t.Fatalf("the refusal wrote HEAD: list %+v, %d update(s)", s.h.List, s.updates-updates)
			}
			if snap, kept := s.h.Snapshots["daily"]; !kept || snap.Gen != 4 {
				t.Fatalf("the refusal did not keep the snapshot: %+v (kept %v)", snap, kept)
			}
			if meta, found, _ := s.Stat(ctx, rel); !found || meta.Session != deleteIntentWriter(secondBase, hit) {
				t.Fatalf("the refusal came before the adoption: the page's tag is %+v, want this run's %q", meta, deleteIntentWriter(secondBase, hit))
			}
		})
	}
}
