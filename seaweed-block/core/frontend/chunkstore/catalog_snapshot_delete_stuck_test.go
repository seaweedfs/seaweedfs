package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// pageLookupFiler runs before, then answers with fault (when set), on a
// lookup of one list page; every other call reaches the in-memory filer.
type pageLookupFiler struct {
	*MemFiler
	page   string
	before func()
	fault  error
	hits   int
}

func (f *pageLookupFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if name == f.page {
		f.hits++
		if f.before != nil {
			f.before()
			f.before = nil
		}
		if f.fault != nil {
			return nil, f.fault
		}
	}
	return f.MemFiler.LookupEntry(ctx, dir, name)
}

// stuckIntentFixture publishes a snapshot delete intent for s, as an
// interrupted delete leaves it, and admits a delete of a second snapshot t
// behind it. The intent stays in HEAD's list slot: nothing consumes it.
func stuckIntentFixture(t *testing.T) (*BCatalog, VolumeRef, *LayoutStore, SnapshotOperation, layout.Head) {
	t.Helper()
	ctx := context.Background()
	cat, volume, st, _ := cleanFixture(t)
	h, found, err := st.ReadHead(ctx)
	if err != nil || !found {
		t.Fatalf("fixture HEAD: %v %v", found, err)
	}
	// Test fixture only: a second snapshot of the same image, then the
	// holder's first v1.1 publication stamps both generations.
	h.Snapshots["t"] = h.Snapshots["s"]
	stamped, _, err := h.StampSnapshotGenerations()
	if err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateHead(ctx, h.Gen, stamped, layout.CauseSnapshotUnchanged); err != nil {
		t.Fatal(err)
	}
	h, _, err = st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first, err := st.AdmitSnapshotDeleteOperation(ctx, "delete-s", "s", func(context.Context) (uint64, error) { return h.Snapshots["s"].Gen, nil })
	if err != nil {
		t.Fatal(err)
	}
	if done, err := cat.RunSnapshotDeleteOperation(ctx, volume, first, nil); err != nil || done.State != "succeeded" {
		t.Fatalf("first delete: %+v %v", done, err)
	}
	h, _, err = st.ReadHead(ctx)
	if err != nil || h.List == nil || h.List.Kind != layout.ListSnapshotDeleteIntent {
		t.Fatalf("first delete left no intent in HEAD: %+v %v", h.List, err)
	}
	op, err := st.AdmitSnapshotDeleteOperation(ctx, "delete-t", "t", func(context.Context) (uint64, error) { return h.Snapshots["t"].Gen, nil })
	if err != nil {
		t.Fatal(err)
	}
	return cat, volume, st, op, h
}

func intentPage(t *testing.T, st *LayoutStore, h layout.Head) (string, string) {
	t.Helper()
	rel, err := h.List.Ref.Path()
	if err != nil {
		t.Fatal(err)
	}
	dir, name, err := st.object(rel)
	if err != nil {
		t.Fatal(err)
	}
	return dir, name
}

// OBS T7 (rule O5): HEAD's list slot holds a published delete intent whose
// page the filer no longer has (IntentRepair r0's stuck state). Retrying
// cannot leave that state, so a snapshot delete answers a code of its own,
// not retryable, naming the intent. A page that is present, or a page read
// that fails without the filer's not-found answer, is not that proof: the
// delete stays layout_busy. Nor is a page that cleaning removed after HEAD
// moved past it. No answer changes HEAD.
func TestSnapshotDeleteBehindAnIntentWithoutItsPageIsTypedStuck(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, cat *BCatalog, st *LayoutStore, h layout.Head)
		stuck bool
		moved bool
	}{
		{"page deleted", func(t *testing.T, cat *BCatalog, st *LayoutStore, h layout.Head) {
			dir, name := intentPage(t, st, h)
			if err := cat.f.DeleteEntry(context.Background(), dir, name, nil); err != nil {
				t.Fatal(err)
			}
		}, true, false},
		{"page present, cleaning pending", func(*testing.T, *BCatalog, *LayoutStore, layout.Head) {}, false, false},
		{"page read times out", func(t *testing.T, cat *BCatalog, st *LayoutStore, h layout.Head) {
			_, name := intentPage(t, st, h)
			cat.f = &pageLookupFiler{MemFiler: cat.f.(*MemFiler), page: name, fault: fmt.Errorf("lookup: %w", context.DeadlineExceeded)}
		}, false, false},
		{"page cleaned after HEAD moved past it", func(t *testing.T, cat *BCatalog, st *LayoutStore, h layout.Head) {
			dir, name := intentPage(t, st, h)
			mem := cat.f.(*MemFiler)
			// Between the delete's HEAD read and its page read, the intent
			// finishes (HEAD's list slot empties) and cleaning removes the page.
			cat.f = &pageLookupFiler{MemFiler: mem, page: name, before: func() {
				done := h
				done.List = nil
				if err := st.UpdateHead(context.Background(), h.Gen, done, layout.CauseSnapshotUnchanged); err != nil {
					t.Error(err)
				}
				if err := mem.DeleteEntry(context.Background(), dir, name, nil); err != nil {
					t.Error(err)
				}
			}}
		}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cat, volume, st, op, before := stuckIntentFixture(t)
			tc.setup(t, cat, st, before)
			_, err := cat.RunSnapshotDeleteOperation(ctx, volume, op, nil)
			if f, ok := cat.f.(*pageLookupFiler); ok && f.hits == 0 {
				t.Fatal("the delete never read the intent's page")
			}
			var ce *CatalogError
			typed := errors.As(err, &ce) && ce.Code == "delete_intent_stuck"
			if tc.stuck {
				intent := fmt.Sprintf("s@%d", before.List.Target.Gen)
				if !typed || ce.Retryable || errors.Is(err, layout.ErrBusy) || !strings.Contains(ce.Message, intent) || !strings.Contains(ce.Message, "known issue") || !strings.Contains(ce.Message, "take no destructive step") {
					t.Fatalf("answer %v; want delete_intent_stuck, not retryable, naming intent %s and the known issue, advising no destructive step", err, intent)
				}
			} else if typed || !errors.Is(err, layout.ErrBusy) {
				t.Fatalf("answer %v; want layout_busy", err)
			}
			now, err := cat.Store(volume)
			if err != nil {
				t.Fatal(err)
			}
			after, _, readErr := now.ReadHead(ctx)
			if tc.moved {
				return // HEAD moved by the intent's own completion, not by this answer
			}
			if readErr != nil || !reflect.DeepEqual(after, before) {
				t.Fatalf("the answer changed HEAD: before=%+v after=%+v err=%v", before, after, readErr)
			}
		})
	}
}
