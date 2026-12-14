package chunkstore

import (
	"context"
	"errors"
	"path"
	"sort"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type intentNamespaceProbe struct {
	Filer
	calls int
}

var errIntentCursorInterrupted = errors.New("interrupted intent cursor update")

type intentCursorFault struct {
	Filer
	afterWrite bool
	armed      bool
	deletes    map[string]int
}

func (f *intentCursorFault) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if e.Name == layout.HeadName && f.armed {
		f.armed = false
		if f.afterWrite {
			if err := f.Filer.UpdateEntry(ctx, dir, e, expected); err != nil {
				return err
			}
		}
		return errIntentCursorInterrupted
	}
	return f.Filer.UpdateEntry(ctx, dir, e, expected)
}

func (f *intentCursorFault) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	err := f.Filer.DeleteEntry(ctx, dir, name, expected)
	if err == nil && path.Base(path.Dir(dir)) == layout.PoolDir {
		f.deletes[name]++
	}
	return err
}

func TestCatalogIntentCursorInterruptAndLostReply(t *testing.T) {
	for _, afterWrite := range []bool{false, true} {
		name := "before cursor write"
		if afterWrite {
			name = "lost reply after cursor write"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			c, v, s, orphans := pendingIntentCatalog(t)
			before, _, err := s.ReadHead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			fault := &intentCursorFault{Filer: c.f, armed: true, afterWrite: afterWrite, deletes: map[string]int{}}
			c.f = fault
			pending, err := c.CleanSnapshotDeletePage(ctx, v)
			if afterWrite {
				if err != nil || !pending {
					t.Fatalf("lost reply not settled: pending=%v err=%v", pending, err)
				}
			} else if !errors.Is(err, errIntentCursorInterrupted) {
				t.Fatalf("unfinished cursor update became success: pending=%v err=%v", pending, err)
			}
			current, _, readErr := s.ReadHead(ctx)
			if readErr != nil || (!afterWrite && current.List.Ref != before.List.Ref) || (afterWrite && current.List.Ref == before.List.Ref) {
				t.Fatalf("wrong persisted continuation: before=%+v after=%+v err=%v", before.List, current.List, readErr)
			}
			if present(t, s, orphans[0]) || !present(t, s, orphans[1]) {
				t.Fatal("effects did not precede the cursor write, or the unread tail was executed")
			}
			restarted, err := NewBCatalog(fault, c.b, c.base)
			if err != nil {
				t.Fatal(err)
			}
			if !afterWrite {
				if pending, err := restarted.CleanSnapshotDeletePage(ctx, v); err != nil || !pending {
					t.Fatalf("unfinished page retry: pending=%v err=%v", pending, err)
				}
			}
			if pending, err := restarted.CleanSnapshotDeletePage(ctx, v); err != nil || pending {
				t.Fatalf("tail retry: pending=%v err=%v", pending, err)
			}
			for _, n := range orphans {
				if present(t, s, n) || fault.deletes[n.String()] != 1 {
					t.Fatalf("chunk %s: present=%v delete_effects=%d", n, present(t, s, n), fault.deletes[n.String()])
				}
			}
		})
	}
}

func (p *intentNamespaceProbe) ListEntries(context.Context, string, string, string, uint32) ([]*filerpb.Entry, error) {
	p.calls++
	return nil, errors.New("intent consumer must not enumerate unrelated namespace objects")
}

func pendingIntentCatalog(t *testing.T) (*BCatalog, VolumeRef, *LayoutStore, []layout.ChunkName) {
	t.Helper()
	ctx := context.Background()
	c, v, s, orphans := cleanFixture(t)
	h, _, err := s.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stamped, _, err := h.StampSnapshotGenerations()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateHead(ctx, h.Gen, stamped, layout.CauseSnapshotUnchanged); err != nil {
		t.Fatal(err)
	}
	h, _, err = s.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	p := layout.ListPage{VolumeID: v.ID, Kind: layout.ListSnapshotDeleteIntent, Producer: "delete-s", Generation: h.Gen + 1, Pages: 1,
		Target: &layout.SnapshotTarget{Name: "s", Gen: h.Snapshots["s"].Gen}, Entries: []string{orphans[1].Path()}}
	tail, err := layout.StageSnapshotDeletePage(ctx, s, h.Gen, p)
	if err != nil {
		t.Fatal(err)
	}
	p.Pages, p.Next = 2, &tail
	p.Entries = []string{h.Snapshots["s"].Root.Path(), orphans[0].Path()}
	sort.Strings(p.Entries)
	head, err := layout.StageSnapshotDeletePage(ctx, s, h.Gen, p)
	if err != nil {
		t.Fatal(err)
	}
	cursor := layout.ListCursor{Ref: head, Kind: p.Kind, Producer: p.Producer, Generation: p.Generation, Target: p.Target}
	if _, err := layout.RunDeleteSnapshotWithIntent(ctx, s, h.Gen, cursor); err != nil {
		t.Fatal(err)
	}
	return c, v, s, orphans
}

func TestCatalogDeleteIntentResumesOnePageWithoutNamespaceScan(t *testing.T) {
	ctx := context.Background()
	c, v, s, orphans := pendingIntentCatalog(t)
	probe := &intentNamespaceProbe{Filer: c.f}
	c.f = probe
	pending, err := c.CleanSnapshotDeletePage(ctx, v)
	if err != nil || !pending || present(t, s, orphans[0]) || !present(t, s, orphans[1]) {
		t.Fatalf("first page: pending=%v first=%v tail=%v err=%v", pending, present(t, s, orphans[0]), present(t, s, orphans[1]), err)
	}
	// Reconstruct the entire catalog; the next page comes only from HEAD, not
	// from the previous process, a receipt, or a volatile scheduling cursor.
	restarted, err := NewBCatalog(probe, c.b, c.base)
	if err != nil {
		t.Fatal(err)
	}
	pending, err = restarted.CleanSnapshotDeletePage(ctx, v)
	if err != nil || pending || present(t, s, orphans[1]) || probe.calls != 0 {
		t.Fatalf("resume: pending=%v tail=%v namespace_calls=%d err=%v", pending, present(t, s, orphans[1]), probe.calls, err)
	}
	h, _, err := s.ReadHead(ctx)
	if err != nil || h.Current == nil || h.Holder != cleanHolder.Holder || h.ClaimID != cleanHolder.ClaimID {
		t.Fatalf("consumer changed ownership/current root: %+v %v", h, err)
	}
}
