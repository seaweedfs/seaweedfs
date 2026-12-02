package chunkstore

import (
	"context"
	"errors"
	"path"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// The compatibility sweep must retire abandoned list metadata too. Otherwise
// retrying publication can leave an unbounded metadata backlog even when no
// candidate data objects remain.
func TestBCatalogFullSweepRetiresUnreachableListPages(t *testing.T) {
	ctx := context.Background()
	c, v, s, _ := cleanFixture(t)
	p := layout.ListPage{VolumeID: v.ID, Kind: layout.ListDrop, Producer: "abandoned", Generation: 1, Pages: 1,
		Entries: []string{(layout.RootName{Hash: layout.Sum([]byte("unpublished root"))}).Path()}}
	raw, err := p.Encode()
	if err != nil {
		t.Fatal(err)
	}
	ref, err := p.Ref()
	if err != nil {
		t.Fatal(err)
	}
	rel, _ := ref.Path()
	if err := layout.EnsureObject(ctx, s, rel, raw, p.Producer); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cleanVia(ctx, c, v, cleanHolder); err != nil {
		t.Fatal(err)
	}
	if _, found, err := s.ReadListPage(ctx, ref); err != nil || found {
		t.Fatalf("abandoned page survived the compatibility sweep: found=%v err=%v", found, err)
	}
}

type listSweepProbe struct {
	Filer
	listCalls int
	failAt    int
	limits    []uint32
	deletes   map[string]int
}

var errListSweepInterrupted = errors.New("list sweep interrupted after a completed page")

func (p *listSweepProbe) ListEntries(ctx context.Context, dir, prefix, after string, limit uint32) ([]*filerpb.Entry, error) {
	if path.Base(dir) == layout.ListDir {
		p.listCalls++
		p.limits = append(p.limits, limit)
		if p.failAt == p.listCalls {
			return nil, errListSweepInterrupted
		}
	}
	return p.Filer.ListEntries(ctx, dir, prefix, after, limit)
}

func (p *listSweepProbe) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	err := p.Filer.DeleteEntry(ctx, dir, name, expected)
	if err == nil && path.Base(dir) == layout.ListDir {
		p.deletes[name]++
	}
	return err
}

func TestBCatalogListRetirementResumesAfterRestart(t *testing.T) {
	ctx := context.Background()
	previousPage := cleanPage
	cleanPage = 1
	t.Cleanup(func() { cleanPage = previousPage })
	c, v, s, _ := cleanFixture(t)
	probe := &listSweepProbe{Filer: c.f, failAt: 2, deletes: map[string]int{}}
	c.f = probe
	var refs []layout.ListRef
	for _, producer := range []string{"abandoned-a", "abandoned-b", "abandoned-c"} {
		p := layout.ListPage{VolumeID: v.ID, Kind: layout.ListDrop, Producer: producer, Generation: 1, Pages: 1,
			Entries: []string{(layout.RootName{Hash: layout.Sum([]byte(producer))}).Path()}}
		raw, err := p.Encode()
		if err != nil {
			t.Fatal(err)
		}
		ref, err := p.Ref()
		if err != nil {
			t.Fatal(err)
		}
		rel, _ := ref.Path()
		if err := layout.EnsureObject(ctx, s, rel, raw, producer); err != nil {
			t.Fatal(err)
		}
		refs = append(refs, ref)
	}
	res, _, err := cleanVia(ctx, c, v, cleanHolder)
	if !errors.Is(err, errListSweepInterrupted) || res.Lists != 1 || len(probe.deletes) != 1 {
		t.Fatalf("first page was not durably reclaimed before interruption: result=%+v deletes=%v err=%v", res, probe.deletes, err)
	}
	// No scheduling cursor survives: a new catalog must still finish from the
	// same filer state, without deleting a completed page a second time.
	restarted, err := NewBCatalog(probe, c.b, c.base)
	if err != nil {
		t.Fatal(err)
	}
	probe.failAt = 0
	res, _, err = cleanVia(ctx, restarted, v, cleanHolder)
	if err != nil || res.Lists != 2 || res.PlannedLists != 2 {
		t.Fatalf("restart: result=%+v err=%v", res, err)
	}
	for _, ref := range refs {
		if probe.deletes[ref.Hash] != 1 {
			t.Fatalf("page %s deleted %d times", ref.Hash, probe.deletes[ref.Hash])
		}
	}
	for _, limit := range probe.limits {
		if limit != 1 {
			t.Fatalf("unbounded list enumeration: limit=%d", limit)
		}
	}
}

func TestBCatalogFullSweepKeepsTheEntireCurrentList(t *testing.T) {
	for _, missingTail := range []bool{false, true} {
		name := "current chain"
		if missingTail {
			name = "missing continuation"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			c, v, s, _ := cleanFixture(t)
			h, found, err := s.ReadHead(ctx)
			if err != nil || !found {
				t.Fatalf("HEAD: %v %v", found, err)
			}
			put := func(p layout.ListPage) layout.ListRef {
				t.Helper()
				raw, err := p.Encode()
				if err != nil {
					t.Fatal(err)
				}
				ref, err := p.Ref()
				if err != nil {
					t.Fatal(err)
				}
				rel, _ := ref.Path()
				if err := layout.EnsureObject(ctx, s, rel, raw, p.Producer); err != nil {
					t.Fatal(err)
				}
				return ref
			}
			page := layout.ListPage{VolumeID: v.ID, Kind: layout.ListDrop, Producer: "current", Generation: h.Gen + 1, Pages: 1,
				Entries: []string{(layout.RootName{Hash: layout.Sum([]byte("tail candidate"))}).Path()}}
			tail := put(page)
			page.Pages, page.Next = 2, &tail
			page.Entries = []string{(layout.RootName{Hash: layout.Sum([]byte("head candidate"))}).Path()}
			head := put(page)
			h.Version = layout.HeadVersion1
			h.List = &layout.ListCursor{Ref: head, Kind: page.Kind, Producer: page.Producer, Generation: page.Generation}
			if err := s.UpdateHead(ctx, h.Gen, h, layout.CauseListPublish); err != nil {
				t.Fatal(err)
			}
			page.Pages, page.Next, page.Producer = 1, nil, "abandoned"
			orphan := put(page)
			if missingTail {
				rel, _ := tail.Path()
				if err := c.f.DeleteEntry(ctx, s.root+"/"+layout.ListDir, rel[len(layout.ListDir)+1:], nil); err != nil {
					t.Fatal(err)
				}
			}
			_, _, err = cleanVia(ctx, c, v, cleanHolder)
			if missingTail {
				if !errors.Is(err, layout.ErrListPageMissing) {
					t.Fatalf("missing continuation completed the sweep: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			for _, ref := range []layout.ListRef{head, tail, orphan} {
				_, found, err := s.ReadListPage(ctx, ref)
				want := ref != orphan && (!missingTail || ref != tail) || missingTail && ref == orphan
				if err != nil || found != want {
					t.Fatalf("page %s: found=%v want=%v err=%v", ref.Hash, found, want, err)
				}
			}
		})
	}
}
