package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// repeatingFiler answers every listing with the same full page of 1000
// entries, as a store that does not honour startAfter would. After giveUp
// listings it fails, so a loop that does not refuse the repeat still ends.
type repeatingFiler struct {
	Filer
	page  []*filerpb.Entry
	calls int
	empty string // a directory under which every listing is empty
}

const giveUp = 50

var errGaveUp = errors.New("repeatingFiler: listed the same page too often")

func newRepeatingFiler() *repeatingFiler {
	page := make([]*filerpb.Entry, 1000)
	for i := range page {
		page[i] = &filerpb.Entry{Name: fmt.Sprintf("e%04d", i)}
	}
	return &repeatingFiler{page: page}
}

func (r *repeatingFiler) ListEntries(_ context.Context, dir, _, _ string, _ uint32) ([]*filerpb.Entry, error) {
	r.calls++
	if r.calls > giveUp {
		return nil, errGaveUp
	}
	if r.empty != "" && strings.HasPrefix(dir, r.empty) {
		return nil, nil
	}
	return r.page, nil
}

// Every paged listing of the catalog refuses a page that does not advance:
// a store that repeats a full page makes each loop answer an error at the
// second listing, never accumulate or scan the same page again.
func TestCatalogListingsRefuseARepeatedPage(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name string
		run  func(*BCatalog) error
	}{
		{"listAll", func(c *BCatalog) error { _, err := c.listAll(ctx, "/b/dir"); return err }},
		{"namedIDInUse", func(c *BCatalog) error { _, err := c.namedIDInUse(ctx, layout.VolumeID{1}); return err }},
		{"listChildren", func(c *BCatalog) error { _, _, err := c.listChildren(ctx, "/b/dir"); return err }},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newRepeatingFiler()
			f.empty = path.Join("/b", layout.NamedObjectsDir) // no objects under the id: the records are scanned
			err := c.run(&BCatalog{f: f, base: "/b"})
			want := 2
			if c.name == "namedIDInUse" {
				want = 3 // its first listing is the id's own (empty) directory
			}
			if err == nil || errors.Is(err, errGaveUp) || !strings.Contains(err.Error(), "did not advance") || f.calls != want {
				t.Fatalf("a store repeating a full page: %v after %d listings; want 'did not advance' at listing %d", err, f.calls, want)
			}
		})
	}
}

// The check is not vacuous: listings that advance are read to their end,
// and a short last page ends the loop without an error.
func TestCatalogListingsReadAnAdvancingStoreToTheEnd(t *testing.T) {
	ctx := context.Background()
	f := &pagingFiler{total: 2500}
	names, err := (&BCatalog{f: f, base: "/b"}).listAll(ctx, "/b/dir")
	if err != nil || len(names) != 2500 || f.calls != 3 {
		t.Fatalf("an advancing store of 2500 entries: %d names, %v, %d listings; want 2500, nil, 3", len(names), err, f.calls)
	}
}

// pagingFiler lists total entries e00000.. in pages of up to limit, after
// startAfter, as a store that honours it does.
type pagingFiler struct {
	Filer
	total, calls int
}

func (p *pagingFiler) ListEntries(_ context.Context, _, _, after string, limit uint32) ([]*filerpb.Entry, error) {
	p.calls++
	var out []*filerpb.Entry
	for i := 0; i < p.total && len(out) < int(limit); i++ {
		if n := fmt.Sprintf("e%05d", i); n > after {
			out = append(out, &filerpb.Entry{Name: n})
		}
	}
	return out, nil
}
