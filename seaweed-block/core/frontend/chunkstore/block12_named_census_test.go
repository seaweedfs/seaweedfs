package chunkstore

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// A store opened for a named volume checks EVERY conditional write against
// the identity it was opened with: a write carrying another birth is refused
// before anything is sent (the transition's own refusal is the codec's; this
// is the store's).
func TestANamedStoreRefusesAWriteWithAnotherBirth(t *testing.T) {
	ctx, _, w, cat := namedCreateFixture(t)
	res, err := cat.CreateNamed(ctx, "n", namedOpenGeo)
	if err != nil {
		t.Fatal(err)
	}
	s, err := cat.Store(res.Ref)
	if err != nil {
		t.Fatal(err)
	}
	other, err := layout.NamedBirth(res.Ref.ID, layout.Geometry{SizeBytes: 128 * 4096, BlockSize: 4096, ChunkBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	w.reset()
	if err := s.UpdateHead(ctx, 1, other, layout.CauseCommit); !errors.Is(err, layout.ErrIdentity) {
		t.Fatalf("a write with another birth: %v, want ErrIdentity", err)
	}
	plain := layout.Unclaimed(res.Ref.ID, &layout.EmptyRoot) // no birth at all
	plain.State, plain.Version = layout.StateDetached, layout.HeadVersion1
	if err := s.UpdateHead(ctx, 1, plain, layout.CauseCommit); !errors.Is(err, layout.ErrIdentity) {
		t.Fatalf("a write without a birth: %v, want ErrIdentity", err)
	}
	if got := w.sent(); len(got) != 0 {
		t.Fatalf("a refused write was sent: %v", got)
	}
}

// Census: where a named record is reached. The record's place (headAt) is
// used by its one read and by its one conditional write (two halves); the names/
// directory is named by the open, the create and the store's wiring. A new
// site fails this test: it must be added here with its reason.
func TestNamedRecordSitesCensus(t *testing.T) {
	want := map[string]map[string]int{
		"headAt()":              {"layout_store.go": 3},                                                                                             // ReadHeadObserved; the one conditional write, in its two halves (headEntry builds the entry, sendHead sends it)
		"layout.NamedRecordDir": {"catalog_b.go": 2, "named_create.go": 1, "layout_verify.go": 1, "list_published.go": 1, "start_named_from.go": 1}, // OpenNamed and Store; the one exclusive create (createNamedRecord: a plain create's and a start from an image's); verify's refusal of the namespace; the listing of published images (a read: it lists the directory and opens each record by name); a start's check of the id it drew (a read: it lists the directory and compares each entry's id attribute; no record is decoded)
		"decodeNamedHeadEntry(": {"catalog_b.go": 1, "layout_store.go": 1},                                                                          // the cold open; every later read
	}
	files, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]map[string]int{}
	for _, f := range files {
		if f.IsDir() || !strings.HasSuffix(f.Name(), ".go") || strings.HasSuffix(f.Name(), "_test.go") {
			continue
		}
		b, err := os.ReadFile(f.Name())
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(b), "\n") {
			code, _, _ := strings.Cut(line, "//")
			for needle := range want {
				if strings.Contains(code, needle) && !strings.Contains(code, "func ") {
					if got[needle] == nil {
						got[needle] = map[string]int{}
					}
					got[needle][f.Name()]++
				}
			}
		}
	}
	for needle, sites := range want {
		for file, n := range sites {
			if got[needle][file] != n {
				t.Errorf("%s in %s: %d sites, want %d", needle, file, got[needle][file], n)
			}
		}
		for file, n := range got[needle] {
			if _, ok := sites[file]; !ok {
				t.Errorf("%s reached from %s (%d sites): not in the census", needle, file, n)
			}
		}
	}
	_ = context.Background
}
