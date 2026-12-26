package chunkstore

import (
	"context"
	"strings"
	"testing"
)

// A listing page is a step of the named cleaning only once it is known to
// advance: a store that repeats a full page gets one report, for the first
// page, and the listing ends in its error; an advancing store gets one report
// per page, the short last page included.
func TestNamedListingReportsAPageOnlyAfterItAdvances(t *testing.T) {
	ctx := context.Background()
	f := newRepeatingFiler()
	reports := 0
	_, err := (&BCatalog{f: f, base: "/b"}).listAllPaged(ctx, "/b/dir", func() { reports++ })
	if err == nil || !strings.Contains(err.Error(), "did not advance") || f.calls != 2 || reports != 1 {
		t.Fatalf("a store repeating a full page: %v after %d listings and %d page reports; want 'did not advance' at listing 2 and 1 report", err, f.calls, reports)
	}
	p := &pagingFiler{total: 2500}
	reports = 0
	names, err := (&BCatalog{f: p, base: "/b"}).listAllPaged(ctx, "/b/dir", func() { reports++ })
	if err != nil || len(names) != 2500 || p.calls != 3 || reports != 3 {
		t.Fatalf("an advancing store of 2500 entries: %d names, %v, %d listings, %d page reports; want 2500, nil, 3, 3", len(names), err, p.calls, reports)
	}
}
