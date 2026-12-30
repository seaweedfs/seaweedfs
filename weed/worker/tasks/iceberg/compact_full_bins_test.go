package iceberg

import (
	"fmt"
	"slices"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func equalSizes(n int, size int64) []int64 {
	return slices.Repeat([]int64{size}, n)
}

// A big append never shares a bin with nine others. With compact_full_bins it is merged, once, and a file that is most
// of its bin is not copied for the sake of the few beside it.
func TestCompactFullBins(t *testing.T) {
	plan := &compactionRewritePlan{strategy: defaultRewriteStrategy, fullBins: true}
	for _, tc := range []struct {
		name   string
		sizes  []int64 // MB
		merged int
		off    int // without the setting
	}{
		{"small appends", equalSizes(100, 5), 100, 100},
		{"16 MB", equalSizes(100, 16), 96, 0},
		{"64 MB", equalSizes(100, 64), 100, 0},
		{"50 to 62 MB, no two the same", []int64{50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61}, 12, 0},
		{"100 MB: two do not fit", equalSizes(10, 100), 0, 0},
		{"not full yet", equalSizes(5, 16), 0, 0},
		{"a merged file and a small one", []int64{117, 10}, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var specs []testEntrySpec
			for i, size := range tc.sizes {
				specs = append(specs, testEntrySpec{path: fmt.Sprintf("data/f%03d.parquet", i), size: size << 20, partition: map[int]any{}})
			}
			count := func(plan *compactionRewritePlan) (n int) {
				for _, bin := range buildPlannedCompactionBins(makeTestEntries(t, specs), 128<<20, 10, nil, plan) {
					if bin.TotalSize > 128<<20 {
						t.Errorf("a bin of %d MB", bin.TotalSize>>20)
					}
					n += len(bin.Entries)
				}
				return
			}
			if got := count(plan); got != tc.merged {
				t.Errorf("%d of %d files merged, want %d", got, len(tc.sizes), tc.merged)
			}
			if got := count(&compactionRewritePlan{strategy: defaultRewriteStrategy}); got != tc.off {
				t.Errorf("setting off: %d files merged, want %d", got, tc.off)
			}
		})
	}
}

// Files in the order of a column merge into bins that each cover one range of it, and under a declared sort order none
// spans a file left out.
func TestCompactFullBinsKeepOrder(t *testing.T) {
	sortOrder, err := table.NewSortOrder(1, []table.SortField{{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortASC, NullOrder: table.NullsFirst}})
	if err != nil {
		t.Fatal(err)
	}
	aroundLarge := equalSizes(90, 17)
	aroundLarge[20] = 200
	for _, tc := range []struct {
		name   string
		order  table.SortOrder
		sizes  []int64 // MB
		merged int
	}{
		{"by the bounds", table.UnsortedSortOrder, equalSizes(90, 17), 84},
		{"by the sort order", sortOrder, equalSizes(90, 17), 84},
		{"by the sort order, around a large file", sortOrder, aroundLarge, 14 + 63},
		{"a full run and a small file beyond a large one", sortOrder, []int64{44, 44, 200, 1}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta, err := table.NewMetadata(newTestSchema(), iceberg.UnpartitionedSpec, tc.order, "s3://tb/ns/tbl", nil)
			if err != nil {
				t.Fatal(err)
			}
			snapID := int64(1)
			var entries []iceberg.ManifestEntry
			for i, size := range tc.sizes {
				bound, err := iceberg.Int64Literal(i).MarshalBinary()
				if err != nil {
					t.Fatal(err)
				}
				b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, fmt.Sprintf("data/f%03d.parquet", i), iceberg.ParquetFile, map[int]any{}, nil, nil, 1, size<<20+int64(i*7919%1000))
				if err != nil {
					t.Fatal(err)
				}
				b.LowerBoundValues(map[int][]byte{1: bound}).UpperBoundValues(map[int][]byte{1: bound})
				entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, b.Build()))
			}
			merged := 0
			for _, bin := range buildPlannedCompactionBins(entries, 128<<20, 10, meta, &compactionRewritePlan{strategy: defaultRewriteStrategy, fullBins: true}) {
				var first, n int
				for i, entry := range bin.Entries {
					if _, err := fmt.Sscanf(entry.DataFile().FilePath(), "data/f%d.parquet", &n); err != nil {
						t.Fatal(err)
					}
					if i == 0 {
						first = n
					}
					if n != first+i {
						t.Fatalf("a bin that starts at file %d has file %d at place %d", first, n, i)
					}
				}
				merged += len(bin.Entries)
			}
			if merged != tc.merged {
				t.Errorf("%d files merged, want %d", merged, tc.merged)
			}
			for _, off := range []*compactionRewritePlan{nil, {strategy: defaultRewriteStrategy}} {
				if bins := buildPlannedCompactionBins(entries, 128<<20, 10, meta, off); len(bins) != 0 {
					t.Errorf("setting off: %d bins", len(bins))
				}
			}
		})
	}
}
