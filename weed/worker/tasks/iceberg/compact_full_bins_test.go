package iceberg

import (
	"fmt"
	"testing"
)

// A big append never shares a bin with nine others. With compact_full_bins it is merged, once, and a file that is most
// of its bin is not copied for the sake of the few beside it.
func TestCompactFullBins(t *testing.T) {
	plan := &compactionRewritePlan{strategy: defaultRewriteStrategy, fullBins: true}
	equal := func(n int, size int64) (sizes []int64) {
		for i := 0; i < n; i++ {
			sizes = append(sizes, size)
		}
		return
	}
	for _, tc := range []struct {
		name   string
		sizes  []int64 // MB
		merged int
		off    int // without the setting
	}{
		{"small appends", equal(100, 5), 100, 100},
		{"16 MB", equal(100, 16), 96, 0},
		{"64 MB", equal(100, 64), 100, 0},
		{"50 to 62 MB, no two the same", []int64{50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61}, 12, 0},
		{"100 MB: two do not fit", equal(10, 100), 0, 0},
		{"not full yet", equal(5, 16), 0, 0},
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
