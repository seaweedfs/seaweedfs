package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/parquet-go/parquet-go"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// The range of a box holds the key of every cell in it and starts and ends at one of them.
func TestBoxKeyRange(t *testing.T) {
	grid := &spatialGrid{"p31", geoBox4{0, 0, 1 << hilbertOrder, 1 << hilbertOrder}} // one unit is one cell
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 300; i++ {
		x, y := r.Int63n(1<<hilbertOrder-20), r.Int63n(1<<hilbertOrder-20)
		if i%3 == 0 { // across the curve's main lines
			x, y = 1<<(hilbertOrder-1)-r.Int63n(9), 1<<(hilbertOrder-1)-r.Int63n(9)
		}
		w, h := r.Int63n(12), r.Int63n(12)
		lo, hi := boxKeyRange(grid, geoBox4{float64(x), float64(y), float64(x + w), float64(y + h)})
		wantLo, wantHi := int64(spatialKeyNone), int64(-1)
		for cx := x; cx <= x+w; cx++ {
			for cy := y; cy <= y+h; cy++ {
				k := int64(hilbertIndex(hilbertOrder, uint64(cx), uint64(cy)))
				wantLo, wantHi = min(wantLo, k), max(wantHi, k)
			}
		}
		if lo != wantLo || hi != wantHi {
			t.Fatalf("box %d,%d + %d,%d: keys %d..%d, want %d..%d", x, y, w, h, lo, hi, wantLo, wantHi)
		}
	}
}

func TestSpatialFileNameRoundTrip(t *testing.T) {
	for _, grid := range []*spatialGrid{{label: "ll"}, {label: "p23"}, {label: "pm4"}} {
		name := formatSpatialFileName(grid, keyRange{lo: 5, hi: 1 << 61, schema: 0xfe, merge: "1700000000000-0a1b2c3d-4"}, 2)
		r, ok := parseSpatialFileName("s3://b/ns/t/data/"+name, grid)
		if !ok || r.lo != 5 || r.hi != 1<<61 || r.merge != "1700000000000-0a1b2c3d-4" || r.schema != 0xfe || r.rough {
			t.Errorf("%s: %+v %v", name, r, ok)
		}
		if _, ok := parseSpatialFileName(name, &spatialGrid{label: "p7"}); ok {
			t.Errorf("%s: read on another grid, where its keys mean something else", name)
		}
	}
	for _, name := range []string{"compact-1-2-ab-0.parquet", "spatial-v1-ll-9-1-1-ab-0-0.parquet", "spatial-v1-ll-0000000000000009-0000000000000001-000000fe-1-ab-0-0.parquet"} {
		if _, ok := parseSpatialFileName(name, &spatialGrid{label: "ll"}); ok {
			t.Errorf("%s was read as a key range", name)
		}
	}
}

func TestTierGrid(t *testing.T) {
	entry := func(b geoBox4) iceberg.ManifestEntry {
		df, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "data/f.parquet", iceberg.ParquetFile, nil, nil, nil, 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		df.LowerBoundValues(map[int][]byte{2: xyBound(b.xmin, b.ymin)})
		df.UpperBoundValues(map[int][]byte{2: xyBound(b.xmax, b.ymax)})
		id := int64(1)
		return iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &id, nil, nil, df.Build())
	}
	projected := &spatialPlan{fieldID: 2}
	for _, tc := range []struct {
		boxes []geoBox4
		label string
		side  float64
	}{
		{[]geoBox4{{4.2e5, 4.4e6, 4.3e5, 4.5e6}}, "p23", 1 << 23},                             // UTM metres
		{[]geoBox4{{4.2e5, 4.4e6, 4.3e5, 4.5e6}, {4.2e5, 4.6e6, 4.3e5, 8e6}}, "p23", 1 << 23}, // grows within it
		{[]geoBox4{{4.2e5, 4.4e6, 4.3e5, 4.5e6}, {-1, 0, 0, 1e300}}, "p26", 1 << 26},          // one absurd point
		{[]geoBox4{{-0.05, 0, 0.01, 0.02}}, "pm4", 1. / 16},                                   // small units
		{nil, "", 0},
	} {
		var entries []iceberg.ManifestEntry
		for _, b := range tc.boxes {
			entries = append(entries, entry(b))
		}
		grid := tierGrid(projected, entries)
		if tc.label == "" {
			if grid != nil {
				t.Errorf("a grid without bounds: %+v", grid)
			}
			continue
		}
		if grid == nil || grid.label != tc.label || grid.box != (geoBox4{-tc.side, -tc.side, tc.side, tc.side}) {
			t.Errorf("%v: grid %+v, want %s", tc.boxes, grid, tc.label)
		}
	}
}

// A projected table without bounds has no tier merges, so its bins take every file under the target size and keep to
// either side of a larger one.
func TestBinsWithoutATierGrid(t *testing.T) {
	const mb = 1 << 20
	feet, err := iceberg.GeometryTypeOf("EPSG:2913")
	if err != nil {
		t.Fatal(err)
	}
	meta := spatialTestMeta(t, 3, []iceberg.NestedField{{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64}, {ID: 2, Name: "geom", Type: feet}}, table.UnsortedSortOrder, nil)
	entries := func(bounds bool, sizes ...int64) (list []iceberg.ManifestEntry) {
		for i, size := range sizes {
			df, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, fmt.Sprintf("data/f%d.parquet", i), iceberg.ParquetFile, nil, nil, nil, 1, size*mb)
			if err != nil {
				t.Fatal(err)
			}
			id, err := iceberg.Int64Literal(int64(i)).MarshalBinary()
			if err != nil {
				t.Fatal(err)
			}
			lower, upper := map[int][]byte{1: id}, map[int][]byte{1: id}
			if bounds {
				lower[2], upper[2] = xyBound(7.6e6, 6.8e5), xyBound(7.7e6, 6.9e5)
			}
			df.LowerBoundValues(lower)
			df.UpperBoundValues(upper)
			snapshotID := int64(1)
			list = append(list, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, df.Build()))
		}
		return
	}
	for _, tc := range []struct {
		name   string
		bounds bool
		sizes  []int64
		want   []int // files in each bin
	}{
		{"no bounds", false, []int64{90, 30}, []int{2}},
		{"bounds", true, []int64{90, 30}, nil},
		{"no bounds, around a larger file", false, []int64{10, 10, 200, 10, 10}, []int{2, 2}},
		{"bounds, around a larger file", true, []int64{10, 10, 200, 10, 10}, []int{4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := resolveCompactionRewritePlan(Config{SpatialClustering: true, TargetFileSizeBytes: 128 * mb}, meta)
			if err != nil {
				t.Fatal(err)
			}
			files := entries(tc.bounds, tc.sizes...)
			plan.layGrid(files)
			var got []int
			for _, bin := range buildPlannedCompactionBins(files, 128*mb, 2, meta, plan) {
				got = append(got, len(bin.Entries))
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("bins of %v files, want %v", got, tc.want)
			}
		})
	}
}

func TestPickTierSet(t *testing.T) {
	const mb = 1 << 20
	all := int64(1) << 60
	wide := func(merge string, size int64) tierFile {
		return tierFile{bytes: size * mb, keys: keyRange{lo: 0, hi: all, merge: merge}}
	}
	// a sorted table of n files of 128 MB, one merge's output
	tiles := func(n int) (files []tierFile) {
		for i := 0; i < n; i++ {
			files = append(files, tierFile{bytes: 128 * mb, keys: keyRange{lo: all / int64(n) * int64(i), hi: all / int64(n) * int64(i+1), merge: "first"}})
		}
		return
	}
	young := func(n int, size int64) (files []tierFile) {
		for i := 0; i < n; i++ {
			files = append(files, wide(fmt.Sprint("young", i), size))
		}
		return
	}
	same := func(n int, merge func(int) string) (files []tierFile) {
		for i := 0; i < n; i++ {
			files = append(files, tierFile{bytes: 128 * mb, keys: keyRange{lo: 77 << planUnits, hi: 77 << planUnits, merge: merge(i)}})
		}
		return
	}
	var steps []tierFile // six files over one point, each over half of what the next one is over
	for i := int64(0); i < 6; i++ {
		steps = append(steps, tierFile{bytes: 128 * mb, keys: keyRange{lo: all / 11 * i, hi: all / 11 * (i + 6), merge: fmt.Sprint(i)}})
	}
	var ends []tierFile // eight files over the middle, where none of them has its own
	for i := range 8 {
		lo := int64(i/4) * 40
		ends = append(ends, tierFile{bytes: 128 * mb, keys: keyRange{lo: all / 100 * lo, hi: all / 100 * (lo + 60), merge: fmt.Sprint(i)}})
	}
	for _, tc := range []struct {
		name  string
		files []tierFile
		cap   int64
		want  int // files in the set
	}{
		{"a sorted table is left alone", tiles(40), 1024, 0},
		{"files that overlap in part: too little for the rewriting", steps, 1024, 0},
		{"files that overlap at their ends only", ends, 1024, 8},
		{"too few files over it", append(tiles(40), young(4, 128)...), 1024, 0},
		{"enough files over it", append(tiles(40), young(6, 128)...), 1024, 6},
		{"up to what a run may rewrite", append(tiles(40), young(12, 128)...), 1024, 8},
		{"the last outputs of one merge do not come apart again", same(8, func(int) string { return "one" }), 2048, 0},
		{"the same keys from different merges", same(8, func(i int) string { return fmt.Sprint(i) }), 2048, 8},
		{"a file that fits in a run alone does not stop the others", append(young(8, 64), wide("import", 1000)), 1024, 8},
		{"one small file more does not make them enough", append(append(tiles(40), young(4, 128)...), young(3, 4)...), 1024, 0},
		{"small files count for their share", append(tiles(40), young(24, 16)...), 1024, 24},
		{"small files alone each count", young(12, 30), 1024, 12},
		{"small files over a table too few of them", append(tiles(40), young(5, 16)...), 1024, 0},
		{"a file most of a run long does not stop the others", append(young(7, 100), wide("import", 900)), 1024, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			set, gain := pickTierSetOfAnySize(context.Background(), tc.files, &spatialTiers{minFiles: 6, minGain: spatialTierMinGain, maxInputBytes: tc.cap * mb, wholeFile: 64 * mb, smallFile: 85 * mb})
			var bytes int64
			for _, i := range set {
				bytes += tc.files[i].bytes
			}
			if len(set) != tc.want || bytes > tc.cap*mb {
				t.Errorf("%d files (%d MB, gain %.1f), want %d", len(set), bytes/mb, gain, tc.want)
			}
		})
	}
}

// The mass of a file is what all files hold within its range, however short some of them are.
func TestPickTierSetMass(t *testing.T) {
	rnd := rand.New(rand.NewSource(5))
	var files []tierFile
	for i := range 300 {
		lo, width := rnd.Int63n(1<<61), int64(1)<<rnd.Intn(61)
		files = append(files, tierFile{bytes: 1 + rnd.Int63n(1<<27), keys: keyRange{lo: lo, hi: lo + width, merge: fmt.Sprint(i)}})
	}
	pickTierSet(context.Background(), files, &spatialTiers{minFiles: 6, minGain: spatialTierMinGain, maxInputBytes: 1 << 30, wholeFile: 1 << 26})
	total := 0.0
	for _, f := range files {
		total += float64(f.bytes)
	}
	for i, f := range files {
		want := 0.0
		for _, g := range files {
			want += float64(g.bytes) * max(0, min(f.hi, g.hi)-max(f.lo, g.lo)) / (g.hi - g.lo)
		}
		if math.Abs(f.mass-want) > total*1e-12 {
			t.Errorf("file %d: mass %g, want %g", i, f.mass, want)
		}
	}
}

func BenchmarkPickTierSet(b *testing.B) {
	const n, all = 10000, int64(1) << 60
	tiles := make([]tierFile, n)
	for i := range tiles {
		tiles[i] = tierFile{bytes: 128 << 20, keys: keyRange{lo: all / n * int64(i), hi: all / n * int64(i+2), merge: fmt.Sprint(i)}}
	}
	young := slices.Clone(tiles)
	for i := range 6 {
		young = append(young, tierFile{bytes: 128 << 20, keys: keyRange{hi: all, merge: fmt.Sprint("young", i)}})
	}
	small := make([]tierFile, n)
	for i := range small {
		small[i] = tierFile{bytes: 1 << 20, keys: keyRange{lo: int64(i) << 20, hi: all + int64(i)<<20, merge: fmt.Sprint(i)}}
	}
	for name, files := range map[string][]tierFile{"nothing overlaps enough": tiles, "large files under young ones": young, "small files over each other": small} {
		b.Run(name, func(b *testing.B) {
			for range b.N {
				pickTierSet(context.Background(), files, &spatialTiers{minFiles: 6, minGain: spatialTierMinGain, maxInputBytes: 1 << 30, wholeFile: 64 << 20})
			}
		})
	}
}

// ------------------------------------------------------------------------------------------- whole compactions

// tierTestConfig: every file the tests write is past the target size, so only a tier merge can take it.
var tierTestConfig = Config{SpatialClustering: true, TargetFileSizeBytes: 8 << 10, SpatialRowGroupSizeBytes: 1 << 10,
	MinInputFiles: 10, MaxCommitRetries: 3, ApplyDeletes: true, SortBufferRows: minSortBufferRows}

var tierTestSetup = tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"} // where putDeletionVector writes

// tierFiles is the live files a spatial merge wrote, in key order; it fails on two whose ranges overlap when they came
// from one merge, and on a name that does not say what the file holds.
func tierFiles(t *testing.T, fs *fakeFilerServer, client filer_pb.SeaweedFilerClient, setup tableSetup, grid *spatialGrid) map[string][]keyRange {
	t.Helper()
	byMerge := map[string][]keyRange{}
	for _, e := range currentDataEntries(t, client, setup) {
		name := path.Base(e.DataFile().FilePath())
		r, ok := parseSpatialFileName(name, grid)
		if !ok {
			continue
		}
		rows := readSpatialOutput(t, fs.getEntry(path.Join(s3tables.TablesPath, setup.BucketName, setup.dataPath(), "data"), name).Content)
		if int64(len(rows)) != e.DataFile().Count() {
			t.Errorf("%s: %d rows, the manifest says %d", name, len(rows), e.DataFile().Count())
		}
		first, last := int64(spatialKeyNone), int64(-1)
		for _, row := range rows {
			if k := keyOfWKB(t, row.Geom, grid.box); k != spatialKeyNone {
				first, last = min(first, k), max(last, k)
			}
		}
		if first != r.lo || last != r.hi {
			t.Errorf("%s holds keys %016x..%016x", name, first, last)
		}
		for _, other := range byMerge[r.merge] {
			if r.lo < other.hi && other.lo < r.hi {
				t.Errorf("two files of one merge overlap: %016x..%016x and %016x..%016x", r.lo, r.hi, other.lo, other.hi)
			}
		}
		byMerge[r.merge] = append(byMerge[r.merge], r)
	}
	return byMerge
}

func runTiers(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup, config Config) (string, map[string]int64) {
	t.Helper()
	result, metrics, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
	if err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	return result, metrics
}

// tierEligible is what a scheduled detection says, with the answer it cached last time.
func tierEligible(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup, config Config) bool {
	t.Helper()
	state, err := loadCurrentMetadata(context.Background(), client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatal(err)
	}
	eligible, err := NewHandler(nil).tableNeedsMaintenance(context.Background(), client, setup.BucketName, setup.tablePath(), state, config, []string{"compact"})
	if err != nil {
		t.Fatal(err)
	}
	return eligible
}

// The life of a table past the target size: overlapping files are sorted into files that do not overlap, then left
// alone until enough new ones lie over them. Every live row and its _row_id stay, and a deleted row does not come back.
func TestCompactSpatialTiers(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup, config := tierTestSetup, tierTestConfig
	files := scatteredGeoFiles(8, 500, 11)
	files[3].Rows = append(files[3].Rows, geoRow{ID: 100000, Geom: nil})
	populateGeoTable(t, fs, setup, files, geoTableOptions{})
	// ten rows of the second file are deleted, by a vector: the ids 500 to 509
	commitGeoChange(t, fs, client, setup, nil, nil, putDeletionVector(t, fs, setup, "dv.puffin", setup.fileRef("data", "s01.parquet"), 0, 1, 2, 3, 4, 5, 6, 7, 8, 9))
	want := geoRowIDs(t, fs, client, setup)
	for id := int64(500); id < 510; id++ {
		delete(want, id)
	}

	off := config
	off.SpatialClustering = false
	if tierEligible(t, client, setup, off) {
		t.Fatal("eligible without spatial clustering: the test's files are not past the target size")
	}
	if !tierEligible(t, client, setup, config) {
		t.Fatal("eight files over the same area are not eligible")
	}
	before := currentTableMetadata(t, client, setup)
	result, metrics := runTiers(t, client, setup, config)
	if metrics[MetricFilesMerged] != 8 || metrics[MetricFilesWritten] < 4 {
		t.Fatalf("result %q, metrics %v", result, metrics)
	}
	assertRowLineageCommitted(t, before, currentTableMetadata(t, client, setup))
	grid := &spatialGrid{"ll", geoBox4{-180, -90, 180, 90}}
	if merges := tierFiles(t, fs, client, setup, grid); len(merges) != 1 {
		t.Errorf("%d merges in the table, want 1", len(merges))
	}
	if got := geoRowIDs(t, fs, client, setup); fmt.Sprint(sorted(got)) != fmt.Sprint(sorted(want)) {
		t.Fatalf("%d rows after, want %d, or their row ids changed", len(got), len(want))
	}
	if _, deletes := liveFiles(t, client, setup); len(deletes) != 0 {
		t.Errorf("%d delete files left for rows that are gone", len(deletes))
	}

	quiet := func(when string) {
		t.Helper()
		if tierEligible(t, client, setup, config) {
			t.Errorf("%s: still eligible", when)
		}
		head := currentTableMetadata(t, client, setup).CurrentSnapshot().SnapshotID
		if result, _ := runTiers(t, client, setup, config); currentTableMetadata(t, client, setup).CurrentSnapshot().SnapshotID != head {
			t.Errorf("%s: compacted again: %s", when, result)
		}
	}
	quiet("once sorted")
	more := scatteredGeoFiles(16, 500, 12)[8:]
	add := func(files []geoFile) {
		commitGeoChange(t, fs, client, setup, files, nil)
		for id, rowID := range geoRowIDs(t, fs, client, setup) {
			if _, ok := want[id]; !ok && id >= 4000 {
				want[id] = rowID
			}
		}
	}
	add(more[:4])
	quiet("four files over it")
	add(more[4:7])
	if _, metrics := runTiers(t, client, setup, config); metrics[MetricFilesMerged] < 7 {
		t.Errorf("seven files over it: metrics %v", metrics)
	}
	tierFiles(t, fs, client, setup, grid)
	if got := geoRowIDs(t, fs, client, setup); fmt.Sprint(sorted(got)) != fmt.Sprint(sorted(want)) {
		t.Fatalf("%d rows after the second merge, want %d, or their row ids changed", len(got), len(want))
	}
}

// A file whose deletion vector cannot be read stays as it is, with its vector; the others are merged.
func TestCompactSpatialTiersLeavesAnUnreadableVector(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	populateGeoTable(t, fs, setup, scatteredGeoFiles(8, 500, 11), geoTableOptions{})
	commitGeoChange(t, fs, client, setup, nil, nil, putDeletionVector(t, fs, setup, "dv.puffin", setup.fileRef("data", "s01.parquet"), 0, 1))
	fs.putEntry(dvTestDataDir, "dv.puffin", &filer_pb.Entry{Name: "dv.puffin", Content: bytes.Repeat([]byte{7}, 200)})
	if _, metrics := runTiers(t, client, setup, tierTestConfig); metrics[MetricFilesMerged] != 7 {
		t.Fatalf("metrics %v, want 7 files merged", metrics)
	}
	data, deletes := liveFiles(t, client, setup)
	kept := false
	for _, df := range data {
		kept = kept || strings.HasSuffix(df.FilePath(), "s01.parquet")
	}
	if !kept || len(deletes) != 1 {
		t.Errorf("the file with the unreadable vector: still there %v, %d delete files", kept, len(deletes))
	}
}

// The fingerprint splits what the merge refuses to mix, and only the lineage columns do not count.
func TestSchemaFingerprint(t *testing.T) {
	plain := parquet.Group{"id": parquet.FieldID(parquet.Leaf(parquet.Int64Type), 1), "tags": parquet.FieldID(parquet.List(parquet.String()), 2)}
	of := func(change func(parquet.Group)) uint32 {
		g := maps.Clone(plain)
		change(g)
		return schemaFingerprint(parquet.NewSchema("table", g))
	}
	want := of(func(parquet.Group) {})
	if got := of(func(g parquet.Group) {
		g[iceberg.RowIDColumnName] = parquet.FieldID(parquet.Optional(parquet.Leaf(parquet.Int64Type)), iceberg.RowIDFieldID)
	}); got != want {
		t.Error("a lineage column changes it")
	}
	if got := of(func(g parquet.Group) { g["id"] = parquet.FieldID(parquet.Int(64), 1) }); got != want {
		t.Error("a plain integer differs from the same one as a merge writes it")
	}
	for name, change := range map[string]func(parquet.Group){
		"dropped and added again": func(g parquet.Group) { g["id"] = parquet.FieldID(parquet.Leaf(parquet.Int64Type), 3) },
		"another type":            func(g parquet.Group) { g["id"] = parquet.FieldID(parquet.Leaf(parquet.Int32Type), 1) },
		"unsigned":                func(g parquet.Group) { g["id"] = parquet.FieldID(parquet.Uint(64), 1) },
		"nullable":                func(g parquet.Group) { g["id"] = parquet.FieldID(parquet.Optional(parquet.Leaf(parquet.Int64Type)), 1) },
		"not a list": func(g parquet.Group) {
			g["tags"] = parquet.FieldID(parquet.Group{"list": parquet.Repeated(parquet.Group{"element": parquet.String()})}, 2)
		},
		"one more column": func(g parquet.Group) { g["z"] = parquet.String() },
	} {
		if of(change) == want {
			t.Errorf("%s: the same fingerprint", name)
		}
	}
}

// Files written before and after a column was added are never one merge: the merge refuses two schemas.
func TestCompactSpatialTiersTwoSchemas(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	files := scatteredGeoFiles(14, 500, 11)
	populateGeoTable(t, fs, setup, files, geoTableOptions{})
	for i := 1; i < 14; i += 2 { // every other file gets one more column
		data := addColumn(t, fs.getEntry(dvTestDataDir, files[i].Name).Content)
		fs.putEntry(dvTestDataDir, files[i].Name, &filer_pb.Entry{Name: files[i].Name, Content: data})
	}
	want := geoRowIDs(t, fs, client, setup)
	for run := 1; run <= 2; run++ {
		if !tierEligible(t, client, setup, tierTestConfig) {
			t.Fatalf("run %d: not eligible", run)
		}
		if result, metrics := runTiers(t, client, setup, tierTestConfig); metrics[MetricFilesMerged] != 7 {
			t.Fatalf("run %d: %s, %v; want the 7 files of one schema", run, result, metrics)
		}
	}
	if tierEligible(t, client, setup, tierTestConfig) {
		t.Error("still eligible once each schema is sorted")
	}
	if got := geoRowIDs(t, fs, client, setup); fmt.Sprint(sorted(got)) != fmt.Sprint(sorted(want)) {
		t.Error("rows or row ids changed")
	}
}

// A merge that can only fail is not tried again at every detection, says why, and is tried again later.
func TestCompactSpatialTiersHoldsAFailedPartition(t *testing.T) {
	ctx := context.Background()
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	files := scatteredGeoFiles(8, 500, 11)
	populateGeoTable(t, fs, setup, files, geoTableOptions{})
	if !tierEligible(t, client, setup, tierTestConfig) {
		t.Fatal("not eligible")
	}
	// the footers were read; now a page of every file is broken
	good := map[string][]byte{}
	for _, f := range files {
		good[f.Name] = fs.getEntry(dvTestDataDir, f.Name).Content
		bad := bytes.Clone(good[f.Name])
		copy(bad[4:], bytes.Repeat([]byte{0xff}, 400))
		fs.putEntry(dvTestDataDir, f.Name, &filer_pb.Entry{Name: f.Name, Content: bad})
	}
	result, metrics := runTiers(t, client, setup, tierTestConfig)
	if len(metrics) != 0 || !strings.Contains(result, noBinsCompacted+":") {
		t.Fatalf("result %q, metrics %v; want the failure", result, metrics)
	}
	if tierEligible(t, client, setup, tierTestConfig) {
		t.Error("eligible again right after it failed")
	}
	// a detection that ran beside the job writes the answer it had: the next job takes it out again
	state, err := loadCurrentMetadata(ctx, client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatal(err)
	}
	stale := *state.PlanningIndex
	stale.Compaction = &planningIndexCompaction{ConfigHash: compactionPlanningConfigHash(normalizeDetectionConfig(tierTestConfig)), Eligible: true}
	if err := persistPlanningIndex(ctx, client, setup.BucketName, setup.tablePath(), state.VersionToken, &stale); err != nil {
		t.Fatal(err)
	}
	if !tierEligible(t, client, setup, tierTestConfig) {
		t.Fatal("the stale answer was not read: this checks nothing")
	}
	if result, _ := runTiers(t, client, setup, tierTestConfig); !strings.Contains(result, tiersWaiting) {
		t.Errorf("result %q does not say that a partition waits", result)
	}
	if tierEligible(t, client, setup, tierTestConfig) {
		t.Error("eligible for as long as the partition waits")
	}
	// a day later
	err = s3tables.MutateCatalogEntry(ctx, client, path.Join(s3tables.TablesPath, setup.BucketName, setup.tablePath()), nil, func(entry *filer_pb.Entry) error {
		var m tierMemory
		if err := json.Unmarshal(entry.Extended[extendedKeyCompactionKeyRanges], &m); err != nil {
			return err
		}
		if len(m.Held) != 1 {
			t.Errorf("%d partitions held, want 1", len(m.Held))
		}
		for k := range m.Held {
			m.Held[k] -= tierHoldAfterFailure.Milliseconds()
		}
		raw, err := json.Marshal(m)
		entry.Extended[extendedKeyCompactionKeyRanges] = raw
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range good {
		fs.putEntry(dvTestDataDir, name, &filer_pb.Entry{Name: name, Content: data})
	}
	if _, metrics := runTiers(t, client, setup, tierTestConfig); metrics[MetricFilesMerged] != 8 {
		t.Errorf("a day later: metrics %v, want 8 files merged", metrics)
	}
}

// The files of a projected table carry keys on one grid for the whole table, so those of two runs compare.
func TestCompactSpatialTiersProjected(t *testing.T) {
	utm, err := iceberg.GeometryTypeOf("EPSG:25830")
	if err != nil {
		t.Fatal(err)
	}
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	r := rand.New(rand.NewSource(3))
	var files []geoFile
	for f := 0; f < 8; f++ {
		var rows []geoRow
		for i := 0; i < 500; i++ {
			rows = append(rows, geoRow{ID: int64(f*500 + i), Geom: wkbPoint(4.2e5+r.Float64()*4e4, 4.45e6+r.Float64()*4e4)})
		}
		files = append(files, geoFile{Name: fmt.Sprintf("p%d.parquet", f), Rows: rows})
	}
	populateGeoTable(t, fs, setup, files, geoTableOptions{icebergType: utm, parquetCRS: "EPSG:25830"})
	want := geoRowIDs(t, fs, client, setup)
	runTiers(t, client, setup, tierTestConfig)
	grid := &spatialGrid{"p23", geoBox4{-1 << 23, -1 << 23, 1 << 23, 1 << 23}}
	merges := tierFiles(t, fs, client, setup, grid)
	if len(merges) != 1 {
		t.Fatalf("%d merges on the table's grid, want 1", len(merges))
	}
	if got := geoRowIDs(t, fs, client, setup); fmt.Sprint(sorted(got)) != fmt.Sprint(sorted(want)) {
		t.Error("rows or row ids changed")
	}
}

// What a footer says about a file: a sorted one spans little of the curve though its box spans the table, a scattered
// one all of it. It is read once and remembered through later commits.
func TestKeyRangeFromFooter(t *testing.T) {
	ctx := context.Background()
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	populateGeoTable(t, fs, setup, scatteredGeoFiles(2, 4000, 5), geoTableOptions{})
	plan := &spatialPlan{fieldID: geoTestGeomField, column: "geom", geographic: true, tiers: &spatialTiers{}}
	plan.grid = tierGrid(plan, nil)
	entries := currentDataEntries(t, client, setup)
	source := newKeyRangeSource(client, setup.BucketName, setup.tablePath(), setup.dataPath(), entries, nil)
	source.load(ctx, plan.grid, time.Now())
	rough, ok := source.of(plan, entries[0])
	if !ok || !rough.rough {
		t.Fatalf("range %+v %v, want a rough one", rough, ok)
	}
	refined, ok := source.refine(ctx, plan, entries[0], rough)
	if !ok || refined.rough || refined.lo > refined.hi {
		t.Fatalf("refined %+v %v", refined, ok)
	}
	source.refine(ctx, plan, entries[1], rough)
	source.save(ctx)
	commitGeoChange(t, fs, client, setup, []geoFile{{Name: "x.parquet", Rows: []geoRow{{ID: 1 << 30, Geom: wkbPoint(1, 1)}}}}, nil)
	again := newKeyRangeSource(client, setup.BucketName, setup.tablePath(), setup.dataPath(), entries[:1], nil) // as if the other file had left the table
	again.load(ctx, plan.grid, time.Now())
	if r, ok := again.of(plan, entries[0]); !ok || r != refined || again.reads != 0 {
		t.Errorf("after a commit: %+v %v, want the remembered %+v", r, ok, refined)
	}
	if len(again.remembered.Files) != 1 {
		t.Errorf("%d files remembered, want 1: the one that left is forgotten", len(again.remembered.Files))
	}

	// two runs at once: what one saves in between, the other keeps, also when it was cut short
	other := newKeyRangeSource(client, setup.BucketName, setup.tablePath(), setup.dataPath(), entries, nil)
	other.load(ctx, plan.grid, time.Now())
	other.hold(compactionBin{}, time.Hour)
	other.save(ctx)
	third := currentDataEntries(t, client, setup)[2]
	again.refine(ctx, plan, third, rough)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	again.save(cancelled)
	last := newKeyRangeSource(client, setup.BucketName, setup.tablePath(), setup.dataPath(), currentDataEntries(t, client, setup), nil)
	last.load(ctx, plan.grid, time.Now())
	if _, ok := last.remembered.Files[last.key(third.DataFile())]; !ok || len(last.remembered.Held) != 1 {
		t.Errorf("after two runs at once: %d partitions held, want 1; what the one cut short read is remembered: %v", len(last.remembered.Held), ok)
	}

	// one row group of the first quarter's rows each, sorted or not
	span := func(sortRows bool) float64 {
		var rows []geoRow
		for _, f := range scatteredGeoFiles(1, 4000, 6) {
			rows = f.Rows
		}
		if sortRows {
			rows = append([]geoRow{}, rows...)
			keys := map[int64]int64{}
			for _, r := range rows {
				keys[r.ID] = keyOfWKB(t, r.Geom, plan.grid.box)
			}
			rows = sortGeoRows(rows, keys)[:1000]
		} else {
			rows = rows[:1000]
		}
		data := writeGeoRowGroups(t, rows, 50)
		f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		lo, hi, ok := footerKeyRange(f, plan)
		if !ok {
			t.Fatal("no range")
		}
		return float64(hi-lo) / float64(int64(1)<<62)
	}
	if s, all := span(true), span(false); s > all/2 {
		t.Errorf("the first quarter of the rows spans %.4f of the curve sorted, %.4f scattered", s, all)
	}
}

// A partition by day that is still open is left alone by the tiers as it is by the bins, and a plan is per partition.
func TestCompactSpatialTiersByPartition(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	files := scatteredGeoFiles(21, 500, 9)
	today := int32(time.Now().UTC().Unix() / 86400)
	for i := range files {
		switch { // eight files on a closed day, four on another, nine today
		case i < 8:
			files[i].Day = today - 10
		case i < 12:
			files[i].Day = today - 9
		default:
			files[i].Day = today
		}
	}
	populateGeoTable(t, fs, setup, files, geoTableOptions{dayPartitioned: true})
	config := tierTestConfig
	config.SpatialHoldOpenPartitions = true
	// room for one set only: the open day's, which would pay as well, must not take it
	config.SortMaxInputBytes = 9 * currentDataEntries(t, client, setup)[0].DataFile().FileSizeBytes()
	if !tierEligible(t, client, setup, config) {
		t.Fatal("the closed day is not eligible")
	}
	if _, metrics := runTiers(t, client, setup, config); metrics[MetricFilesMerged] != 8 {
		t.Fatalf("metrics %v, want the 8 files of the closed day", metrics)
	}
	left := map[iceberg.Date]int{}
	for _, df := range func() []iceberg.DataFile { d, _ := liveFiles(t, client, setup); return d }() {
		if !strings.HasPrefix(path.Base(df.FilePath()), "spatial-v1-") {
			day, _ := partitionOrdinal(df.Partition()[geoTestDayPartitionField])
			left[iceberg.Date(day)]++
		}
	}
	if left[iceberg.Date(today-10)] != 0 || left[iceberg.Date(today-9)] != 4 || left[iceberg.Date(today)] != 9 {
		t.Errorf("files left as written by day: %v", left)
	}
}

// A run that ends in an error waits as well; a worker that is stopped does not make the table wait.
func TestCompactSpatialTiersHoldsAfterAnError(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	populateGeoTable(t, fs, setup, scatteredGeoFiles(8, 500, 11), geoTableOptions{})
	if !tierEligible(t, client, setup, tierTestConfig) {
		t.Fatal("not eligible")
	}
	stopped, stop := context.WithCancel(context.Background())
	fs.beforeCreate = func(*fakeFilerServer, *filer_pb.CreateEntryRequest) { stop() }
	if _, _, err := NewHandler(nil).compactDataFiles(stopped, client, setup.BucketName, setup.tablePath(), tierTestConfig, nil); err == nil {
		t.Fatal("a stopped run ended well")
	}
	if !tierEligible(t, client, setup, tierTestConfig) {
		t.Error("not eligible after the worker was stopped")
	}
	// stopped again and again, it is a time limit that is too short
	stopped, stop = context.WithCancel(context.Background())
	fs.beforeCreate = func(*fakeFilerServer, *filer_pb.CreateEntryRequest) { stop() }
	if _, _, err := NewHandler(nil).compactDataFiles(stopped, client, setup.BucketName, setup.tablePath(), tierTestConfig, nil); err == nil {
		t.Fatal("a stopped run ended well")
	}
	fs.beforeCreate = nil
	if tierEligible(t, client, setup, tierTestConfig) {
		t.Error("eligible after two merges in a row were cancelled")
	}
	// a run that began on this table does not write to the one made after it, nor to a name without a table
	before := time.Unix(1, 0)
	late := newKeyRangeSource(client, setup.BucketName, setup.tablePath(), setup.dataPath(), nil, &before)
	late.load(context.Background(), &spatialGrid{label: "ll"}, time.Now())
	late.hold(compactionBin{PartitionKey: "late"}, time.Hour)
	late.save(context.Background())
	if m := parseTierMemory(fs.getEntry(path.Join(s3tables.TablesPath, setup.BucketName, setup.Namespace), setup.TableName)); len(m.Held) != 1 {
		t.Errorf("%d partitions held, want the one of before", len(m.Held))
	}
	fs.putEntry(path.Join(s3tables.TablesPath, setup.BucketName, setup.Namespace), "gone", &filer_pb.Entry{Name: "gone", IsDirectory: true})
	bare := newKeyRangeSource(client, setup.BucketName, setup.Namespace+"/gone", setup.Namespace+"/gone", nil, nil)
	bare.load(context.Background(), &spatialGrid{label: "ll"}, time.Now())
	bare.hold(compactionBin{}, time.Hour)
	bare.save(context.Background())
	if left := fs.getEntry(path.Join(s3tables.TablesPath, setup.BucketName, setup.Namespace), "gone"); len(left.Extended) != 0 {
		t.Errorf("a directory without a table got %v", left.Extended)
	}
	// a table made later under the name has nothing to wait for
	setRecordCreatedAt(t, fs, setup, "2026-02-01T00:00:00Z")
	touchTierPlan(t, client, setup)
	if !tierEligible(t, client, setup, tierTestConfig) {
		t.Error("a new table waits for the merges of the one before it")
	}
	// the store refuses the commit, not what the run remembers of it
	fs.beforeUpdate = func(f *fakeFilerServer, req *filer_pb.UpdateEntryRequest) error {
		if len(parseTierMemory(req.Entry).Held) == 0 {
			return errors.New("no space left")
		}
		return nil
	}
	if _, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), tierTestConfig, nil); err == nil {
		t.Fatal("the commit was not refused")
	}
	fs.beforeUpdate = nil
	if tierEligible(t, client, setup, tierTestConfig) {
		t.Error("eligible again right after the commit was refused")
	}
}

// While a job leaves bins of small files for the next one, the tiers wait: they would take those files past its limit.
// Files the bins have not reached are reached although new ones keep arriving.
func TestCompactSpatialTiersWaitForTheBins(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	files := scatteredGeoFiles(50, 500, 3)
	old, late := files[:20], files[20:] // the first 8 of the old ones lose most of their rows
	populateGeoTable(t, fs, setup, old, geoTableOptions{})
	var positions []uint64
	for i := range uint64(450) {
		positions = append(positions, i)
	}
	var vectors []iceberg.ManifestEntry
	for i, f := range old[:8] {
		vectors = append(vectors, putDeletionVector(t, fs, setup, fmt.Sprintf("dv%d.puffin", i), setup.fileRef("data", f.Name), positions...))
	}
	commitGeoChange(t, fs, client, setup, nil, nil, vectors...)
	size := currentDataEntries(t, client, setup)[0].DataFile().FileSizeBytes()
	config := Config{TargetFileSizeBytes: size * 7 / 2, MinInputFiles: 3, MaxCommitRetries: 3, ApplyDeletes: true, DeleteRatioThresholdPercent: 30,
		SpatialClustering: true, CompactMaxInputBytes: size * 8}
	for job := range 5 {
		commitGeoChange(t, fs, client, setup, late[6*job:6*job+6], nil)
		want := geoLiveRows(t, client, setup)
		result, _ := runTiers(t, client, setup, config)
		if job == 0 && (!strings.HasSuffix(result, leftForNextRun) || strings.Contains(result, "spatial tiers")) {
			t.Errorf("%q, want bins left and no tier merge", result)
		}
		if got := geoLiveRows(t, client, setup); got != want {
			t.Errorf("job %d: %d live rows, want %d", job, got, want)
		}
	}
	for _, e := range currentDataEntries(t, client, setup) {
		for _, f := range old {
			if path.Base(e.DataFile().FilePath()) == f.Name {
				t.Errorf("%s still waits after five jobs", f.Name)
			}
		}
	}
}

// touchTierPlan takes out detection's cached answer, as a commit does.
func touchTierPlan(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) {
	t.Helper()
	if err := s3tables.MutateCatalogEntry(context.Background(), client, path.Join(s3tables.TablesPath, setup.BucketName, setup.tablePath()), nil, dropCachedCompactionPlan); err != nil {
		t.Fatal(err)
	}
}

// A plan reads a bounded number of footers, then leaves out the files that need one all at once; the next goes on. With
// the memory full, files that pay are still merged, only not remembered, and the plan is not made again at once.
func TestTierPlanReadsABoundedNumberOfFooters(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	// each file in a group of six over its own area: every group pays, and no file is in two
	var files []geoFile
	groups := maxFooterReadsPerPlan/6 + 4
	for i := range groups * 6 {
		g := i / 6
		x, y := float64(g%10)*30-150, float64(g/10)*20-60
		var rows []geoRow
		for j := range 40 {
			rows = append(rows, geoRow{ID: int64(i*40 + j), Geom: wkbPoint(x+float64(j%8), y+float64(j/8))})
		}
		files = append(files, geoFile{Name: fmt.Sprintf("g%03d.parquet", i), Rows: rows})
	}
	populateGeoTable(t, fs, setup, files, geoTableOptions{})
	entries := currentDataEntries(t, client, setup)
	config := Config{SpatialClustering: true, TargetFileSizeBytes: 1 << 10}
	plan := &compactionRewritePlan{strategy: rewriteStrategySpatial, spatial: &spatialPlan{fieldID: geoTestGeomField, column: "geom", geographic: true, tiers: resolveSpatialTiers(config)}}
	plan.spatial.tiers.minGain = 0.01
	plan.layGrid(entries)
	specs := map[int]iceberg.PartitionSpec{0: *iceberg.UnpartitionedSpec}
	run := func(memoryFull bool) *keyRangeSource {
		source := newKeyRangeSource(client, setup.BucketName, setup.tablePath(), setup.dataPath(), entries, nil)
		source.load(context.Background(), plan.spatial.grid, time.Now())
		for i := 0; memoryFull && i < maxRememberedFiles; i++ {
			source.remembered.Files[fmt.Sprint("other", i)] = [3]int64{}
		}
		if bins := planTierBins(context.Background(), entries, plan, specs, config, source); len(bins) != 1 || len(bins[0].Entries) < 6 {
			t.Errorf("memory full %v: %d sets, want one of the files that were read", memoryFull, len(bins))
		}
		return source
	}
	first := run(false)
	if first.reads > maxFooterReadsPerPlan || len(first.added) != first.reads {
		t.Errorf("%d footers read, %d remembered", first.reads, len(first.added))
	}
	if first.spent && first.recheck.After(time.Now()) {
		t.Errorf("the next plan waits until %v, with files left to read", first.recheck)
	}
	full := run(true)
	if len(full.added) != 0 {
		t.Errorf("%d files remembered with no room", len(full.added))
	}
	if full.spent && full.recheck.Before(time.Now().Add(time.Hour)) {
		t.Errorf("the next plan reads the same footers again at %v", full.recheck)
	}
	if budget := newKeyRangeSource(client, setup.BucketName, setup.tablePath(), setup.dataPath(), entries, nil); true {
		budget.load(context.Background(), plan.spatial.grid, time.Now())
		budget.reads = maxFooterReadsPerPlan
		if bins := planTierBins(context.Background(), entries, plan, specs, config, budget); len(bins) != 0 || !budget.spent || budget.recheck.IsZero() {
			t.Errorf("no footers left: %d sets, spent %v, recheck %v", len(bins), budget.spent, budget.recheck)
		}
	}
	// files that cannot be read are not read again at once
	for _, f := range files {
		fs.putEntry(dvTestDataDir, f.Name, &filer_pb.Entry{Name: f.Name, Content: []byte("not a parquet file")})
	}
	reads := 0
	for pass := range 2 { // the second goes on to the files the first had no reads left for
		broken := newKeyRangeSource(client, setup.BucketName, setup.tablePath(), setup.dataPath(), entries, nil)
		if bins := planTierBins(context.Background(), entries, plan, specs, config, broken); len(bins) != 0 || broken.reads == 0 {
			t.Errorf("broken files: %d sets, %d reads", len(bins), broken.reads)
		}
		if again := broken.recheck.Before(time.Now().Add(time.Hour)); again != (pass == 0) {
			t.Errorf("broken files, pass %d: recheck %v", pass, broken.recheck)
		}
		broken.save(context.Background())
		reads += broken.reads
	}
	if reads > len(files) {
		t.Errorf("%d reads of %d broken files", reads, len(files))
	}
}

// What the tiers write for what arrives: a large sorted table that takes small appends is not rewritten for each of them,
// and with the default sizes files past the target size are merged at all. A lookup stays at a few files in both.
func TestSpatialTiersWriteAmplification(t *testing.T) {
	_, client := startFakeFiler(t)
	const pointsPerMB = 2
	for _, tc := range []struct {
		name                   string
		imported, append, runs int // MB, MB, appends
		target                 int64
		rewritten, opened      float64 // at most, times what was appended; files a lookup opens
	}{
		{"4 MB appends over 12.8 GB", 12800, 4, 100, 128, 3, 14},
		{"16 MB appends over 12.8 GB", 12800, 16, 100, 128, 8, 14},
		{"appends of the default target size", 0, 256, 60, 256, 8, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := rand.New(rand.NewSource(1))
			key := func() int64 {
				return int64(hilbertIndex(hilbertOrder, gridCell(r.Float64()*20-10, -180, 180), gridCell(r.Float64()*10-5, -90, 90)))
			}
			points := func(mb int) (keys []int64) {
				for range mb * pointsPerMB {
					keys = append(keys, key())
				}
				return keys
			}
			config := Config{SpatialClustering: true, TargetFileSizeBytes: tc.target << 20}
			plan := &compactionRewritePlan{strategy: rewriteStrategySpatial, fullBins: true, spatial: &spatialPlan{fieldID: 2, column: "geom", geographic: true, tiers: resolveSpatialTiers(config)}}
			plan.layGrid(nil)
			live, merges := map[string][]int64{}, 0
			write := func(keys []int64) { // one merge's output, or an append, in files of the target size
				slices.Sort(keys)
				merges++
				n := max(1, (len(keys)/pointsPerMB+int(tc.target)/2)/int(tc.target))
				for i := range n {
					part := keys[len(keys)*i/n : len(keys)*(i+1)/n]
					live[formatSpatialFileName(plan.spatial.grid, keyRange{lo: part[0], hi: part[len(part)-1], merge: fmt.Sprintf("%d-ab-0", merges)}, i)] = slices.Clone(part)
				}
			}
			if tc.imported > 0 {
				write(points(tc.imported))
			}
			rewritten := 0
			for range tc.runs {
				write(points(tc.append))
				var entries []iceberg.ManifestEntry
				for _, name := range slices.Sorted(maps.Keys(live)) {
					df, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "s3://b/ns/t/data/"+name, iceberg.ParquetFile, nil, nil, nil, 1, int64(len(live[name]))<<20/pointsPerMB)
					if err != nil {
						t.Fatal(err)
					}
					id := int64(1)
					entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &id, nil, nil, df.Build()))
				}
				bins := buildPlannedCompactionBins(entries, config.TargetFileSizeBytes, 10, nil, plan)
				if len(bins) == 0 {
					bins = planTierBins(context.Background(), entries, plan, nil, config, newKeyRangeSource(client, "b", "ns/t", "ns/t", entries, nil))
				}
				for _, bin := range bins {
					var keys []int64
					for _, e := range bin.Entries {
						name := path.Base(e.DataFile().FilePath())
						keys = append(keys, live[name]...)
						delete(live, name)
					}
					rewritten += len(keys) / pointsPerMB
					write(keys)
				}
			}
			opened := 0
			for range 500 {
				k := key()
				for _, keys := range live {
					if keys[0] <= k && k <= keys[len(keys)-1] {
						opened++
					}
				}
			}
			times, files := float64(rewritten)/float64(tc.runs*tc.append), float64(opened)/500
			t.Logf("rewritten x%.1f, %.1f files opened", times, files)
			if times > tc.rewritten || files > tc.opened {
				t.Errorf("rewritten x%.1f and %.1f files opened, want at most x%.0f and %.0f", times, files, tc.rewritten, tc.opened)
			}
		})
	}
}

// geoLiveRows is the rows of the live data files less the live deletion vectors.
func geoLiveRows(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) (rows int64) {
	t.Helper()
	data, deletes := liveFiles(t, client, setup)
	for _, df := range data {
		rows += df.Count()
	}
	for _, df := range deletes {
		rows -= df.Count()
	}
	return rows
}

// A row that another writer deletes while a tier merge runs stays deleted: the merge is refused, and tried again later.
func TestCompactSpatialTiersRefusesADeleteDuringTheMerge(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	populateGeoTable(t, fs, setup, scatteredGeoFiles(8, 500, 11), geoTableOptions{})
	var head int64
	_, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), tierTestConfig, func(int, int) {
		commitGeoChange(t, fs, client, setup, nil, nil, putDeletionVector(t, fs, setup, "dv.puffin", setup.fileRef("data", "s01.parquet"), 0, 1))
		head = currentTableMetadata(t, client, setup).CurrentSnapshot().SnapshotID
	})
	if !errors.Is(err, errStalePlan) {
		t.Fatalf("err = %v, want errStalePlan", err)
	}
	if got := currentTableMetadata(t, client, setup).CurrentSnapshot().SnapshotID; got != head {
		t.Error("a refused merge moved the head")
	}
	for _, e := range fs.listDir(dvTestDataDir) {
		if strings.HasPrefix(e.Name, "spatial-v1-") {
			t.Errorf("a refused merge left %s behind", e.Name)
		}
	}
	if tierEligible(t, client, setup, tierTestConfig) {
		t.Error("eligible again right after its commit was refused")
	}
}

// A worker stopped while it reads the files of one partition counts for that one, not for the next in the plan.
func TestCompactSpatialTiersCountsAStopOnce(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	files := scatteredGeoFiles(16, 500, 9)
	today := int32(time.Now().UTC().Unix() / 86400)
	for i := range files {
		files[i].Day = today - 10 + int32(i/8)
	}
	populateGeoTable(t, fs, setup, files, geoTableOptions{dayPartitioned: true})
	if !tierEligible(t, client, setup, tierTestConfig) { // reads the footers
		t.Fatal("not eligible")
	}
	stopped, stop := context.WithCancel(context.Background())
	defer stop()
	seen := map[string]int{}
	fs.beforeLookup = func(_ *fakeFilerServer, req *filer_pb.LookupDirectoryEntryRequest) {
		// the plan looks at no data file again: the first is an input of the first merge
		if req.Directory == dvTestDataDir {
			seen[req.Name]++
			stop()
		}
	}
	if _, _, err := NewHandler(nil).compactDataFiles(stopped, client, setup.BucketName, setup.tablePath(), tierTestConfig, nil); err == nil {
		t.Fatal("a stopped run ended well")
	}
	fs.beforeLookup = nil
	if len(seen) == 0 {
		t.Fatal("no input was read: this checks nothing")
	}
	m := parseTierMemory(fs.getEntry(path.Join(s3tables.TablesPath, setup.BucketName, setup.Namespace), setup.TableName))
	if len(m.Stops) != 1 || len(m.Held) != 0 {
		t.Errorf("%d partitions counted as stopped and %d held, want 1 and 0", len(m.Stops), len(m.Held))
	}
}

// partitionedOverlaps is a table of day partitions with six files each that lie over each other.
func partitionedOverlaps(t *testing.T, fs *fakeFilerServer, partitions int) []geoFile {
	t.Helper()
	files := scatteredGeoFiles(6*partitions, 40, 4)
	first := int32(time.Now().UTC().Unix()/86400) - int32(partitions) - 10
	for i := range files {
		files[i].Name = fmt.Sprintf("p%03d.parquet", i)
		files[i].Day = first + int32(i/6)
		for j := range files[i].Rows {
			files[i].Rows[j].Geom = wkbPoint(float64(j%8), float64(j/8))
		}
	}
	populateGeoTable(t, fs, tierTestSetup, files, geoTableOptions{dayPartitioned: true})
	return files
}

// A plan that found a merge counts although it had no reads left for the other partitions.
func TestTierPlanWithFootersLeftIsEligible(t *testing.T) {
	fs, client := startFakeFiler(t)
	partitionedOverlaps(t, fs, maxFooterReadsPerPlan/6+4)
	config := tierTestConfig
	config.TargetFileSizeBytes = 1 << 10
	if !tierEligible(t, client, tierTestSetup, config) {
		t.Error("not eligible")
	}
}

// With no room to remember a footer, the partitions behind those that take all the reads of a plan still get theirs.
func TestTierPlanGoesOnWithTheMemoryFull(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	partitions := maxFooterReadsPerPlan/6 + 2
	files := partitionedOverlaps(t, fs, partitions)
	for _, f := range files[:6*(partitions-1)] {
		fs.putEntry(dvTestDataDir, f.Name, &filer_pb.Entry{Name: f.Name, Content: []byte("not a parquet file")})
	}
	entries := currentDataEntries(t, client, setup)
	state, err := loadCurrentMetadata(context.Background(), client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatal(err)
	}
	config := tierTestConfig
	config.TargetFileSizeBytes = 1 << 10
	plan := &compactionRewritePlan{strategy: rewriteStrategySpatial, spatial: &spatialPlan{fieldID: geoTestGeomField, column: "geom", geographic: true, tiers: resolveSpatialTiers(config)}}
	plan.layGrid(entries)
	for pass, want := range []int{0, 1, 1} { // the job after a plan that found something finds it too
		source := newKeyRangeSource(client, setup.BucketName, setup.tablePath(), setup.dataPath(), entries, nil)
		source.load(context.Background(), plan.spatial.grid, time.Now())
		for i := range maxRememberedFiles {
			source.remembered.Files[fmt.Sprint("other", i)] = [3]int64{}
		}
		if bins := planTierBins(context.Background(), entries, plan, specByID(state.Metadata), config, source); len(bins) != want {
			t.Errorf("pass %d: %d sets after %d reads, want %d", pass, len(bins), source.reads, want)
		}
		if pass == 0 && !source.replan {
			t.Error("a footer could not be read and the cached answer stays")
		}
		source.save(context.Background())
	}
}

// A partition the merge would refuse takes no part of the run, nor is it read.
func TestTierPlanLeavesOutRefusedPartitions(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	partitionedOverlaps(t, fs, 2)
	entries := currentDataEntries(t, client, setup)
	state, err := loadCurrentMetadata(context.Background(), client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatal(err)
	}
	config := tierTestConfig
	config.TargetFileSizeBytes = 1 << 10
	plan := &compactionRewritePlan{strategy: rewriteStrategySpatial, spatial: &spatialPlan{fieldID: geoTestGeomField, column: "geom", geographic: true, tiers: resolveSpatialTiers(config)}}
	plan.layGrid(entries)
	source := newKeyRangeSource(client, setup.BucketName, setup.tablePath(), setup.dataPath(), entries, nil)
	lost := partitionKey(entries[0].DataFile().Partition())
	source.refused = func(bin compactionBin) error {
		if bin.PartitionKey == lost {
			return errors.New("lost")
		}
		return nil
	}
	bins := planTierBins(context.Background(), entries, plan, specByID(state.Metadata), config, source)
	if len(bins) != 1 || bins[0].PartitionKey == lost || source.reads != 6 {
		t.Errorf("%d sets after %d reads, want the one of the other partition after 6", len(bins), source.reads)
	}
}

// A worker stopped in the second partition of a run does not count for the first, whose merge had ended.
func TestCompactSpatialTiersCountsAStopForThePartitionItWasAt(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	files := scatteredGeoFiles(16, 500, 9)
	today := int32(time.Now().UTC().Unix() / 86400)
	partition := map[string]int{}
	for i := range files {
		files[i].Day = today - 10 + int32(i/8)
		partition[files[i].Name] = i / 8
	}
	populateGeoTable(t, fs, setup, files, geoTableOptions{dayPartitioned: true})
	if !tierEligible(t, client, setup, tierTestConfig) { // reads the footers
		t.Fatal("not eligible")
	}
	stopped, stop := context.WithCancel(context.Background())
	defer stop()
	seen := map[int]bool{}
	fs.beforeLookup = func(_ *fakeFilerServer, req *filer_pb.LookupDirectoryEntryRequest) {
		if p, ok := partition[req.Name]; ok && req.Directory == dvTestDataDir {
			if seen[p] = true; len(seen) == 2 {
				stop()
			}
		}
	}
	if _, _, err := NewHandler(nil).compactDataFiles(stopped, client, setup.BucketName, setup.tablePath(), tierTestConfig, nil); err == nil {
		t.Fatal("a stopped run ended well")
	}
	fs.beforeLookup = nil
	m := parseTierMemory(fs.getEntry(path.Join(s3tables.TablesPath, setup.BucketName, setup.Namespace), setup.TableName))
	if len(seen) != 2 || len(m.Stops) != 1 || len(m.Held) != 0 {
		t.Errorf("%d partitions read, %d counted as stopped, %d held; want 2, 1 and 0", len(seen), len(m.Stops), len(m.Held))
	}
}

// A run cancelled between two merges counts against the partition that was next, not the one that was merged.
func TestCompactSpatialTiersCountsAStopBetweenMergesForTheNext(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	files := scatteredGeoFiles(16, 500, 9)
	today := int32(time.Now().UTC().Unix() / 86400)
	for i := range files {
		files[i].Day = today - 10 + int32(i/8)
	}
	populateGeoTable(t, fs, setup, files, geoTableOptions{dayPartitioned: true})
	if !tierEligible(t, client, setup, tierTestConfig) { // reads the footers
		t.Fatal("not eligible")
	}
	stops := func() map[string]int {
		return parseTierMemory(fs.getEntry(path.Join(s3tables.TablesPath, setup.BucketName, setup.Namespace), setup.TableName)).Stops
	}
	// the first run is stopped in the first merge, the second right after it
	stopped, stop := context.WithCancel(context.Background())
	defer stop()
	fs.beforeLookup = func(_ *fakeFilerServer, req *filer_pb.LookupDirectoryEntryRequest) {
		if req.Directory == dvTestDataDir {
			stop()
		}
	}
	if _, _, err := NewHandler(nil).compactDataFiles(stopped, client, setup.BucketName, setup.tablePath(), tierTestConfig, nil); err == nil {
		t.Fatal("a stopped run ended well")
	}
	fs.beforeLookup = nil
	first := stops()
	between, stopBetween := context.WithCancel(context.Background())
	defer stopBetween()
	if _, _, err := NewHandler(nil).compactDataFiles(between, client, setup.BucketName, setup.tablePath(), tierTestConfig, func(int, int) { stopBetween() }); err == nil {
		t.Fatal("a stopped run ended well")
	}
	second := stops()
	if len(first) != 1 || len(second) != 2 {
		t.Fatalf("stops %v, then %v; want one partition, then both", first, second)
	}
	for group, n := range second {
		if n != 1 {
			t.Errorf("partition %s counted %d times", group, n)
		}
	}
}

// A job that cannot read the footers detection planned with takes the cached answer out: no snapshot would.
func TestTierJobThatCannotReadAFooterIsNotEligibleAgain(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tierTestSetup
	files := scatteredGeoFiles(8, 500, 11)
	populateGeoTable(t, fs, setup, files, geoTableOptions{})
	if !tierEligible(t, client, setup, tierTestConfig) {
		t.Fatal("not eligible")
	}
	// what detection read was not remembered
	if err := s3tables.MutateCatalogEntry(context.Background(), client, path.Join(s3tables.TablesPath, setup.BucketName, setup.tablePath()), nil, func(entry *filer_pb.Entry) error {
		delete(entry.Extended, extendedKeyCompactionKeyRanges)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		fs.putEntry(dvTestDataDir, f.Name, &filer_pb.Entry{Name: f.Name, Content: []byte("not a parquet file")})
	}
	if !tierEligible(t, client, setup, tierTestConfig) {
		t.Fatal("the cached answer was not read: this checks nothing")
	}
	if result, metrics := runTiers(t, client, setup, tierTestConfig); len(metrics) != 0 {
		t.Fatalf("result %q, metrics %v; want nothing merged", result, metrics)
	}
	if tierEligible(t, client, setup, tierTestConfig) {
		t.Error("eligible again with footers that cannot be read")
	}
}
