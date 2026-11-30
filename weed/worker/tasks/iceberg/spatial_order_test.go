package iceberg

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/parquet-go/parquet-go"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/twpayne/go-geom/encoding/wkb"
)

// The spatial order of a compacted geometry table (spatial_order.go).

func TestHilbertIndexIsACurve(t *testing.T) {
	for order := uint(1); order <= 6; order++ {
		n := uint64(1) << order
		cells := make(map[uint64][2]uint64, n*n)
		for x := uint64(0); x < n; x++ {
			for y := uint64(0); y < n; y++ {
				d := hilbertIndex(order, x, y)
				if d >= n*n {
					t.Fatalf("order %d: index %d of (%d, %d) out of range", order, d, x, y)
				}
				if prev, dup := cells[d]; dup {
					t.Fatalf("order %d: index %d for (%d, %d) and %v", order, d, x, y, prev)
				}
				cells[d] = [2]uint64{x, y}
			}
		}
		for d := uint64(1); d < n*n; d++ {
			a, b := cells[d-1], cells[d]
			dx, dy := int64(a[0])-int64(b[0]), int64(a[1])-int64(b[1])
			if dx*dx+dy*dy != 1 {
				t.Fatalf("order %d: steps %d -> %d jump from %v to %v", order, d-1, d, a, b)
			}
		}
	}
	// the key of the full order fits a positive int64
	if top := hilbertIndex(hilbertOrder, 1<<hilbertOrder-1, 0); top > math.MaxInt64 || int64(top) < 0 {
		t.Fatalf("a %d-bit key %d does not fit a positive int64", 2*hilbertOrder, top)
	}
}

func TestGridCellClamps(t *testing.T) {
	const last = uint64(1)<<hilbertOrder - 1
	for _, tc := range []struct {
		v, lo, hi float64
		want      uint64
	}{{-180, -180, 180, 0}, {180, -180, 180, last}, {500, -180, 180, last}, {-500, -180, 180, 0},
		{0, -180, 180, 1 << (hilbertOrder - 1)}, {5, 5, 5, 0}, {math.NaN(), 0, 1, 0}} {
		if got := gridCell(tc.v, tc.lo, tc.hi); got != tc.want {
			t.Errorf("gridCell(%g, %g, %g) = %d, want %d", tc.v, tc.lo, tc.hi, got, tc.want)
		}
	}
}

func spatialTestMeta(t *testing.T, version int, fields []iceberg.NestedField, sortOrder table.SortOrder, props iceberg.Properties) table.Metadata {
	t.Helper()
	p := iceberg.Properties{"format-version": fmt.Sprint(version)}
	for k, v := range props {
		p[k] = v
	}
	meta, err := table.NewMetadata(iceberg.NewSchema(0, fields...), iceberg.UnpartitionedSpec, sortOrder, "s3://tb/ns/t", p)
	if err != nil {
		t.Fatalf("metadata: %v", err)
	}
	return meta
}

func TestResolveSpatialPlan(t *testing.T) {
	id := iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64}
	geom := iceberg.NestedField{ID: 2, Name: "geom", Type: iceberg.GeometryType{}}
	other := iceberg.NestedField{ID: 3, Name: "footprint", Type: iceberg.GeometryType{}}
	feet, _ := iceberg.GeometryTypeOf("EPSG:2913")
	wgs84, _ := iceberg.GeometryTypeOf("EPSG:4326")
	byID, err := table.NewSortOrder(1, []table.SortField{{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortASC, NullOrder: table.NullsFirst}})
	if err != nil {
		t.Fatal(err)
	}
	on := Config{SpatialClustering: true}
	for _, tc := range []struct {
		name       string
		config     Config
		version    int
		fields     []iceberg.NestedField
		sortOrder  table.SortOrder
		props      iceberg.Properties
		wantColumn string
		geographic bool
	}{
		{"one geometry column", on, 3, []iceberg.NestedField{id, geom}, table.UnsortedSortOrder, nil, "geom", true},
		{"disabled for the job", Config{}, 3, []iceberg.NestedField{id, geom}, table.UnsortedSortOrder, nil, "", false},
		{"no geometry", on, 3, []iceberg.NestedField{id}, table.UnsortedSortOrder, nil, "", false},
		{"a declared sort order is honoured", on, 3, []iceberg.NestedField{id, geom}, byID, nil, "", false},
		{"two geometry columns, none named", on, 3, []iceberg.NestedField{id, geom, other}, table.UnsortedSortOrder, nil, "", false},
		{"two geometry columns, one named", on, 3, []iceberg.NestedField{id, geom, other}, table.UnsortedSortOrder, iceberg.Properties{tablePropSpatialColumn: "footprint"}, "footprint", true},
		{"opted out", on, 3, []iceberg.NestedField{id, geom}, table.UnsortedSortOrder, iceberg.Properties{tablePropSpatialColumn: "none"}, "", false},
		{"opted out with false", on, 3, []iceberg.NestedField{id, geom}, table.UnsortedSortOrder, iceberg.Properties{tablePropSpatialColumn: "FALSE"}, "", false},
		{"a projected CRS", on, 3, []iceberg.NestedField{id, {ID: 2, Name: "geom", Type: feet}}, table.UnsortedSortOrder, nil, "geom", false},
		{"EPSG:4326 is lon/lat", on, 3, []iceberg.NestedField{id, {ID: 2, Name: "geom", Type: wgs84}}, table.UnsortedSortOrder, nil, "geom", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := resolveSpatialPlan(tc.config, spatialTestMeta(t, tc.version, tc.fields, tc.sortOrder, tc.props))
			if tc.wantColumn == "" {
				if plan != nil {
					t.Fatalf("plan %+v, want none", *plan)
				}
				return
			}
			if plan == nil || plan.column != tc.wantColumn || plan.geographic != tc.geographic {
				t.Fatalf("plan %+v, want column %q geographic %v", plan, tc.wantColumn, tc.geographic)
			}
		})
	}
	// below v3 there is no geometry type to find: a v2 table never resolves a plan
	meta := spatialTestMeta(t, 2, []iceberg.NestedField{id, {ID: 2, Name: "geom", Type: iceberg.PrimitiveTypes.Binary}}, table.UnsortedSortOrder, nil)
	if plan := resolveSpatialPlan(on, meta); plan != nil {
		t.Fatalf("v2 table: plan %+v", *plan)
	}
}

// scatteredGeoFiles: n files of points spread over the whole of [-10, 10] x [-5, 5] each, as scattered appends are.
func scatteredGeoFiles(n, rowsPerFile int, seed int64) []geoFile {
	r := rand.New(rand.NewSource(seed))
	var files []geoFile
	id := int64(0)
	for f := 0; f < n; f++ {
		var rows []geoRow
		for i := 0; i < rowsPerFile; i++ {
			rows = append(rows, geoRow{ID: id, Geom: wkbPoint(r.Float64()*20-10, r.Float64()*10-5)})
			id++
		}
		files = append(files, geoFile{Name: fmt.Sprintf("s%02d.parquet", f), Rows: rows})
	}
	return files
}

type spatialOutputRow struct {
	ID    int64  `parquet:"id"`
	Geom  []byte `parquet:"geom,optional"`
	RowID *int64 `parquet:"_row_id,optional"`
}

func readSpatialOutput(t *testing.T, data []byte) []spatialOutputRow {
	t.Helper()
	rows, err := parquet.Read[spatialOutputRow](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("read output: %v", err)
	}
	return rows
}

func keyOfWKB(t *testing.T, b []byte, extent geoBox4) int64 {
	t.Helper()
	if b == nil {
		return spatialKeyNone
	}
	g, err := wkb.Unmarshal(b)
	if err != nil {
		return spatialKeyNone
	}
	bb := g.Bounds()
	return int64(hilbertIndex(hilbertOrder, gridCell((bb.Min(0)+bb.Max(0))/2, extent.xmin, extent.xmax), gridCell((bb.Min(1)+bb.Max(1))/2, extent.ymin, extent.ymax)))
}

func TestCompactWritesGeometryInSpatialOrder(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "geo"}
	files := scatteredGeoFiles(6, 400, 58)
	before := populateGeoTable(t, fs, setup, files, geoTableOptions{})
	result := compactGeo(t, client, setup, Config{SpatialClustering: true, RowGroupRowLimit: 100, SortBufferRows: minSortBufferRows})
	if !strings.Contains(result, "compacted 6 files into 1") || !strings.Contains(result, "spatial (geom)") {
		t.Fatalf("result %q", result)
	}
	after := currentTableMetadata(t, client, setup)
	snap := assertRowLineageCommitted(t, before, after)
	if snap.Summary.Properties["rewrite-strategy"] != "spatial" || snap.Summary.Properties["spatial-column"] != "geom" {
		t.Errorf("snapshot summary %v", snap.Summary.Properties)
	}
	outputs := compactedFiles(t, fs, setup)
	if len(outputs) != 1 {
		t.Fatalf("%d compacted files, want 1", len(outputs))
	}
	for name, data := range outputs {
		f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := f.Schema().Lookup(spatialKeyColumn); ok {
			t.Errorf("%s: the sort key column was written", name)
		}
		if crs, ok := footerGeometryCRS(t, data, "geom"); !ok || crs != "" {
			t.Errorf("%s: geometry CRS %q (geometry %v), want none", name, crs, ok)
		}
		rows := readSpatialOutput(t, data)
		if len(rows) != 2400 {
			t.Fatalf("%s: %d rows, want 2400", name, len(rows))
		}
		world := geoBox4{-180, -90, 180, 90}
		descending := 0
		for i := 1; i < len(rows); i++ {
			if keyOfWKB(t, rows[i].Geom, world) < keyOfWKB(t, rows[i-1].Geom, world) {
				descending++
			}
		}
		if descending != 0 {
			t.Errorf("%s: %d descending steps in the spatial key over %d rows", name, descending, len(rows))
		}
		// every row keeps the _row_id inheritance gave it: one manifest per file, so id i has row id i
		for _, r := range rows {
			if r.RowID == nil || *r.RowID != r.ID {
				t.Fatalf("%s: row %d has _row_id %v, want %d", name, r.ID, r.RowID, r.ID)
			}
		}
		// the row groups tile the extent: on average each covers a small part of it
		rgs := f.Metadata().RowGroups
		if len(rgs) < 20 {
			t.Fatalf("%s: %d row groups, want 24 of 100 rows", name, len(rgs))
		}
		var share float64
		for _, rg := range rgs {
			for _, c := range rg.Columns {
				if strings.Join(c.MetaData.PathInSchema, ".") != "geom" {
					continue
				}
				bb := c.MetaData.GeospatialStatistics.BBox
				share += (bb.XMax - bb.XMin) * (bb.YMax - bb.YMin) / 200
			}
		}
		if avg := share / float64(len(rgs)); avg > 0.15 {
			t.Errorf("%s: a row group covers %.0f%% of the extent on average; in spatial order it is a few percent", name, 100*avg)
		}
	}
	geo, _ := compactedGeoBounds(t, client, setup)
	for p, b := range geo {
		if b == nil || b.xmin < -10 || b.xmax > 10 || b.ymin < -5 || b.ymax > 5 {
			t.Errorf("%s: geometry bound %v, want one inside the data's extent", p, b)
		}
	}
}

// The control: the same table bin-packed (spatial clustering off) keeps the input order, and its row groups each span
// most of the extent.
func TestCompactWithoutSpatialClusteringKeepsInputOrder(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "geo"}
	populateGeoTable(t, fs, setup, scatteredGeoFiles(6, 400, 58), geoTableOptions{})
	result := compactGeo(t, client, setup, Config{SpatialClustering: false, RowGroupRowLimit: 100})
	if strings.Contains(result, "spatial") {
		t.Fatalf("result %q", result)
	}
	for name, data := range compactedFiles(t, fs, setup) {
		rows := readSpatialOutput(t, data)
		world := geoBox4{-180, -90, 180, 90}
		descending := 0
		for i := 1; i < len(rows); i++ {
			if keyOfWKB(t, rows[i].Geom, world) < keyOfWKB(t, rows[i-1].Geom, world) {
				descending++
			}
		}
		if descending < len(rows)/4 {
			t.Errorf("%s: only %d descending steps: the control is ordered, so the test cannot tell", name, descending)
		}
	}
}

// Rows without a usable geometry (null, unparseable) sort after every other row, and are all kept.
func TestCompactSpatialOrderPutsUnkeyedRowsLast(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "geo"}
	files := scatteredGeoFiles(3, 50, 7)
	files[1].Rows = append(files[1].Rows, geoRow{ID: 1000, Geom: nil}, geoRow{ID: 1001, Geom: []byte("garbage")})
	populateGeoTable(t, fs, setup, files, geoTableOptions{})
	compactGeo(t, client, setup, Config{SpatialClustering: true})
	for name, data := range compactedFiles(t, fs, setup) {
		rows := readSpatialOutput(t, data)
		if len(rows) != 152 {
			t.Fatalf("%s: %d rows, want 152", name, len(rows))
		}
		tail := map[int64]bool{rows[len(rows)-1].ID: true, rows[len(rows)-2].ID: true}
		if !tail[1000] || !tail[1001] {
			t.Errorf("%s: last rows %d, %d; want the null and the unparseable one", name, rows[len(rows)-2].ID, rows[len(rows)-1].ID)
		}
	}
}

// A projected CRS lays the grid over the files' bounds; without any bound the bin is bin-packed, rows intact.
func TestCompactSpatialProjectedCRS(t *testing.T) {
	feet, err := iceberg.GeometryTypeOf("EPSG:2913")
	if err != nil {
		t.Fatal(err)
	}
	projected := func(noBounds bool) []geoFile {
		r := rand.New(rand.NewSource(3))
		var files []geoFile
		id := int64(0)
		for f := 0; f < 4; f++ {
			var rows []geoRow
			for i := 0; i < 200; i++ {
				rows = append(rows, geoRow{ID: id, Geom: wkbPoint(7.6e6+r.Float64()*1e5, 6.8e5+r.Float64()*1e5)})
				id++
			}
			files = append(files, geoFile{Name: fmt.Sprintf("p%d.parquet", f), Rows: rows, NoBounds: noBounds})
		}
		return files
	}
	for _, noBounds := range []bool{false, true} {
		t.Run(fmt.Sprintf("noBounds=%v", noBounds), func(t *testing.T) {
			fs, client := startFakeFiler(t)
			setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "geo"}
			populateGeoTable(t, fs, setup, projected(noBounds), geoTableOptions{icebergType: feet, parquetCRS: "EPSG:2913"})
			compactGeo(t, client, setup, Config{SpatialClustering: true})
			for name, data := range compactedFiles(t, fs, setup) {
				rows := readSpatialOutput(t, data)
				if len(rows) != 800 {
					t.Fatalf("%s: %d rows, want 800", name, len(rows))
				}
				extent := geoBox4{math.Inf(1), math.Inf(1), math.Inf(-1), math.Inf(-1)}
				for _, r := range rows {
					g, _ := wkb.Unmarshal(r.Geom)
					b := g.Bounds()
					extent = extent.union(geoBox4{b.Min(0), b.Min(1), b.Max(0), b.Max(1)})
				}
				descending := 0
				for i := 1; i < len(rows); i++ {
					if keyOfWKB(t, rows[i].Geom, extent) < keyOfWKB(t, rows[i-1].Geom, extent) {
						descending++
					}
				}
				if !noBounds && descending != 0 {
					t.Errorf("%s: %d descending steps over the files' extent", name, descending)
				}
				if noBounds && descending == 0 {
					t.Errorf("%s: sorted although no file had a bound to lay the grid over", name)
				}
			}
		})
	}
}

// A bin's files are listed by the Hilbert key of their bound's centre.
func TestSpatialFileOrder(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "geo"}
	centres := [][2]float64{{50, 50}, {-50, -50}, {50, -50}, {-50, 50}, {0, 0}}
	var files []geoFile
	for i, c := range centres {
		files = append(files, geoFile{Name: fmt.Sprintf("c%d.parquet", i), Rows: []geoRow{{int64(i), wkbBox(c[0]-1, c[1]-1, c[0]+1, c[1]+1)}}})
	}
	populateGeoTable(t, fs, setup, files, geoTableOptions{})
	entries := currentDataEntries(t, client, setup)
	plan := &spatialPlan{fieldID: geoTestGeomField, column: "geom", geographic: true}
	order := spatialFileOrder(plan, entries)
	if order == nil {
		t.Fatal("no spatial file order although every file has a bound")
	}
	order.sortEntries(entries)
	world := geoBox4{-180, -90, 180, 90}
	var keys []int64
	for _, e := range entries {
		b, _ := entryGeoBox(e, geoTestGeomField)
		keys = append(keys, int64(hilbertIndex(hilbertOrder, gridCell((b.xmin+b.xmax)/2, world.xmin, world.xmax), gridCell((b.ymin+b.ymax)/2, world.ymin, world.ymax))))
	}
	if !sort.SliceIsSorted(keys, func(i, j int) bool { return keys[i] < keys[j] }) {
		t.Errorf("files not in key order: %v", keys)
	}
	// a file without a geometry bound leaves the table's own order in place
	files[2].NoBounds = true
	fs2, client2 := startFakeFiler(t)
	populateGeoTable(t, fs2, setup, files, geoTableOptions{})
	if o := spatialFileOrder(plan, currentDataEntries(t, client2, setup)); o != nil {
		t.Error("a spatial file order although one file has no bound")
	}
}

// Under a spatial plan, delete-heavy files pack in the Hilbert order of their geometry bounds, like any other bin.
func TestDeleteHeavyBinsFollowSpatialOrder(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "geo"}
	centres := [][2]float64{{50, 50}, {-50, -50}, {50, -50}, {-50, 50}, {0, 0}}
	var files []geoFile
	for i, c := range centres {
		box := wkbBox(c[0]-1, c[1]-1, c[0]+1, c[1]+1)
		files = append(files, geoFile{Name: fmt.Sprintf("c%d.parquet", i), Rows: []geoRow{{int64(2 * i), box}, {int64(2*i + 1), box}}})
	}
	populateGeoTable(t, fs, setup, files, geoTableOptions{})
	entries := currentDataEntries(t, client, setup)
	dvs := &deletionVectorSet{cardinality: map[string]int64{}}
	for _, e := range entries {
		key, err := normalizeIcebergPath(e.DataFile().FilePath(), setup.BucketName, setup.tablePath())
		if err != nil {
			t.Fatal(err)
		}
		dvs.cardinality[key] = 1
	}
	world := geoBox4{-180, -90, 180, 90}
	keys := func(es []iceberg.ManifestEntry) []int64 {
		var out []int64
		for _, e := range es {
			b, _ := entryGeoBox(e, geoTestGeomField)
			out = append(out, int64(hilbertIndex(hilbertOrder, gridCell((b.xmin+b.xmax)/2, world.xmin, world.xmax), gridCell((b.ymin+b.ymax)/2, world.ymin, world.ymax))))
		}
		return out
	}
	sorted := func(k []int64) bool { return sort.SliceIsSorted(k, func(i, j int) bool { return k[i] < k[j] }) }
	if sorted(keys(entries)) {
		t.Fatal("control: the files are already in key order")
	}
	plan := &compactionRewritePlan{strategy: rewriteStrategySpatial, spatial: &spatialPlan{fieldID: geoTestGeomField, column: "geom", geographic: true}}
	bins, err := buildDeleteHeavyBins(entries, dvs, 1<<30, 0, currentTableMetadata(t, client, setup), plan, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatalf("buildDeleteHeavyBins: %v", err)
	}
	if len(bins) != 1 || bins[0].DropOnly || len(bins[0].Entries) != len(centres) {
		t.Fatalf("bins = %+v, want one rewrite bin of %d files", bins, len(centres))
	}
	if k := keys(bins[0].Entries); !sorted(k) {
		t.Errorf("files not in key order: %v", k)
	}
}

func currentTableMetadata(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) table.Metadata {
	t.Helper()
	state, err := loadCurrentMetadata(context.Background(), client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatalf("loadCurrentMetadata: %v", err)
	}
	return state.Metadata
}

// assertRowLineageCommitted: a new current snapshot with first-row-id = the previous next-row-id, and the table's
// next-row-id advanced by exactly its added-rows.
func assertRowLineageCommitted(t *testing.T, before, after table.Metadata) *table.Snapshot {
	t.Helper()
	snap := after.CurrentSnapshot()
	if snap == nil || snap.SnapshotID == before.CurrentSnapshot().SnapshotID {
		t.Fatalf("no new snapshot committed")
	}
	if snap.FirstRowID == nil || snap.AddedRows == nil {
		t.Fatalf("snapshot %d lacks row lineage: first-row-id %v, added-rows %v", snap.SnapshotID, snap.FirstRowID, snap.AddedRows)
	}
	if *snap.FirstRowID != before.NextRowID() {
		t.Errorf("first-row-id = %d, want the previous next-row-id %d", *snap.FirstRowID, before.NextRowID())
	}
	if after.NextRowID() != *snap.FirstRowID+*snap.AddedRows {
		t.Errorf("next-row-id = %d, want first-row-id %d + added-rows %d", after.NextRowID(), *snap.FirstRowID, *snap.AddedRows)
	}
	return snap
}

// The spatial plan's row groups (rowsPerRowGroupFor): the spatial byte target, the table's
// write.parquet.row-group-size-bytes capping it, the 16-row floor, the explicit limit, and the bin-pack control.
func TestRowsPerRowGroupForSpatial(t *testing.T) {
	bin := func(rows, bytes int64) compactionBin {
		snapID := int64(1)
		dfb, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "s3://b/data/a.parquet",
			iceberg.ParquetFile, map[int]any{}, nil, nil, rows, bytes)
		if err != nil {
			t.Fatal(err)
		}
		return compactionBin{Entries: []iceberg.ManifestEntry{iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, dfb.Build())}, TotalSize: bytes}
	}
	spatial := &compactionRewritePlan{strategy: rewriteStrategySpatial, spatial: &spatialPlan{column: "geom"}}
	kb := bin(100000, 100000*1024) // 1 KiB a row
	for _, tc := range []struct {
		name   string
		bin    compactionBin
		config Config
		plan   *compactionRewritePlan
		want   int64
	}{
		{"2 MB spatial row groups", kb, Config{}, spatial, 2048},
		{"spatial size set", kb, Config{SpatialRowGroupSizeBytes: 4 << 20}, spatial, 4096},
		{"the table's row-group size caps it", kb, Config{RowGroupSizeBytes: 1 << 20}, spatial, 1024},
		{"a larger table row-group size does not lift it", kb, Config{RowGroupSizeBytes: 64 << 20}, spatial, 2048},
		{"large polygons: 100 KiB a row", bin(1000, 1000*100*1024), Config{}, spatial, 20},
		{"the 16-row floor", bin(100, 100*1024*1024), Config{}, spatial, minSpatialRowGroupRows},
		{"an explicit row limit wins", kb, Config{RowGroupRowLimit: 100}, spatial, 100},
		{"bin-pack control", kb, Config{}, &compactionRewritePlan{strategy: defaultRewriteStrategy}, 131072},
		{"no plan", kb, Config{}, nil, 131072},
	} {
		if got := rowsPerRowGroupFor(tc.bin, tc.config, tc.plan); got != tc.want {
			t.Errorf("%s: %d rows, want %d", tc.name, got, tc.want)
		}
	}
}

// A geometry column whose Parquet name is the spatial key's: the key takes another name, and the rows still come
// out in spatial order.
func TestCompactSpatialKeyNameAvoidsATableColumn(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "geo"}
	files := scatteredGeoFiles(4, 300, 7)
	for i := range files {
		files[i].GeomName = spatialKeyColumn
	}
	populateGeoTable(t, fs, setup, files, geoTableOptions{})
	result := compactGeo(t, client, setup, Config{SpatialClustering: true, SortBufferRows: minSortBufferRows})
	if !strings.Contains(result, "compacted 4 files into 1") || !strings.Contains(result, "spatial (geom)") {
		t.Fatalf("result %q", result)
	}
	for name, data := range compactedFiles(t, fs, setup) {
		f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		col := -1
		for _, n := range []string{"geom", spatialKeyColumn} {
			if leaf, ok := f.Schema().Lookup(n); ok {
				col = leaf.ColumnIndex
			}
		}
		if _, keyWritten := f.Schema().Lookup(spatialKeyColumn + "_"); col < 0 || keyWritten {
			t.Fatalf("%s: columns %v", name, f.Schema().Columns())
		}
		reader := parquet.NewReader(f)
		rows := make([]parquet.Row, 1200)
		n, _ := reader.ReadRows(rows)
		if n != 1200 {
			t.Fatalf("%s: %d rows, want 1200", name, n)
		}
		world := geoBox4{-180, -90, 180, 90}
		prev, descending := int64(-1), 0
		for _, row := range rows[:n] {
			var geom []byte
			for _, v := range row {
				if v.Column() == col && !v.IsNull() {
					geom = v.ByteArray()
				}
			}
			k := keyOfWKB(t, geom, world)
			if k < prev {
				descending++
			}
			prev = k
		}
		if descending != 0 {
			t.Errorf("%s: %d descending steps in the spatial key", name, descending)
		}
	}
}
