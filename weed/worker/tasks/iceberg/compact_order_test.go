package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	filer_pb "github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

type boundedFile struct {
	Name         string
	IDs          []int64
	Lower, Upper int64
	SizeBytes    int64
	NoBounds     bool
}

// populateBoundedTable is populateTableWithDeleteFiles narrowed to data
// files whose manifest entries carry bounds on the id column.
func populateBoundedTable(t *testing.T, fs *fakeFilerServer, setup tableSetup, files []boundedFile) {
	t.Helper()
	populateBoundedTableSorted(t, fs, setup, files, table.UnsortedSortOrder)
}

func populateBoundedTableSorted(t *testing.T, fs *fakeFilerServer, setup tableSetup, files []boundedFile, sortOrder table.SortOrder) {
	t.Helper()
	schema := newTestSchema()
	spec := *iceberg.UnpartitionedSpec

	meta, err := table.NewMetadata(schema, &spec, sortOrder, "s3://"+setup.BucketName+"/"+setup.dataPath(), nil)
	if err != nil {
		t.Fatalf("create metadata: %v", err)
	}

	bucketPath := path.Join(s3tables.TablesPath, setup.BucketName)
	nsPath := path.Join(bucketPath, setup.Namespace)
	tableFilerPath := path.Join(bucketPath, setup.dataPath())
	metaDir := path.Join(tableFilerPath, "metadata")
	dataDir := path.Join(tableFilerPath, "data")
	version := meta.FormatVersion()

	var entries []iceberg.ManifestEntry
	for _, f := range files {
		rows := make([]struct {
			ID   int64
			Name string
		}, len(f.IDs))
		for i, id := range f.IDs {
			rows[i] = struct {
				ID   int64
				Name string
			}{id, fmt.Sprintf("r%d", id)}
		}
		data := writeTestParquetFile(t, fs, dataDir, f.Name, rows)
		size := int64(len(data))
		if f.SizeBytes > 0 {
			size = f.SizeBytes
		}
		dfb, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, setup.fileRef("data", f.Name),
			iceberg.ParquetFile, map[int]any{}, nil, nil, int64(len(f.IDs)), size)
		if err != nil {
			t.Fatalf("build data file %s: %v", f.Name, err)
		}
		if !f.NoBounds {
			lo, _ := iceberg.Int64Literal(f.Lower).MarshalBinary()
			hi, _ := iceberg.Int64Literal(f.Upper).MarshalBinary()
			dfb.LowerBoundValues(map[int][]byte{1: lo}).UpperBoundValues(map[int][]byte{1: hi})
		}
		snapID := int64(1)
		entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, dfb.Build()))
	}

	var manifestBuf bytes.Buffer
	mf, err := iceberg.WriteManifest(setup.fileRef("metadata", "data-manifest-1.avro"), &manifestBuf,
		version, spec, schema, 1, entries)
	if err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	fs.putEntry(metaDir, "data-manifest-1.avro", &filer_pb.Entry{
		Name: "data-manifest-1.avro", Content: manifestBuf.Bytes(),
		Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), FileSize: uint64(manifestBuf.Len())},
	})

	var mlBuf bytes.Buffer
	seqNum := int64(1)
	if err := iceberg.WriteManifestList(version, &mlBuf, 1, nil, &seqNum, 0, []iceberg.ManifestFile{mf}); err != nil {
		t.Fatalf("write manifest list: %v", err)
	}
	fs.putEntry(metaDir, "snap-1.avro", &filer_pb.Entry{
		Name: "snap-1.avro", Content: mlBuf.Bytes(),
		Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), FileSize: uint64(mlBuf.Len())},
	})

	snap := table.Snapshot{SnapshotID: 1, TimestampMs: time.Now().UnixMilli(),
		ManifestList: setup.fileRef("metadata", "snap-1.avro")}
	builder, err := table.MetadataBuilderFromBase(meta, "s3://"+setup.BucketName+"/"+setup.dataPath())
	if err != nil {
		t.Fatalf("metadata builder: %v", err)
	}
	if err := builder.AddSnapshot(&snap); err != nil {
		t.Fatalf("add snapshot: %v", err)
	}
	if err := builder.SetSnapshotRef(table.MainBranch, snap.SnapshotID, table.BranchRef); err != nil {
		t.Fatalf("set snapshot ref: %v", err)
	}
	meta, err = builder.Build()
	if err != nil {
		t.Fatalf("build metadata: %v", err)
	}

	fullMetadataJSON, _ := json.Marshal(meta)
	xattr, _ := json.Marshal(map[string]interface{}{
		"metadataVersion":  1,
		"metadataLocation": setup.fileRef("metadata", "v1.metadata.json"),
		"metadata":         map[string]interface{}{"fullMetadata": json.RawMessage(fullMetadataJSON)},
	})
	fs.putEntry(path.Join(s3tables.TablesPath), setup.BucketName, &filer_pb.Entry{
		Name: setup.BucketName, IsDirectory: true,
		Extended: map[string][]byte{s3tables.ExtendedKeyTableBucket: []byte("true")},
	})
	fs.putEntry(bucketPath, setup.Namespace, &filer_pb.Entry{Name: setup.Namespace, IsDirectory: true})
	fs.putEntry(nsPath, setup.TableName, &filer_pb.Entry{
		Name: setup.TableName, IsDirectory: true,
		Extended: map[string][]byte{s3tables.ExtendedKeyMetadata: xattr},
	})
}

// A bin's files are merged in the order of their bounds on the
// ordering column, not manifest order, so a merged file is as ordered
// as the sequence of its inputs.
func TestCompactDataFilesKeepsInputOrderByBounds(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "tbl"}
	// manifest order is the reverse of bound order
	populateBoundedTable(t, fs, setup, []boundedFile{
		{Name: "hi.parquet", IDs: []int64{3, 4}, Lower: 3, Upper: 4},
		{Name: "lo.parquet", IDs: []int64{1, 2}, Lower: 1, Upper: 2},
	})

	handler := NewHandler(nil)
	config := Config{TargetFileSizeBytes: 256 * 1024 * 1024, MinInputFiles: 2, MaxCommitRetries: 3}
	if _, _, err := handler.compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil); err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}

	df := compactedDataFile(t, client, setup)
	ids := compactedIDs(t, client, setup, df.FilePath())
	want := []int64{1, 2, 3, 4}
	if fmt.Sprint(ids) != fmt.Sprint(want) {
		t.Errorf("merged rows = %v, want %v", ids, want)
	}
}

// An oversized partition is split into runs of consecutive files in
// bound order, so each output covers one contiguous range.
func TestCompactDataFilesSplitsOrderedRuns(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "tbl"}
	// four disjoint ranges, each "4 MB": one bin, split into two runs of two
	populateBoundedTable(t, fs, setup, []boundedFile{
		{Name: "q4.parquet", IDs: []int64{7, 8}, Lower: 7, Upper: 8, SizeBytes: 4 << 20},
		{Name: "q1.parquet", IDs: []int64{1, 2}, Lower: 1, Upper: 2, SizeBytes: 4 << 20},
		{Name: "q3.parquet", IDs: []int64{5, 6}, Lower: 5, Upper: 6, SizeBytes: 4 << 20},
		{Name: "q2.parquet", IDs: []int64{3, 4}, Lower: 3, Upper: 4, SizeBytes: 4 << 20},
	})

	handler := NewHandler(nil)
	config := Config{TargetFileSizeBytes: 8 << 20, MinInputFiles: 2, MaxCommitRetries: 3}
	result, _, err := handler.compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
	if err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	if !strings.Contains(result, "compacted 4 files into 2") {
		t.Fatalf("expected two ordered runs, got %q", result)
	}

	// each output must cover one contiguous range
	state, err := loadCurrentMetadata(context.Background(), client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatalf("loadCurrentMetadata: %v", err)
	}
	manifests, err := loadCurrentManifests(context.Background(), client, setup.BucketName, state.DataPath, state.Metadata)
	if err != nil {
		t.Fatalf("loadCurrentManifests: %v", err)
	}
	var ranges [][2]int64
	for _, mf := range manifests {
		if mf.ManifestContent() != iceberg.ManifestContentData {
			continue
		}
		manifestData, err := loadFileByIcebergPath(context.Background(), client, setup.BucketName, state.DataPath, mf.FilePath())
		if err != nil {
			t.Fatalf("load manifest: %v", err)
		}
		entries, err := iceberg.ReadManifest(mf, bytes.NewReader(manifestData), true)
		if err != nil {
			t.Fatalf("read manifest: %v", err)
		}
		for _, entry := range entries {
			if entry.Status() == iceberg.EntryStatusDELETED {
				continue
			}
			lo, _ := iceberg.LiteralFromBytes(iceberg.PrimitiveTypes.Int64, entry.DataFile().LowerBoundValues()[1])
			hi, _ := iceberg.LiteralFromBytes(iceberg.PrimitiveTypes.Int64, entry.DataFile().UpperBoundValues()[1])
			ranges = append(ranges, [2]int64{int64(lo.(iceberg.Int64Literal)), int64(hi.(iceberg.Int64Literal))})
		}
	}
	if len(ranges) != 2 {
		t.Fatalf("expected 2 output files, got %d", len(ranges))
	}
	// ranges must be contiguous runs, not interleaved: {1..4} and {5..8}
	for _, r := range ranges {
		if r[1]-r[0] != 3 {
			t.Errorf("output covers non-contiguous range %v", r)
		}
	}
}

// An oversized file without bounds can never join a merge, so it must not
// disable bounds ordering for the files that can.
func TestCompactDataFilesOrdersPastIneligibleFile(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "tbl"}
	populateBoundedTable(t, fs, setup, []boundedFile{
		{Name: "hi.parquet", IDs: []int64{3, 4}, Lower: 3, Upper: 4},
		{Name: "lo.parquet", IDs: []int64{1, 2}, Lower: 1, Upper: 2},
		{Name: "huge.parquet", IDs: []int64{9}, SizeBytes: 512 << 20, NoBounds: true},
	})

	handler := NewHandler(nil)
	config := Config{TargetFileSizeBytes: 256 << 20, MinInputFiles: 2, MaxCommitRetries: 3}
	result, _, err := handler.compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
	if err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	if !strings.Contains(result, "compacted 2 files into 1") {
		t.Fatalf("expected only the two eligible files to merge, got %q", result)
	}

	var merged iceberg.DataFile
	for _, df := range liveDataFiles(t, client, setup) {
		if !strings.HasSuffix(df.FilePath(), "huge.parquet") {
			merged = df
		}
	}
	ids := compactedIDs(t, client, setup, merged.FilePath())
	want := []int64{1, 2, 3, 4}
	if fmt.Sprint(ids) != fmt.Sprint(want) {
		t.Errorf("merged rows = %v, want %v", ids, want)
	}
}

// Runs too short to merge in bound order still merge by size, so files that
// cannot form a contiguous run are not stranded for every later pass.
func TestCompactDataFilesMergesStrandedRun(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "tbl"}
	populateBoundedTable(t, fs, setup, []boundedFile{
		{Name: "r1.parquet", IDs: []int64{1}, Lower: 1, Upper: 2, SizeBytes: 4 << 20},
		{Name: "r2.parquet", IDs: []int64{3}, Lower: 3, Upper: 4, SizeBytes: 4 << 20},
		{Name: "r3.parquet", IDs: []int64{5}, Lower: 5, Upper: 6, SizeBytes: 6 << 20},
		{Name: "r4.parquet", IDs: []int64{7}, Lower: 7, Upper: 8, SizeBytes: 3 << 20},
		{Name: "r5.parquet", IDs: []int64{9}, Lower: 9, Upper: 10, SizeBytes: 3 << 20},
	})

	handler := NewHandler(nil)
	config := Config{TargetFileSizeBytes: 10 << 20, MinInputFiles: 3, MaxCommitRetries: 3}
	result, _, err := handler.compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
	if err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	if !strings.Contains(result, "compacted 3 files into 1") {
		t.Fatalf("expected stranded files to merge by size, got %q", result)
	}
}

// A file already at the target size stays out of every merge, so no merged
// file may span its range: small files on both sides of it go to separate
// runs, and every live file still covers a range no other one overlaps.
func TestCompactDataFilesNeverMergesAcrossAFileLeftOut(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "tbl"}
	sortOrder, err := table.NewSortOrder(1, []table.SortField{{
		SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortASC, NullOrder: table.NullsFirst,
	}})
	if err != nil {
		t.Fatalf("new sort order: %v", err)
	}
	populateBoundedTableSorted(t, fs, setup, []boundedFile{
		{Name: "a.parquet", IDs: []int64{1, 2}, Lower: 1, Upper: 2, SizeBytes: 1 << 20},
		{Name: "b.parquet", IDs: []int64{3, 4}, Lower: 3, Upper: 4, SizeBytes: 1 << 20},
		{Name: "full.parquet", IDs: []int64{5, 6}, Lower: 5, Upper: 6, SizeBytes: 9 << 20},
		{Name: "c.parquet", IDs: []int64{7, 8}, Lower: 7, Upper: 8, SizeBytes: 1 << 20},
		{Name: "d.parquet", IDs: []int64{9, 10}, Lower: 9, Upper: 10, SizeBytes: 1 << 20},
	}, sortOrder)

	handler := NewHandler(nil)
	config := Config{TargetFileSizeBytes: 8 << 20, MinInputFiles: 2, MaxCommitRetries: 3}
	result, _, err := handler.compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
	if err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	if !strings.Contains(result, "compacted 4 files into 2") {
		t.Fatalf("expected a run on each side of the full file, got %q", result)
	}
	var ranges [][2]int64
	for _, df := range liveDataFiles(t, client, setup) {
		lo, _ := iceberg.LiteralFromBytes(iceberg.PrimitiveTypes.Int64, df.LowerBoundValues()[1])
		hi, _ := iceberg.LiteralFromBytes(iceberg.PrimitiveTypes.Int64, df.UpperBoundValues()[1])
		ranges = append(ranges, [2]int64{int64(lo.(iceberg.Int64Literal)), int64(hi.(iceberg.Int64Literal))})
	}
	for i, a := range ranges {
		for _, b := range ranges[i+1:] {
			if a[0] <= b[1] && b[0] <= a[1] {
				t.Errorf("live files cover overlapping ranges %v and %v", a, b)
			}
		}
	}
}

// A declared sort order is preserved at the cost of compaction progress:
// runs too short to merge are left for later passes instead of being
// repacked out of order.
func TestCompactDataFilesKeepsStrandedRunForSortedTable(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "tbl"}
	sortOrder, err := table.NewSortOrder(1, []table.SortField{{
		SourceIDs: []int{1},
		Transform: iceberg.IdentityTransform{},
		Direction: table.SortASC,
		NullOrder: table.NullsFirst,
	}})
	if err != nil {
		t.Fatalf("new sort order: %v", err)
	}
	populateBoundedTableSorted(t, fs, setup, []boundedFile{
		{Name: "r1.parquet", IDs: []int64{1}, Lower: 1, Upper: 2, SizeBytes: 4 << 20},
		{Name: "r2.parquet", IDs: []int64{3}, Lower: 3, Upper: 4, SizeBytes: 4 << 20},
		{Name: "r3.parquet", IDs: []int64{5}, Lower: 5, Upper: 6, SizeBytes: 6 << 20},
		{Name: "r4.parquet", IDs: []int64{7}, Lower: 7, Upper: 8, SizeBytes: 3 << 20},
		{Name: "r5.parquet", IDs: []int64{9}, Lower: 9, Upper: 10, SizeBytes: 3 << 20},
	}, sortOrder)

	handler := NewHandler(nil)
	config := Config{TargetFileSizeBytes: 10 << 20, MinInputFiles: 3, MaxCommitRetries: 3}
	result, _, err := handler.compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
	if err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	if !strings.Contains(result, "no files eligible for compaction") {
		t.Fatalf("expected underfilled ordered runs to be kept, got %q", result)
	}
}

// A declared sort order only applies when every file carries a bound for its
// column; a file without one falls back to inference or unordered packing.
func TestResolveCompactionOrderSkipsUncoveredSortField(t *testing.T) {
	schema := newTestSchema()
	spec := *iceberg.UnpartitionedSpec
	sortOrder, err := table.NewSortOrder(1, []table.SortField{{
		SourceIDs: []int{1},
		Transform: iceberg.IdentityTransform{},
		Direction: table.SortASC,
		NullOrder: table.NullsFirst,
	}})
	if err != nil {
		t.Fatalf("new sort order: %v", err)
	}
	meta, err := table.NewMetadata(schema, &spec, sortOrder, "s3://b/p", nil)
	if err != nil {
		t.Fatalf("create metadata: %v", err)
	}

	entry := func(name string, bounded bool) iceberg.ManifestEntry {
		dfb, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData,
			"s3://b/data/"+name, iceberg.ParquetFile, map[int]any{}, nil, nil, 2, 16)
		if err != nil {
			t.Fatalf("build data file: %v", err)
		}
		if bounded {
			lo, _ := iceberg.Int64Literal(1).MarshalBinary()
			hi, _ := iceberg.Int64Literal(2).MarshalBinary()
			dfb.LowerBoundValues(map[int][]byte{1: lo}).UpperBoundValues(map[int][]byte{1: hi})
		}
		snapID := int64(1)
		return iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, dfb.Build())
	}

	if order := resolveCompactionOrder(meta, []iceberg.ManifestEntry{
		entry("a.parquet", true), entry("b.parquet", true),
	}); order == nil || order.bestEffort {
		t.Fatalf("covered sort field: got %+v, want strict order", order)
	}
	if order := resolveCompactionOrder(meta, []iceberg.ManifestEntry{
		entry("a.parquet", true), entry("b.parquet", false),
	}); order != nil {
		t.Fatalf("uncovered sort field: got %+v, want nil", order)
	}
}

// A full-bin repack that produces nothing must not discard the ordered runs
// it was meant to replace — they are still valid compaction work.
func TestCompactDataFilesKeepsRunsWhenRepackFails(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "tbl"}
	populateBoundedTable(t, fs, setup, []boundedFile{
		{Name: "r1.parquet", IDs: []int64{1}, Lower: 1, Upper: 2, SizeBytes: 4 << 20},
		{Name: "r2.parquet", IDs: []int64{3}, Lower: 3, Upper: 4, SizeBytes: 3 << 20},
		{Name: "r3.parquet", IDs: []int64{5}, Lower: 5, Upper: 6, SizeBytes: 3 << 20},
		{Name: "r4.parquet", IDs: []int64{7}, Lower: 7, Upper: 8, SizeBytes: 6 << 20},
		{Name: "r5.parquet", IDs: []int64{9}, Lower: 9, Upper: 10, SizeBytes: 6 << 20},
	})

	handler := NewHandler(nil)
	config := Config{TargetFileSizeBytes: 10 << 20, MinInputFiles: 3, MaxCommitRetries: 3}
	result, _, err := handler.compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
	if err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	if !strings.Contains(result, "compacted 3 files into 1") {
		t.Fatalf("expected the ordered run to survive the failed repack, got %q", result)
	}
}

// Geometry bounds have no order, so they never order a bin's files: a table
// whose first column is a geometry is ordered by the next column with bounds.
func TestResolveCompactionOrderSkipsGeometry(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Type: iceberg.GeometryType{}, Name: "geom"},
		iceberg.NestedField{ID: 2, Type: iceberg.PrimitiveTypes.Int64, Name: "id", Required: true})
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://tb/ns/geo", iceberg.Properties{"format-version": "3"})
	if err != nil {
		t.Fatal(err)
	}
	geomField, _ := meta.CurrentSchema().FindFieldByName("geom")
	idField, _ := meta.CurrentSchema().FindFieldByName("id")
	snap := int64(1)
	var entries []iceberg.ManifestEntry
	for i, name := range []string{"a.parquet", "b.parquet", "c.parquet"} {
		b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "s3://tb/ns/geo/data/"+name, iceberg.ParquetFile, map[int]any{}, nil, nil, 1, 100)
		if err != nil {
			t.Fatal(err)
		}
		b.LowerBoundValues(map[int][]byte{geomField.ID: xyBound(float64(i), 0), idField.ID: geoLE64(int64(10 - i))})
		b.UpperBoundValues(map[int][]byte{geomField.ID: xyBound(float64(i)+1, 1), idField.ID: geoLE64(int64(10 - i))})
		entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snap, nil, nil, b.Build()))
	}
	order := resolveCompactionOrder(meta, entries)
	if order == nil || order.fieldID != idField.ID {
		t.Fatalf("order %+v, want the id column (field %d), not the geometry (field %d)", order, idField.ID, geomField.ID)
	}
	order.sortEntries(entries)
	if first := entries[0].DataFile().FilePath(); !strings.HasSuffix(first, "c.parquet") {
		t.Errorf("first file %s, want c.parquet (the lowest id)", first)
	}
}

// A topic table sorts by _partition, then _offset. Within a partition's bin
// every file holds one _partition, so its files go in _offset order.
func TestResolveCompactionOrderSkipsConstantSortField(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Type: iceberg.PrimitiveTypes.String, Name: "_partition", Required: true},
		iceberg.NestedField{ID: 2, Type: iceberg.PrimitiveTypes.Int64, Name: "_offset", Required: true})
	sortOrder, err := table.NewSortOrder(1, []table.SortField{
		{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortASC, NullOrder: table.NullsFirst},
		{SourceIDs: []int{2}, Transform: iceberg.IdentityTransform{}, Direction: table.SortASC, NullOrder: table.NullsFirst},
	})
	if err != nil {
		t.Fatalf("new sort order: %v", err)
	}
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, sortOrder, "s3://b/topic", nil)
	if err != nil {
		t.Fatalf("create metadata: %v", err)
	}
	snap := int64(1)
	nulls := int64(0)
	entry := func(name, partition string, lower, upper int64) iceberg.ManifestEntry {
		b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "s3://b/topic/data/"+name, iceberg.ParquetFile, map[int]any{}, nil, nil, 1, 100)
		if err != nil {
			t.Fatal(err)
		}
		p, _ := iceberg.StringLiteral(partition).MarshalBinary()
		lo, _ := iceberg.Int64Literal(lower).MarshalBinary()
		hi, _ := iceberg.Int64Literal(upper).MarshalBinary()
		b.LowerBoundValues(map[int][]byte{1: p, 2: lo}).UpperBoundValues(map[int][]byte{1: p, 2: hi})
		b.NullValueCounts(map[int]int64{1: nulls, 2: 0})
		return iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snap, nil, nil, b.Build())
	}

	entries := []iceberg.ManifestEntry{entry("c.parquet", "p0", 200, 299), entry("b.parquet", "p0", 100, 199), entry("a.parquet", "p0", 0, 99)}
	order := resolveCompactionOrder(meta, entries)
	if order == nil || order.fieldID != 2 || order.bestEffort {
		t.Fatalf("order %+v, want the strict _offset order (field 2)", order)
	}
	order.sortEntries(entries)
	for i, want := range []string{"a.parquet", "b.parquet", "c.parquet"} {
		if got := entries[i].DataFile().FilePath(); !strings.HasSuffix(got, want) {
			t.Errorf("file %d is %s, want %s", i, got, want)
		}
	}

	mixed := []iceberg.ManifestEntry{entry("x.parquet", "p1", 0, 9), entry("y.parquet", "p0", 10, 19)}
	if order := resolveCompactionOrder(meta, mixed); order == nil || order.fieldID != 1 {
		t.Fatalf("order %+v, want _partition (field 1) where it differs between files", order)
	}

	// bounds leave nulls out: equal bounds over a column with nulls do not make it constant
	withNulls := []iceberg.ManifestEntry{entry("m.parquet", "p0", 0, 9)}
	nulls = 3
	withNulls = append(withNulls, entry("n.parquet", "p0", 10, 19))
	if order := resolveCompactionOrder(meta, withNulls); order == nil || order.fieldID != 1 {
		t.Fatalf("order %+v, want _partition (field 1), which holds nulls besides its one value", order)
	}
}
