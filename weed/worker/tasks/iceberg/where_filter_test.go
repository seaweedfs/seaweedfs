package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

type partitionedTestFile struct {
	Name      string
	Partition map[int]any
	Rows      []struct {
		ID   int64
		Name string
	}
}

func populatePartitionedDataTable(
	t *testing.T,
	fs *fakeFilerServer,
	setup tableSetup,
	partitionSpec iceberg.PartitionSpec,
	manifestGroups [][]partitionedTestFile,
) table.Metadata {
	t.Helper()
	return populatePartitionedDataTableWithSchema(t, fs, setup, newTestSchema(), partitionSpec, manifestGroups)
}

func populatePartitionedDataTableWithSchema(
	t *testing.T,
	fs *fakeFilerServer,
	setup tableSetup,
	schema *iceberg.Schema,
	partitionSpec iceberg.PartitionSpec,
	manifestGroups [][]partitionedTestFile,
) table.Metadata {
	t.Helper()

	meta, err := table.NewMetadata(schema, &partitionSpec, table.UnsortedSortOrder, "s3://"+setup.BucketName+"/"+setup.tablePath(), nil)
	if err != nil {
		t.Fatalf("create metadata: %v", err)
	}

	bucketsPath := s3tables.TablesPath
	bucketPath := path.Join(bucketsPath, setup.BucketName)
	nsPath := path.Join(bucketPath, setup.Namespace)
	tablePath := path.Join(nsPath, setup.TableName)
	metaDir := path.Join(tablePath, "metadata")
	dataDir := path.Join(tablePath, "data")

	version := meta.FormatVersion()
	var manifestFiles []iceberg.ManifestFile
	for idx, group := range manifestGroups {
		entries := make([]iceberg.ManifestEntry, 0, len(group))
		for _, file := range group {
			data := writeTestParquetFile(t, fs, dataDir, file.Name, file.Rows)
			dfBuilder, err := iceberg.NewDataFileBuilder(
				partitionSpec,
				iceberg.EntryContentData,
				path.Join("data", file.Name),
				iceberg.ParquetFile,
				file.Partition,
				nil, nil,
				int64(len(file.Rows)),
				int64(len(data)),
			)
			if err != nil {
				t.Fatalf("build data file %s: %v", file.Name, err)
			}
			snapID := int64(1)
			entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, dfBuilder.Build()))
		}

		manifestName := fmt.Sprintf("where-manifest-%d.avro", idx+1)
		var manifestBuf bytes.Buffer
		mf, err := iceberg.WriteManifest(path.Join("metadata", manifestName), &manifestBuf, version, partitionSpec, schema, 1, entries)
		if err != nil {
			t.Fatalf("write manifest %d: %v", idx+1, err)
		}
		fs.putEntry(metaDir, manifestName, &filer_pb.Entry{
			Name:       manifestName,
			Content:    manifestBuf.Bytes(),
			Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), FileSize: uint64(manifestBuf.Len())},
		})
		manifestFiles = append(manifestFiles, mf)
	}

	var manifestListBuf bytes.Buffer
	seqNum := int64(1)
	if err := iceberg.WriteManifestList(version, &manifestListBuf, 1, nil, &seqNum, 0, manifestFiles); err != nil {
		t.Fatalf("write manifest list: %v", err)
	}
	fs.putEntry(metaDir, "snap-1.avro", &filer_pb.Entry{
		Name:       "snap-1.avro",
		Content:    manifestListBuf.Bytes(),
		Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), FileSize: uint64(manifestListBuf.Len())},
	})

	builder, err := table.MetadataBuilderFromBase(meta, "s3://"+setup.BucketName+"/"+setup.tablePath())
	if err != nil {
		t.Fatalf("metadata builder: %v", err)
	}
	snapshot := table.Snapshot{SnapshotID: 1, TimestampMs: time.Now().UnixMilli(), ManifestList: "metadata/snap-1.avro", SequenceNumber: 1}
	if err := builder.AddSnapshot(&snapshot); err != nil {
		t.Fatalf("add snapshot: %v", err)
	}
	if err := builder.SetSnapshotRef(table.MainBranch, 1, table.BranchRef); err != nil {
		t.Fatalf("set snapshot ref: %v", err)
	}
	meta, err = builder.Build()
	if err != nil {
		t.Fatalf("build metadata: %v", err)
	}

	fullMetadataJSON, _ := json.Marshal(meta)
	internalMeta := map[string]interface{}{
		"metadataVersion":  1,
		"metadataLocation": "metadata/v1.metadata.json",
		"metadata":         map[string]interface{}{"fullMetadata": json.RawMessage(fullMetadataJSON)},
	}
	xattr, _ := json.Marshal(internalMeta)

	fs.putEntry(bucketsPath, setup.BucketName, &filer_pb.Entry{
		Name:        setup.BucketName,
		IsDirectory: true,
		Extended:    map[string][]byte{s3tables.ExtendedKeyTableBucket: []byte("true")},
	})
	fs.putEntry(bucketPath, setup.Namespace, &filer_pb.Entry{Name: setup.Namespace, IsDirectory: true})
	fs.putEntry(nsPath, setup.TableName, &filer_pb.Entry{
		Name:        setup.TableName,
		IsDirectory: true,
		Extended: map[string][]byte{
			s3tables.ExtendedKeyMetadata:        xattr,
			s3tables.ExtendedKeyMetadataVersion: metadataVersionXattr(1),
		},
	})

	return meta
}

func TestValidateWhereOperations(t *testing.T) {
	if err := validateWhereOperations("name = 'us'", []string{"compact", "rewrite_manifests"}); err != nil {
		t.Fatalf("unexpected validation error: %v", err)
	}
	if err := validateWhereOperations("name = 'us'", []string{"expire_snapshots"}); err == nil {
		t.Fatal("expected where validation to reject expire_snapshots")
	}
}

func TestSplitWhereConjunctionQuoteAware(t *testing.T) {
	cases := []struct {
		input    string
		expected []string
	}{
		{"a = 1 AND b = 2", []string{"a = 1", "b = 2"}},
		{"a = 'research AND dev'", []string{"a = 'research AND dev'"}},
		{"a IN ('sales AND marketing', 'eng') AND b = 2", []string{"a IN ('sales AND marketing', 'eng')", "b = 2"}},
		{"a = 1 and b = 2", []string{"a = 1", "b = 2"}},
		{"a = 'x' AND b = \"y AND z\"", []string{"a = 'x'", "b = \"y AND z\""}},
	}
	for _, tc := range cases {
		got := splitWhereConjunction(tc.input)
		if len(got) != len(tc.expected) {
			t.Errorf("splitWhereConjunction(%q) = %v, want %v", tc.input, got, tc.expected)
			continue
		}
		for i := range got {
			if got[i] != tc.expected[i] {
				t.Errorf("splitWhereConjunction(%q)[%d] = %q, want %q", tc.input, i, got[i], tc.expected[i])
			}
		}
	}
}

func TestPartitionPredicateMatchesUsesPartitionFieldIDs(t *testing.T) {
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{2},
		FieldID:   1000,
		Name:      "name",
		Transform: iceberg.IdentityTransform{},
	})
	predicate := &partitionPredicate{Clauses: []whereClause{{Field: "name", Literals: []string{"'us'"}}}}

	match, err := predicate.Matches(spec, map[int]any{2: "us"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if match {
		t.Fatal("expected source-column key to not match partition predicate")
	}
}

func TestPartitionPredicateMatchesDate(t *testing.T) {
	const march15 = 20527 // days since 1970-01-01
	for _, tc := range []struct {
		where     string
		transform iceberg.Transform
		actual    any
		want      bool
	}{
		{"dt = '2026-03-15'", iceberg.IdentityTransform{}, iceberg.Date(march15), true},
		{"dt = 2026-03-15", iceberg.IdentityTransform{}, iceberg.Date(march15), true},
		{"dt = '2026-03-16'", iceberg.IdentityTransform{}, iceberg.Date(march15), false},
		{"dt IN ('2026-03-14', '2026-03-15')", iceberg.IdentityTransform{}, iceberg.Date(march15), true},
		{"dt = '1969-12-31'", iceberg.IdentityTransform{}, iceberg.Date(-1), true},
		{"dt = '1970-01-01'", iceberg.IdentityTransform{}, nil, false},
		{"dt = 20527", iceberg.IdentityTransform{}, iceberg.Date(march15), true},
		{"dt = '2026-03-15'", iceberg.DayTransform{}, iceberg.Date(march15), true},
		// a day partition may also be stored as a plain int
		{"dt = '2026-03-15'", iceberg.DayTransform{}, int32(march15), true},
		{"dt = '2026-03-16'", iceberg.DayTransform{}, int32(march15), false},
		{"dt = 20527", iceberg.DayTransform{}, int32(march15), true},
	} {
		t.Run(fmt.Sprintf("%s on %s %T %v", tc.where, tc.transform, tc.actual, tc.actual), func(t *testing.T) {
			clause, err := parseWhereClause(tc.where)
			if err != nil {
				t.Fatalf("parseWhereClause: %v", err)
			}
			spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1000, Name: "dt", Transform: tc.transform})
			predicate := &partitionPredicate{Clauses: []whereClause{clause}}
			got, err := predicate.Matches(spec, map[int]any{1000: tc.actual})
			if err != nil {
				t.Fatalf("Matches: %v", err)
			}
			if got != tc.want {
				t.Errorf("Matches = %v, want %v", got, tc.want)
			}
		})
	}
}

// An older spec may have used a field's name for another type. Its entries do
// not match a literal of the current type, and do not fail the run.
func TestPartitionPredicateMatchesOlderSpec(t *testing.T) {
	for _, tc := range []struct {
		where       string
		currentDate bool
		transform   iceberg.Transform
		actual      any
		want        bool
	}{
		{"dt = 'us'", false, iceberg.IdentityTransform{}, iceberg.Date(20527), false},
		{"dt = '2026-03-15'", false, iceberg.DayTransform{}, iceberg.Date(20527), false},
		{"dt = '2026-03-15'", true, iceberg.MonthTransform{}, int32(674), false},
		{"dt = '2026-03-15'", true, iceberg.IdentityTransform{}, int64(20527), false},
		{"dt = '2026-03-15'", true, iceberg.IdentityTransform{}, "2026-03-15", false},
		{"dt = 20527", true, iceberg.IdentityTransform{}, int32(20527), false},
		{"dt = '2026-03-15'", true, iceberg.DayTransform{}, iceberg.Date(20527), true},
		{"dt = '2026-03-15'", true, iceberg.DayTransform{}, int32(20527), true},
	} {
		t.Run(fmt.Sprintf("%s on %s %T, current date %v", tc.where, tc.transform, tc.actual, tc.currentDate), func(t *testing.T) {
			clause, err := parseWhereClause(tc.where)
			if err != nil {
				t.Fatalf("parseWhereClause: %v", err)
			}
			clause.Date = tc.currentDate
			older := iceberg.NewPartitionSpecID(0, iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1000, Name: "dt", Transform: tc.transform})
			predicate := &partitionPredicate{Clauses: []whereClause{clause}, SpecID: 1}
			got, err := predicate.Matches(older, map[int]any{1000: tc.actual})
			if got != tc.want || err != nil {
				t.Errorf("Matches = %v, %v, want %v, nil", got, err, tc.want)
			}
		})
	}
}

// Only date partitions are read as dates. The others keep their own form, also
// for a value that looks like a date or is too large for a day number.
func TestPartitionPredicateMatchesOtherTypes(t *testing.T) {
	identity := iceberg.IdentityTransform{}
	for _, tc := range []struct {
		where     string
		column    iceberg.Type
		transform iceberg.Transform
		actual    any
		want      bool
		wantErr   bool
	}{
		{where: "p = '2026-03-15'", column: iceberg.PrimitiveTypes.String, transform: identity, actual: "2026-03-15", want: true},
		{where: "p = '20260315'", column: iceberg.PrimitiveTypes.String, transform: identity, actual: "20260315", want: true},
		{where: "p = '2026-03-15'", column: iceberg.PrimitiveTypes.String, transform: identity, actual: "20527", want: false},
		{where: "p = 20260315", column: iceberg.PrimitiveTypes.Int32, transform: identity, actual: int32(20260315), want: true},
		{where: "p = 20260316", column: iceberg.PrimitiveTypes.Int32, transform: identity, actual: int32(20260315), want: false},
		{where: "p = '2026-03-15'", column: iceberg.PrimitiveTypes.Int32, transform: identity, actual: int32(20527), wantErr: true},
		{where: "p = 20260315", column: iceberg.PrimitiveTypes.Int64, transform: identity, actual: int64(20260315), want: true},
		{where: "p = true", column: iceberg.PrimitiveTypes.Bool, transform: identity, actual: true, want: true},
		{where: "p = 1.5", column: iceberg.PrimitiveTypes.Float64, transform: identity, actual: 1.5, want: true},
		{where: "p = 1773532800000000", column: iceberg.PrimitiveTypes.Timestamp, transform: identity, actual: iceberg.Timestamp(1773532800000000), want: true},
		{where: "p = 674", column: iceberg.PrimitiveTypes.Date, transform: iceberg.MonthTransform{}, actual: int32(674), want: true},
		{where: "p = 3", column: iceberg.PrimitiveTypes.Date, transform: iceberg.BucketTransform{NumBuckets: 16}, actual: int32(3), want: true},
	} {
		t.Run(fmt.Sprintf("%s on %s(%s) %v", tc.where, tc.transform, tc.column, tc.actual), func(t *testing.T) {
			schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "c", Type: tc.column})
			spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "p", Transform: tc.transform})
			meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, "s3://tb/ns/tbl", nil)
			if err != nil {
				t.Fatalf("create metadata: %v", err)
			}
			predicate, err := parsePartitionPredicate(tc.where, meta)
			if err != nil {
				t.Fatalf("parsePartitionPredicate: %v", err)
			}
			got, err := predicate.Matches(meta.PartitionSpec(), map[int]any{1000: tc.actual})
			if got != tc.want || (err != nil) != tc.wantErr {
				t.Errorf("Matches = %v, %v, want %v, error %v", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestPartitionPredicateMatchesEveryClause(t *testing.T) {
	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "name", Transform: iceberg.IdentityTransform{}},
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1001, Name: "id", Transform: iceberg.IdentityTransform{}},
	)
	predicate := &partitionPredicate{Clauses: []whereClause{
		{Field: "name", Literals: []string{"'us'"}},
		{Field: "id", Literals: []string{"5", "6"}},
	}}
	for _, tc := range []struct {
		name string
		id   int64
		want bool
	}{
		{"us", 5, true},
		{"us", 6, true},
		{"us", 7, false},
		{"eu", 5, false},
	} {
		got, err := predicate.Matches(spec, map[int]any{1000: tc.name, 1001: tc.id})
		if err != nil || got != tc.want {
			t.Errorf("name %s, id %d: Matches = %v, %v, want %v", tc.name, tc.id, got, err, tc.want)
		}
	}
}

// populateDateTable has two data files, each in its own manifest, on both
// 2026-03-15 and 2026-03-16.
func populateDateTable(t *testing.T, transform iceberg.Transform) (filer_pb.SeaweedFilerClient, tableSetup) {
	t.Helper()

	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "tbl"}
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1000, Name: "dt", Transform: transform})
	var manifests [][]partitionedTestFile
	for i, day := range []iceberg.Date{20527, 20527, 20528, 20528} {
		manifests = append(manifests, []partitionedTestFile{{
			Name:      fmt.Sprintf("%d.parquet", i),
			Partition: map[int]any{1000: day},
			Rows: []struct {
				ID   int64
				Name string
			}{{int64(i), "x"}},
		}})
	}
	// The data files have no dt column, as if it was added later.
	schema := iceberg.NewSchema(0, append(newTestSchema().Fields(), iceberg.NestedField{ID: 3, Type: iceberg.PrimitiveTypes.Date, Name: "dt"})...)
	populatePartitionedDataTableWithSchema(t, fs, setup, schema, spec, manifests)
	return client, setup
}

func TestDateWhereFilter(t *testing.T) {
	ctx := context.Background()
	config := Config{
		TargetFileSizeBytes:   256 * 1024 * 1024,
		MinInputFiles:         2,
		MinManifestsToRewrite: 2,
		MaxCommitRetries:      3,
		Where:                 "dt = '2026-03-15'",
	}
	for _, tc := range []struct {
		op        string
		transform iceberg.Transform
	}{
		{"compact", iceberg.IdentityTransform{}},
		{"compact", iceberg.DayTransform{}},
		{"rewrite_manifests", iceberg.IdentityTransform{}},
		{"rewrite_manifests", iceberg.DayTransform{}},
	} {
		t.Run(fmt.Sprintf("%s %s", tc.op, tc.transform), func(t *testing.T) {
			client, setup := populateDateTable(t, tc.transform)
			var result string
			var err error
			if tc.op == "compact" {
				result, _, err = NewHandler(nil).compactDataFiles(ctx, client, setup.BucketName, setup.tablePath(), config, nil)
			} else {
				result, _, err = NewHandler(nil).rewriteManifests(ctx, client, setup.BucketName, setup.tablePath(), config)
			}
			if err != nil {
				t.Fatalf("%s: %v", tc.op, err)
			}

			state, err := loadCurrentMetadata(ctx, client, setup.BucketName, setup.tablePath())
			if err != nil {
				t.Fatalf("loadCurrentMetadata: %v", err)
			}
			manifests, err := loadCurrentManifests(ctx, client, setup.BucketName, state.DataPath, state.Metadata)
			if err != nil {
				t.Fatalf("loadCurrentManifests: %v", err)
			}
			// what the operation merges, per day: data files or manifests
			got := make(map[any]int)
			for _, mf := range manifests {
				data, err := loadFileByIcebergPath(ctx, client, setup.BucketName, state.DataPath, mf.FilePath())
				if err != nil {
					t.Fatalf("load manifest: %v", err)
				}
				entries, err := iceberg.ReadManifest(mf, bytes.NewReader(data), true)
				if err != nil {
					t.Fatalf("read manifest: %v", err)
				}
				for i, entry := range entries {
					if tc.op == "compact" || i == 0 {
						got[entry.DataFile().Partition()[1000]]++
					}
				}
			}
			if got[iceberg.Date(20527)] != 1 || got[iceberg.Date(20528)] != 2 {
				t.Errorf("left %v, want 2026-03-15 merged into 1 and 2026-03-16 still 2 (%s)", got, result)
			}
		})
	}
}

// A value that is no date is an error, not a filter that matches nothing: the
// job fails, and detection skips the table.
func TestInvalidDateWhere(t *testing.T) {
	ctx := context.Background()
	for _, transform := range []iceberg.Transform{iceberg.IdentityTransform{}, iceberg.DayTransform{}} {
		client, setup := populateDateTable(t, transform)
		for _, where := range []string{
			"dt = 'abc'",
			"dt = ''",
			"dt = '2026-02-30'",
			"dt = '2026-03'",
			"dt = '2026'",
			"dt = '20260315'",
			"dt = 20260315",
			"dt IN ('2026-03-15', 'abc')",
		} {
			config := Config{TargetFileSizeBytes: 256 * 1024 * 1024, MinInputFiles: 2, Operations: "compact", Where: where}
			if _, _, err := NewHandler(nil).compactDataFiles(ctx, client, setup.BucketName, setup.tablePath(), config, nil); !errors.Is(err, errInvalidWhereLiteral) {
				t.Errorf("%s on %s: compact err = %v, want errInvalidWhereLiteral", where, transform, err)
			}
			tables, err := NewHandler(nil).scanTablesForMaintenance(ctx, client, config, "", "", "", 0)
			if err != nil || len(tables) != 0 {
				t.Errorf("%s on %s: detection proposed %d tables, err %v", where, transform, len(tables), err)
			}
		}
	}
}

func TestCompactDataFilesWhereFilter(t *testing.T) {
	fs, client := startFakeFiler(t)

	partitionSpec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{2},
		FieldID:   1000,
		Name:      "name",
		Transform: iceberg.IdentityTransform{},
	})

	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "tbl"}
	populatePartitionedDataTable(t, fs, setup, partitionSpec, [][]partitionedTestFile{
		{
			{Name: "us-1.parquet", Partition: map[int]any{1000: "us"}, Rows: []struct {
				ID   int64
				Name string
			}{{1, "us"}}},
		},
		{
			{Name: "us-2.parquet", Partition: map[int]any{1000: "us"}, Rows: []struct {
				ID   int64
				Name string
			}{{2, "us"}}},
		},
		{
			{Name: "eu-1.parquet", Partition: map[int]any{1000: "eu"}, Rows: []struct {
				ID   int64
				Name string
			}{{3, "eu"}}},
			{Name: "eu-2.parquet", Partition: map[int]any{1000: "eu"}, Rows: []struct {
				ID   int64
				Name string
			}{{4, "eu"}}},
		},
	})

	handler := NewHandler(nil)
	config := Config{
		TargetFileSizeBytes: 256 * 1024 * 1024,
		MinInputFiles:       2,
		MaxCommitRetries:    3,
		Where:               "name = 'us'",
	}

	result, _, err := handler.compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
	if err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	if !strings.Contains(result, "compacted 2 files into 1") {
		t.Fatalf("unexpected result: %q", result)
	}

	state, err := loadCurrentMetadata(context.Background(), client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatalf("loadCurrentMetadata: %v", err)
	}
	manifests, err := loadCurrentManifests(context.Background(), client, setup.BucketName, state.DataPath, state.Metadata)
	if err != nil {
		t.Fatalf("loadCurrentManifests: %v", err)
	}

	var liveDataPaths []string
	for _, mf := range manifests {
		if mf.ManifestContent() != iceberg.ManifestContentData {
			continue
		}
		manifestData, err := loadFileByIcebergPath(context.Background(), client, setup.BucketName, setup.tablePath(), mf.FilePath())
		if err != nil {
			t.Fatalf("load data manifest: %v", err)
		}
		entries, err := iceberg.ReadManifest(mf, bytes.NewReader(manifestData), true)
		if err != nil {
			t.Fatalf("read data manifest: %v", err)
		}
		for _, entry := range entries {
			liveDataPaths = append(liveDataPaths, entry.DataFile().FilePath())
		}
	}

	if len(liveDataPaths) != 3 {
		t.Fatalf("expected 3 live data files after filtered compaction, got %v", liveDataPaths)
	}
	var compactedCount int
	for _, p := range liveDataPaths {
		switch {
		case strings.HasPrefix(p, "s3://tb/ns/tbl/data/compact-"):
			compactedCount++
		case p == "data/eu-1.parquet", p == "data/eu-2.parquet":
		default:
			t.Fatalf("unexpected live data file %q", p)
		}
	}
	if compactedCount != 1 {
		t.Fatalf("expected exactly one compacted file, got %d in %v", compactedCount, liveDataPaths)
	}
}

// euWorkOnly leaves work for compact and rewrite_manifests in partition eu only:
// us has one data file in one manifest, eu has two in two.
var euWorkOnly = [][]string{{"us"}, {"eu"}, {"eu"}}

// populateWhereDetectionTable creates a table partitioned by name. Each element
// of manifests is one manifest, given as the partitions of its data files.
func populateWhereDetectionTable(t *testing.T, manifests [][]string) (*fakeFilerServer, filer_pb.SeaweedFilerClient, tableSetup) {
	t.Helper()

	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "tbl"}
	partitionSpec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{2},
		FieldID:   1000,
		Name:      "name",
		Transform: iceberg.IdentityTransform{},
	})
	var id int64
	groups := make([][]partitionedTestFile, len(manifests))
	for i, partitions := range manifests {
		for _, partition := range partitions {
			id++
			groups[i] = append(groups[i], partitionedTestFile{
				Name:      fmt.Sprintf("%s-%d.parquet", partition, id),
				Partition: map[int]any{1000: partition},
				Rows: []struct {
					ID   int64
					Name string
				}{{id, partition}},
			})
		}
	}
	populatePartitionedDataTable(t, fs, setup, partitionSpec, groups)
	return fs, client, setup
}

// addPositionDeletes adds one manifest with a position delete file for each of
// partitions.
func addPositionDeletes(t *testing.T, fs *fakeFilerServer, client filer_pb.SeaweedFilerClient, setup tableSetup, partitions ...string) {
	t.Helper()

	ctx := context.Background()
	state, err := loadCurrentMetadata(ctx, client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatalf("loadCurrentMetadata: %v", err)
	}
	meta := state.Metadata
	manifests, err := loadCurrentManifests(ctx, client, setup.BucketName, state.DataPath, meta)
	if err != nil {
		t.Fatalf("loadCurrentManifests: %v", err)
	}

	one := int64(1)
	var entries []iceberg.ManifestEntry
	for i, partition := range partitions {
		file := fmt.Sprintf("data/%s-deletes-%d.parquet", partition, i)
		content := positionDeleteParquet(t, []positionDeleteTestRow{{FilePath: "data/" + partition + ".parquet", Pos: int64(i)}})
		putInlineFile(t, fs, setup.BucketName, state.DataPath, file, content)
		entries = append(entries, entryWithSeq(t, meta.PartitionSpec(), iceberg.EntryContentPosDeletes, file, map[int]any{1000: partition}, 1, int64(len(content)), &one, nil))
	}
	deleteManifest, content := writeDeleteManifestForTest(t, "metadata/deletes.avro", meta.FormatVersion(), meta.PartitionSpec(), meta.CurrentSchema(), 1, entries)
	putInlineFile(t, fs, setup.BucketName, state.DataPath, "metadata/deletes.avro", content)

	var list bytes.Buffer
	if err := iceberg.WriteManifestList(meta.FormatVersion(), &list, 1, nil, &one, 0, append(manifests, deleteManifest)); err != nil {
		t.Fatalf("write manifest list: %v", err)
	}
	putInlineFile(t, fs, setup.BucketName, state.DataPath, "metadata/snap-1.avro", list.Bytes())
}

func whereDetectionConfig(op, where string) Config {
	return Config{
		TargetFileSizeBytes:   256 * 1024 * 1024,
		MinInputFiles:         2,
		MinManifestsToRewrite: 2,
		MaxCommitRetries:      3,

		DeleteTargetFileSizeBytes:   64 * 1024 * 1024,
		DeleteMinInputFiles:         2,
		DeleteMaxFileGroupSizeBytes: 128 * 1024 * 1024,
		DeleteMaxOutputFiles:        4,

		Operations: op,
		Where:      where,
	}
}

func detectsMaintenance(t *testing.T, client filer_pb.SeaweedFilerClient, config Config) bool {
	t.Helper()

	tables, err := NewHandler(nil).scanTablesForMaintenance(context.Background(), client, config, "", "", "", 0)
	if err != nil {
		t.Fatalf("scanTablesForMaintenance: %v", err)
	}
	return len(tables) > 0
}

// Detection must propose a table only when the operation has work left once
// where is applied. Otherwise the job commits nothing, the snapshot stays the
// same, and every later detection proposes the table again.
func TestDetectionAppliesWhere(t *testing.T) {
	for _, table := range []struct {
		op        string
		manifests [][]string
		deletes   []string
	}{
		// compact picks files, so it also takes one in a manifest shared with us
		{"compact", [][]string{{"us", "eu"}, {"eu"}}, nil},
		{"rewrite_manifests", euWorkOnly, nil},
		{"rewrite_position_delete_files", euWorkOnly, []string{"us", "eu", "eu"}},
	} {
		op := table.op
		for _, tc := range []struct {
			where    string
			wantWork bool
		}{
			{"", true},
			{"name = 'eu'", true},
			{"name = 'us'", false},
		} {
			t.Run(fmt.Sprintf("%s where %q", op, tc.where), func(t *testing.T) {
				fs, client, setup := populateWhereDetectionTable(t, table.manifests)
				if table.deletes != nil {
					addPositionDeletes(t, fs, client, setup, table.deletes...)
				}
				config := whereDetectionConfig(op, tc.where)

				detected := detectsMaintenance(t, client, config)

				run := NewHandler(nil).rewriteManifests
				switch op {
				case "rewrite_position_delete_files":
					run = NewHandler(nil).rewritePositionDeleteFiles
				case "compact":
					run = func(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketName, tablePath string, config Config) (string, map[string]int64, error) {
						return NewHandler(nil).compactDataFiles(ctx, client, bucketName, tablePath, config, nil)
					}
				}
				result, _, err := run(context.Background(), client, setup.BucketName, setup.tablePath(), config)
				if err != nil {
					t.Fatalf("%s: %v", op, err)
				}
				state, err := loadCurrentMetadata(context.Background(), client, setup.BucketName, setup.tablePath())
				if err != nil {
					t.Fatalf("loadCurrentMetadata: %v", err)
				}
				if committed := state.Metadata.CurrentSnapshot().SnapshotID != 1; committed != tc.wantWork {
					t.Fatalf("%s committed = %v, want %v (%s)", op, committed, tc.wantWork, result)
				}

				if detected != tc.wantWork {
					t.Errorf("detection proposed the table = %v, want %v: %s answered %q", detected, tc.wantWork, op, result)
				}
			})
		}
	}
}

// The planning index caches the answer per snapshot, so an answer computed for
// one where must not be reused for another while the table is unchanged.
func TestDetectionAfterWhereChange(t *testing.T) {
	for _, op := range []string{"compact", "rewrite_manifests"} {
		for _, wheres := range [][]string{
			{"name = 'eu'", "name = 'us'"},
			{"name = 'us'", "name = 'eu'"},
			{"name = 'us'", ""},
			{"", "name = 'us'"},
		} {
			t.Run(fmt.Sprintf("%s %q then %q", op, wheres[0], wheres[1]), func(t *testing.T) {
				_, client, _ := populateWhereDetectionTable(t, euWorkOnly)
				for _, where := range wheres {
					want := where != "name = 'us'"
					if got := detectsMaintenance(t, client, whereDetectionConfig(op, where)); got != want {
						t.Errorf("where %s: detection proposed the table = %v, want %v", where, got, want)
					}
				}
			})
		}
	}
}

// expectNoManifestRewrite checks that eu has too few manifests to merge, for
// detection and for the job.
func expectNoManifestRewrite(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) {
	t.Helper()

	config := whereDetectionConfig("rewrite_manifests", "name = 'eu'")
	if detectsMaintenance(t, client, config) {
		t.Error("detection proposed the table")
	}
	result, _, err := NewHandler(nil).rewriteManifests(context.Background(), client, setup.BucketName, setup.tablePath(), config)
	if err != nil {
		t.Fatalf("rewriteManifests: %v", err)
	}
	state, err := loadCurrentMetadata(context.Background(), client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatalf("loadCurrentMetadata: %v", err)
	}
	if state.Metadata.CurrentSnapshot().SnapshotID != 1 {
		t.Errorf("rewrite_manifests committed: %s", result)
	}
}

// A manifest that also holds files outside where is left alone.
func TestDetectionSkipsMixedManifest(t *testing.T) {
	_, client, setup := populateWhereDetectionTable(t, [][]string{{"eu", "us"}, {"eu"}})
	expectNoManifestRewrite(t, client, setup)
}

// Delete manifests are never merged, so one inside where does not count.
func TestDetectionSkipsDeleteManifest(t *testing.T) {
	fs, client, setup := populateWhereDetectionTable(t, [][]string{{"us"}, {"eu"}})
	addPositionDeletes(t, fs, client, setup, "eu")
	expectNoManifestRewrite(t, client, setup)
}

// Detection stops reading manifests once enough lie inside where.
func TestDetectionStopsAtManifestThreshold(t *testing.T) {
	fs, client, setup := populateWhereDetectionTable(t, [][]string{{"eu"}, {"eu"}, {"us"}})
	metaDir := path.Join(s3tables.TablesPath, setup.BucketName, setup.tablePath(), "metadata")
	fs.putEntry(metaDir, "where-manifest-3.avro", &filer_pb.Entry{Name: "where-manifest-3.avro", Content: []byte("broken")})
	if !detectsMaintenance(t, client, whereDetectionConfig("rewrite_manifests", "name = 'eu'")) {
		t.Error("detection read past the manifests it needed")
	}
}

// A repeated scan answers from the planning index, without reading manifests.
// The filter must be one with work: a failed read also leaves the table
// unproposed, which for a filter without work looks like a cached answer.
func TestDetectionReusesPlanningIndexForSameWhere(t *testing.T) {
	for _, op := range []string{"compact", "rewrite_manifests"} {
		t.Run(op, func(t *testing.T) {
			fs, client, setup := populateWhereDetectionTable(t, euWorkOnly)
			config := whereDetectionConfig(op, "name = 'eu'")
			if !detectsMaintenance(t, client, config) {
				t.Fatal("first scan did not propose the table")
			}

			metaDir := path.Join(s3tables.TablesPath, setup.BucketName, setup.tablePath(), "metadata")
			fs.putEntry(metaDir, "snap-1.avro", &filer_pb.Entry{Name: "snap-1.avro", Content: []byte("broken")})
			if !detectsMaintenance(t, client, config) {
				t.Error("second scan did not use the planning index")
			}
		})
	}
}

// An empty where adds nothing to the cache keys, so a rewrite_manifests index
// cached before where was part of its key stays valid.
func TestPlanningIndexKeyWithoutWhere(t *testing.T) {
	config := whereDetectionConfig("compact", "")
	if hash := compactionPlanningConfigHash(config); strings.Contains(hash, "where") {
		t.Errorf("compaction key changed for an empty where: %s", hash)
	}

	var index planningIndex
	if err := json.Unmarshal([]byte(`{"rewriteManifests":{"threshold":2,"eligible":true}}`), &index); err != nil {
		t.Fatalf("parse planning index: %v", err)
	}
	if eligible, ok := index.rewriteManifestsEligible(config); !ok || !eligible {
		t.Errorf("rewriteManifestsEligible = %v, %v, want the cached answer", eligible, ok)
	}
}

// rewrite_manifests merges the manifests inside where and keeps every other
// one as it is: outside where, partly inside, or without live files.
func TestRewriteManifestsKeepsManifestsOutsideWhere(t *testing.T) {
	ctx := context.Background()
	fs, client, setup := populateWhereDetectionTable(t, euWorkOnly)
	state, err := loadCurrentMetadata(ctx, client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatalf("loadCurrentMetadata: %v", err)
	}
	one := int64(1)
	entry := func(status iceberg.ManifestEntryStatus, file, partition string) iceberg.ManifestEntry {
		added := entryWithSeq(t, state.Metadata.PartitionSpec(), iceberg.EntryContentData, file, map[int]any{1000: partition}, 1, 1, &one, nil)
		return iceberg.NewManifestEntry(status, &one, &one, &one, added.DataFile())
	}
	writeCurrentSnapshotManifests(t, fs, setup, state.Metadata, [][]iceberg.ManifestEntry{
		{entry(iceberg.EntryStatusADDED, "eu-1", "eu")},
		{entry(iceberg.EntryStatusADDED, "eu-2", "eu")},
		{entry(iceberg.EntryStatusADDED, "eu-3", "eu"), entry(iceberg.EntryStatusADDED, "us-1", "us")},
		{entry(iceberg.EntryStatusADDED, "us-2", "us")},
		{entry(iceberg.EntryStatusDELETED, "eu-4", "eu")},
	})

	if _, _, err := NewHandler(nil).rewriteManifests(ctx, client, setup.BucketName, setup.tablePath(), whereDetectionConfig("rewrite_manifests", "name = 'eu'")); err != nil {
		t.Fatalf("rewriteManifests: %v", err)
	}

	state, err = loadCurrentMetadata(ctx, client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatalf("loadCurrentMetadata: %v", err)
	}
	manifests, err := loadCurrentManifests(ctx, client, setup.BucketName, state.DataPath, state.Metadata)
	if err != nil {
		t.Fatalf("loadCurrentManifests: %v", err)
	}
	var got []string
	for _, mf := range manifests {
		data, err := loadFileByIcebergPath(ctx, client, setup.BucketName, state.DataPath, mf.FilePath())
		if err != nil {
			t.Fatalf("load manifest: %v", err)
		}
		entries, err := iceberg.ReadManifest(mf, bytes.NewReader(data), true)
		if err != nil {
			t.Fatalf("read manifest: %v", err)
		}
		var files []string
		for _, e := range entries {
			files = append(files, e.DataFile().FilePath())
		}
		got = append(got, strings.Join(files, "+"))
	}
	slices.Sort(got)
	if want := []string{"", "eu-1+eu-2", "eu-3+us-1", "us-2"}; !slices.Equal(got, want) {
		t.Errorf("live files per manifest = %q, want %q", got, want)
	}
}

// A value the partition type cannot hold fails the job. It is not a filter that
// matches nothing.
func TestRewriteManifestsFailsOnMistypedWhere(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "tbl"}
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "id", Transform: iceberg.IdentityTransform{}})
	populatePartitionedDataTable(t, fs, setup, spec, [][]partitionedTestFile{{{Name: "1.parquet", Partition: map[int]any{1000: int64(1)}}}})

	result, _, err := NewHandler(nil).rewriteManifests(context.Background(), client, setup.BucketName, setup.tablePath(), whereDetectionConfig("rewrite_manifests", "id = 'abc'"))
	if err == nil {
		t.Errorf("rewriteManifests answered %q, want an error", result)
	}
}
