package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

func TestLookupKeepsToTableDirectory(t *testing.T) {
	fs, client := startFakeFiler(t)
	for _, dir := range []string{"ns/t/data", "ns/t/data/a=1", "ns/my t/data", "ns/t-2/data", "ns/data", "other/t/data"} {
		fs.putEntry(path.Join(s3tables.TablesPath, "b", dir), "0.parquet", &filer_pb.Entry{Name: "0.parquet", Content: []byte(dir)})
	}

	for _, tc := range []struct{ dataPath, ref string }{
		{"ns/t", "data/0.parquet"},
		{"ns/t", "s3://b/ns/t/data/0.parquet"},
		{"ns/t", "s3a://b/ns/t/data/0.parquet"},
		{"ns/t", "/buckets/b/ns/t/data/0.parquet"},
		{"ns/t", "s3://b/ns/t/data/a%3D1/0.parquet"},
		{"ns/t", "s3://b/other/../ns/t/data/0.parquet"},
		{"ns/my t", "s3://b/ns/my%20t/data/0.parquet"},
	} {
		if _, err := loadFileByIcebergPath(context.Background(), client, "b", tc.dataPath, tc.ref); err != nil {
			t.Errorf("load %q of table %s: %v", tc.ref, tc.dataPath, err)
		}
		if outsideTable("b", tc.dataPath, tc.ref) {
			t.Errorf("%q counts as outside table %s", tc.ref, tc.dataPath)
		}
	}

	for _, ref := range []string{
		"s3://b/other/t/data/0.parquet",
		"/buckets/b/other/t/data/0.parquet",
		"s3://b/ns/t-2/data/0.parquet",
		"s3://b/ns/data/0.parquet",
		"s3://b/ns/t/../t-2/data/0.parquet",
		"s3://b/ns/t/data/x%2F..%2F..%2F..%2Ft-2/data/0.parquet",
		"s3://b/ns/t/data/x%2F%2E%2E%2F%2E%2E%2F%2E%2E%2Ft-2/data/0.parquet",
		"s3://b/ns/t/data/x%252F%252E%252E%252F%252E%252E%252F%252E%252E%252Ft-2/data/0.parquet",
	} {
		if data, err := loadFileByIcebergPath(context.Background(), client, "b", "ns/t", ref); !errors.Is(err, errOutsideTable) {
			t.Errorf("load %q = %q, %v, want %v", ref, data, err, errOutsideTable)
		}
	}
}

func TestLoadMetadataKeepsToTableDirectory(t *testing.T) {
	fs, client := startFakeFiler(t)
	metaJSON, err := json.Marshal(buildTestMetadata(t, nil, nil, 0, nil, nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	fs.putEntry(path.Join(s3tables.TablesPath, "b/other/t/metadata"), "v2.metadata.json", &filer_pb.Entry{Name: "v2.metadata.json", Content: metaJSON})

	record := `{"metadataVersion":2,"metadataLocation":"s3://b/ns/t/metadata/v1-x%2F..%2F..%2F..%2F..%2Fother%2Ft%2Fmetadata%2Fv2.metadata.json"}`
	state, err := parseTableMetadataEnvelope([]byte(record), "b", "ns/t")
	if err != nil {
		t.Fatal(err)
	}
	if err := state.loadMetadata(context.Background(), client, "b"); !errors.Is(err, errOutsideTable) {
		t.Fatalf("loadMetadata = %v, want %v", err, errOutsideTable)
	}
}

type testRow = struct {
	ID   int64
	Name string
}

type testDataFile = struct {
	Name string
	Rows []testRow
}

type testDeleteRow = struct {
	FilePath string
	Pos      int64
}

type testDeleteFile = struct {
	Name string
	Rows []testDeleteRow
}

type testEqDeleteFile = struct {
	Name     string
	FieldIDs []int
	Rows     []testRow
}

var (
	tableFilesSetup = tableSetup{BucketName: "lake", Namespace: "ns", TableName: "t", DataPath: "ns/t-0cd81bca"}

	tableFilesConfig = Config{
		TargetFileSizeBytes: 256 * 1024 * 1024,
		MinInputFiles:       2,
		MaxCommitRetries:    3,
		ApplyDeletes:        true,
		Operations:          "compact",
	}
)

const landing = "../../landing/"

func livePaths(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) []string {
	t.Helper()
	data, deletes := liveFiles(t, client, setup)
	var paths []string
	for _, file := range append(data, deletes...) {
		paths = append(paths, file.FilePath())
	}
	slices.Sort(paths)
	return paths
}

// A file added from elsewhere in the bucket stays in the table as it is, and
// the table's own files are still merged.
func TestCompactLeavesFilesOutsideTable(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableFilesSetup
	populateTableWithDeleteFiles(t, fs, setup, []testDataFile{
		{"d1.parquet", []testRow{{1, "a"}}},
		{landing + "x1.parquet", []testRow{{2, "x"}}},
		{landing + "x2.parquet", []testRow{{3, "x"}}},
		{"d2.parquet", []testRow{{4, "b"}}},
	}, nil, nil)
	if !detectsMaintenance(t, client, tableFilesConfig) {
		t.Fatal("two files of the table can be merged, but detection found no work")
	}

	result, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), tableFilesConfig, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(result, "compacted 2 files into 1") {
		t.Fatalf("result = %q", result)
	}
	files := livePaths(t, client, setup)
	if len(files) != 3 || files[0] != "s3://lake/ns/landing/x1.parquet" || files[1] != "s3://lake/ns/landing/x2.parquet" ||
		!strings.HasPrefix(files[2], "s3://lake/ns/t-0cd81bca/data/compact-") {
		t.Fatalf("live files = %q", files)
	}
	if detectsMaintenance(t, client, tableFilesConfig) {
		t.Fatal("only files outside the table are left, but detection found work")
	}
}

func TestCompactNeedsManifestListOfTable(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableFilesSetup
	populateTableWithDeleteFiles(t, fs, setup, []testDataFile{
		{"d1.parquet", []testRow{{1, "a"}}},
		{"d2.parquet", []testRow{{2, "b"}}},
	}, nil, nil)
	// a second table whose record carries the first one's snapshot
	nsPath := path.Join(s3tables.TablesPath, setup.BucketName, setup.Namespace)
	record := string(fs.getEntry(nsPath, setup.TableName).Extended[s3tables.ExtendedKeyMetadata])
	record = strings.Replace(record, `"metadataLocation":"s3://lake/ns/t-0cd81bca/`, `"metadataLocation":"s3://lake/ns/other/`, 1)
	fs.putEntry(nsPath, "other", &filer_pb.Entry{Name: "other", IsDirectory: true,
		Extended: map[string][]byte{s3tables.ExtendedKeyMetadata: []byte(record)}})

	_, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, "ns/other", tableFilesConfig, nil)
	if !errors.Is(err, errOutsideTable) {
		t.Fatalf("compactDataFiles = %v, want %v", err, errOutsideTable)
	}
	if written := fs.listDir(path.Join(nsPath, "other/data")); len(written) != 0 {
		t.Fatalf("compaction wrote %v", written)
	}
}

// Deletes the worker does not read still apply, so nothing is merged without
// them, and the delete files of the table itself are still rewritten.
func TestDeleteFilesOutsideTable(t *testing.T) {
	const d1 = "s3://lake/ns/t-0cd81bca/data/d1.parquet"
	setup := tableFilesSetup
	data := []testDataFile{
		{"d1.parquet", []testRow{{1, "a"}, {2, "b"}, {3, "c"}}},
		{"d2.parquet", []testRow{{4, "d"}}},
	}
	outside := testDeleteFile{landing + "pd0.parquet", []testDeleteRow{{d1, 0}}}

	for name, deletes := range map[string]struct {
		pos []testDeleteFile
		eq  []testEqDeleteFile
	}{
		"position": {pos: []testDeleteFile{outside}},
		"equality": {eq: []testEqDeleteFile{{landing + "ed0.parquet", []int{1}, []testRow{{1, "a"}}}}},
	} {
		t.Run("compact "+name, func(t *testing.T) {
			fs, client := startFakeFiler(t)
			populateTableWithDeleteFiles(t, fs, setup, data, deletes.pos, deletes.eq)
			config := normalizeDetectionConfig(tableFilesConfig)
			if !detectsMaintenance(t, client, config) {
				t.Fatal("detection found no work before the table was tried")
			}
			before := livePaths(t, client, setup)
			result, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
			if err != nil || !strings.HasPrefix(result, "compaction skipped") {
				t.Fatalf("compactDataFiles = %q, %v", result, err)
			}
			if after := livePaths(t, client, setup); !slices.Equal(before, after) {
				t.Fatalf("live files went from %q to %q", before, after)
			}
			if detectsMaintenance(t, client, config) {
				t.Fatal("the same snapshot is proposed again")
			}
			config.MinInputFiles = 3
			if state, err := loadCurrentMetadata(context.Background(), client, setup.BucketName, setup.tablePath()); err != nil {
				t.Fatal(err)
			} else if _, cached := state.PlanningIndex.compactionEligible(config); cached {
				t.Fatal("the cached answer survives a change of the settings")
			}
		})
	}

	t.Run("rewrite_position_delete_files", func(t *testing.T) {
		fs, client := startFakeFiler(t)
		populateTableWithDeleteFiles(t, fs, setup, data, []testDeleteFile{
			outside,
			{"pd1.parquet", []testDeleteRow{{d1, 1}}},
			{"pd2.parquet", []testDeleteRow{{d1, 2}}},
		}, nil)
		result, _, err := NewHandler(nil).rewritePositionDeleteFiles(context.Background(), client, setup.BucketName, setup.tablePath(), twoDeleteFilesRewriteConfig)
		if err != nil {
			t.Fatal(err)
		}
		files := livePaths(t, client, setup)
		if len(files) != 4 || files[0] != "s3://lake/ns/landing/pd0.parquet" || !strings.Contains(files[3], "/data/rewrite-delete-") {
			t.Fatalf("%s: live files = %q", result, files)
		}
	})
}
