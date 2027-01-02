package iceberg

import (
	"bytes"
	"context"
	"fmt"
	"path"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/twmb/avro/ocf"
)

var threeManifestsConfig = Config{Operations: "rewrite_manifests", MinInputFiles: 3, MinManifestsToRewrite: 3, MaxCommitRetries: 3}

// populateThreeManifests makes a table of the given format version out of three
// commits, each adding a manifest with one file of one row.
func populateThreeManifests(t *testing.T, version int) *topicTableFixture {
	t.Helper()
	fs, client := startFsyncFiler(t)
	schema, err := topictable.Schema(nil)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := topictable.PartitionSpec(schema)
	if err != nil {
		t.Fatal(err)
	}
	f := &appendFixture{fs: fs, client: client, setup: tableSetup{
		BucketName: "lake", Namespace: "ns", TableName: "rows", Schema: schema, Spec: &spec,
		Properties: iceberg.Properties{"format-version": fmt.Sprint(version)},
	}}
	populateTable(t, fs.fakeFilerServer, f.setup)
	for i := range 3 {
		w := f.writer(t)
		f.write(t, w, fmt.Sprintf("p%d", i), 1<<20, rawEntry(int64(i), appendDay, "v"))
		w.manifestPrefix = "append"
		if _, _, err := w.commit(context.Background(), f.setup.tablePath(), f.state(t).MetadataFileName,
			func(table.Metadata) error { return nil },
			func(table.Metadata) (*tableAppend, error) { return &tableAppend{}, nil }); err != nil {
			t.Fatal(err)
		}
	}
	if meta := f.state(t).Metadata; meta.FormatVersion() != version {
		t.Fatalf("populated a v%d table, want v%d", meta.FormatVersion(), version)
	}
	return &topicTableFixture{client: client, setup: f.setup}
}

// fileOrigin is the commit a manifest entry says its file came from.
type fileOrigin struct {
	snapshotID, dataSequenceNumber, fileSequenceNumber int64
}

// manifestEntries reads the entries of the current snapshot, by file.
func manifestEntries(t *testing.T, f *topicTableFixture) (map[string]iceberg.ManifestEntry, []iceberg.ManifestFile) {
	t.Helper()
	meta := currentTableMetadata(t, f.client, f.setup)
	manifests := currentManifests(t, f.client, f.setup)
	found := map[string]iceberg.ManifestEntry{}
	for _, mf := range manifests {
		data, err := loadFileByIcebergPath(context.Background(), f.client, f.setup.BucketName, f.setup.dataPath(), mf.FilePath())
		if err != nil {
			t.Fatal(err)
		}
		entries, err := s3tables.ReadManifest(mf, data, false, specByID(meta), meta.CurrentSchema())
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			name := entry.DataFile().FilePath()
			if found[name] != nil {
				t.Errorf("%s is listed twice", name)
			}
			found[name] = entry
		}
	}
	return found, manifests
}

func fileOrigins(t *testing.T, f *topicTableFixture) map[string]fileOrigin {
	t.Helper()
	entries, _ := manifestEntries(t, f)
	origins := map[string]fileOrigin{}
	for name, entry := range entries {
		origin := fileOrigin{snapshotID: entry.SnapshotID(), dataSequenceNumber: entry.DataSequenceNumber()}
		if n := entry.FileSequenceNumber(); n != nil {
			origin.fileSequenceNumber = *n
		}
		origins[name] = origin
	}
	return origins
}

func manifestRewriteProposed(t *testing.T, f *topicTableFixture) bool {
	t.Helper()
	tables, err := NewHandler(nil).scanTablesForMaintenance(context.Background(), f.client, threeManifestsConfig, "", "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	return len(tables) == 1
}

func rewriteThreeManifests(t *testing.T, f *topicTableFixture) {
	t.Helper()
	result, _, err := NewHandler(nil).rewriteManifests(context.Background(), f.client, f.setup.BucketName, f.setup.tablePath(), threeManifestsConfig)
	if err != nil {
		t.Fatalf("rewriteManifests: %v", err)
	}
	if want := "rewrote 3 manifests into 1 (3 entries)"; result != want {
		t.Fatalf("rewriteManifests = %q, want %q", result, want)
	}
}

// The scan proposes a manifest rewrite whatever the table's format version, so
// the rewrite has to succeed in each, or the scan proposes it for ever. It moves
// files between manifests and changes no row, and no file's origin.
func TestRewriteManifestsInEachFormatVersion(t *testing.T) {
	for _, version := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			f := populateThreeManifests(t, version)
			rows, origins := f.allRows(t), fileOrigins(t, f)
			if len(rows) != 3 || len(origins) != 3 {
				t.Fatalf("populated %d rows in %d files, want 3 in 3", len(rows), len(origins))
			}
			if !manifestRewriteProposed(t, f) {
				t.Fatal("the scan did not propose the rewrite")
			}

			rewriteThreeManifests(t, f)

			if got := f.allRows(t); !reflect.DeepEqual(got, rows) {
				t.Errorf("rows after the rewrite: %+v, want %+v", got, rows)
			}
			if got := fileOrigins(t, f); !reflect.DeepEqual(got, origins) {
				t.Errorf("files after the rewrite came from %+v, want %+v", got, origins)
			}
			if manifestRewriteProposed(t, f) {
				t.Error("the scan proposes the rewrite again")
			}
		})
	}
}

// The files of a merged manifest were in the table before, so it has to list
// them as existing. Listed as added they count as files the rewrite brought, and
// Iceberg Java before 1.10 deletes them when it expires a rewrite that main was
// rolled back past, though main still reads them.
func TestRewriteManifestsAddsNoFile(t *testing.T) {
	for _, version := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			f := populateThreeManifests(t, version)
			rewriteThreeManifests(t, f)

			entries, manifests := manifestEntries(t, f)
			if len(manifests) != 1 || len(entries) != 3 {
				t.Fatalf("%d files in %d manifests, want 3 in 1", len(entries), len(manifests))
			}
			for name, entry := range entries {
				if entry.Status() != iceberg.EntryStatusEXISTING {
					t.Errorf("%s has status %d, want existing (%d)", name, entry.Status(), iceberg.EntryStatusEXISTING)
				}
			}
			if added, existing := manifests[0].AddedDataFiles(), manifests[0].ExistingDataFiles(); added != 0 || existing != 3 {
				t.Errorf("the merged manifest counts %d added and %d existing files, want 0 and 3", added, existing)
			}
		})
	}
}

func TestCollectSnapshotFilesReadsASharedManifestOnce(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := populateSmallManifests(t, fs)
	lookups := make(map[string]int)
	fs.beforeLookup = func(_ *fakeFilerServer, req *filer_pb.LookupDirectoryEntryRequest) { lookups[req.Name]++ }

	snapshots := []table.Snapshot{{SnapshotID: 1, ManifestList: "metadata/snap-1.avro"}, {SnapshotID: 2, ManifestList: "metadata/snap-1.avro"}}
	files, err := collectSnapshotFiles(context.Background(), client, setup.BucketName, setup.dataPath(), snapshots)
	if err != nil {
		t.Fatal(err)
	}
	if lookups["snap-1.avro"] != 1 {
		t.Errorf("the manifest list was read %d times", lookups["snap-1.avro"])
	}
	for i := 1; i <= 5; i++ {
		manifest := fmt.Sprintf("small-manifest-%d.avro", i)
		if lookups[manifest] != 1 {
			t.Errorf("%s was read %d times", manifest, lookups[manifest])
		}
		for _, file := range []string{"metadata/" + manifest, fmt.Sprintf("data/rewrite-%d.parquet", i)} {
			if _, ok := files[file]; !ok {
				t.Errorf("%s is missing", file)
			}
		}
	}
}

// A delete decision must not be based on the part of a manifest that could be
// read before the damage.
func TestCollectSnapshotFilesRefusesAManifestDamagedAfterItsFirstEntry(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := populateSmallManifests(t, fs)
	dir := path.Join(s3tables.TablesPath, setup.BucketName, setup.tablePath(), "metadata")
	entry := fs.getEntry(dir, "small-manifest-3.avro")

	reader, err := ocf.NewReader(bytes.NewReader(entry.Content))
	if err != nil {
		t.Fatal(err)
	}
	var record map[string]any
	if err := reader.Decode(&record); err != nil {
		t.Fatal(err)
	}
	metadata := make(map[string][]byte)
	for key, value := range reader.Metadata() {
		if !strings.HasPrefix(key, "avro.") {
			metadata[key] = value
		}
	}
	var damaged bytes.Buffer
	writer, err := ocf.NewWriter(&damaged, reader.Schema(), ocf.WithSchema(string(reader.Metadata()["avro.schema"])), ocf.WithMetadata(metadata))
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []int32{int32(iceberg.EntryStatusADDED), 7} {
		record["status"] = status
		if err := writer.Encode(record); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	fs.putEntry(dir, entry.Name, &filer_pb.Entry{Name: entry.Name, Content: damaged.Bytes(), Attributes: entry.Attributes})

	files, err := collectSnapshotFiles(context.Background(), client, setup.BucketName, setup.dataPath(), []table.Snapshot{{SnapshotID: 1, ManifestList: "metadata/snap-1.avro"}})
	if err == nil || !strings.Contains(err.Error(), "invalid status: 7") {
		t.Errorf("got error %v, want the invalid status", err)
	}
	if files != nil {
		t.Errorf("got %d files from a damaged manifest", len(files))
	}
}
