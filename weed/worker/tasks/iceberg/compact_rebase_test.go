package iceberg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"sort"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// commitGeoChange commits, as another writer would, a snapshot that adds files, drops the data files named in drop
// (each has a manifest of its own, populateGeoTable) and adds a delete file when deletes is set.
func commitGeoChange(t *testing.T, fs *fakeFilerServer, client filer_pb.SeaweedFilerClient, setup tableSetup, add []geoFile, drop map[string]bool, deletes bool) {
	t.Helper()
	ctx := context.Background()
	state, err := loadCurrentMetadata(ctx, client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatal(err)
	}
	meta := state.Metadata
	manifests, err := loadCurrentManifests(ctx, client, setup.BucketName, state.DataPath, meta)
	if err != nil {
		t.Fatal(err)
	}
	head := meta.CurrentSnapshot()
	snapID, seq, version := head.SnapshotID+1000, head.SequenceNumber+1, meta.FormatVersion()
	dir := path.Join(s3tables.TablesPath, setup.BucketName, setup.dataPath())
	put := func(sub, name string, data []byte) {
		fs.putEntry(path.Join(dir, sub), name, &filer_pb.Entry{Name: name, Content: data, Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(data))}})
	}
	kept := manifests[:0:0]
	for _, mf := range manifests {
		data, err := loadFileByIcebergPath(ctx, client, setup.BucketName, state.DataPath, mf.FilePath())
		if err != nil {
			t.Fatal(err)
		}
		entries, err := iceberg.ReadManifest(mf, bytes.NewReader(data), true)
		if err != nil {
			t.Fatal(err)
		}
		if !drop[path.Base(entries[0].DataFile().FilePath())] {
			kept = append(kept, mf)
		}
	}
	write := func(name string, content iceberg.ManifestContent, entry iceberg.ManifestEntry) {
		mf, data, err := writeManifestWithContent(setup.fileRef("metadata", name), version, meta.PartitionSpec(), meta.CurrentSchema(), snapID, []iceberg.ManifestEntry{entry}, content)
		if err != nil {
			t.Fatal(err)
		}
		put("metadata", name, data)
		kept = append(kept, mf)
	}
	for _, f := range add {
		data := writeGeoParquet(t, f.Rows, "")
		put("data", f.Name, data)
		df, err := iceberg.NewDataFileBuilder(meta.PartitionSpec(), iceberg.EntryContentData, setup.fileRef("data", f.Name), iceberg.ParquetFile, map[int]any{}, nil, nil, int64(len(f.Rows)), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		if xmin, ymin, xmax, ymax, ok := footerGeoBox(t, data); ok {
			df.LowerBoundValues(map[int][]byte{geoTestGeomField: xyBound(xmin, ymin)})
			df.UpperBoundValues(map[int][]byte{geoTestGeomField: xyBound(xmax, ymax)})
		}
		write(fmt.Sprintf("m-%d-%s.avro", snapID, f.Name), iceberg.ManifestContentData, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, df.Build()))
	}
	if deletes {
		df, err := iceberg.NewDataFileBuilder(meta.PartitionSpec(), iceberg.EntryContentPosDeletes, setup.fileRef("data", "del.parquet"), iceberg.ParquetFile, map[int]any{}, nil, nil, 1, 100)
		if err != nil {
			t.Fatal(err)
		}
		write(fmt.Sprintf("m-%d-deletes.avro", snapID), iceberg.ManifestContentDeletes, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, df.Build()))
	}
	var list bytes.Buffer
	firstRowID := rowLineageFirstRowID(meta)
	added, err := writeManifestList(version, &list, snapID, &head.SnapshotID, &seq, firstRowID, kept)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("snap-%d.avro", snapID)
	put("metadata", name, list.Bytes())
	err = NewHandler(nil).commitWithRetry(ctx, client, setup.BucketName, setup.tablePath(), state.MetadataFileName, Config{}, func(_ table.Metadata, b *table.MetadataBuilder) error {
		snap := &table.Snapshot{SnapshotID: snapID, ParentSnapshotID: &head.SnapshotID, SequenceNumber: seq, TimestampMs: head.TimestampMs + 5,
			ManifestList: setup.fileRef("metadata", name), Summary: &table.Summary{Operation: table.OpAppend, Properties: map[string]string{}}}
		setRowLineage(snap, version, firstRowID, added)
		if err := b.AddSnapshot(snap); err != nil {
			return err
		}
		return b.SetSnapshotRef(table.MainBranch, snapID, table.BranchRef)
	})
	if err != nil {
		t.Fatalf("commit the other writer's change: %v", err)
	}
}

// geoRowIDs is every live row of the table, id -> _row_id (the file's own column, else inherited), and fails on a row
// that appears twice or a _row_id held by two rows.
func geoRowIDs(t *testing.T, fs *fakeFilerServer, client filer_pb.SeaweedFilerClient, setup tableSetup) map[int64]int64 {
	t.Helper()
	rows, holder := map[int64]int64{}, map[int64]int64{}
	for _, e := range currentDataEntries(t, client, setup) {
		name := path.Base(e.DataFile().FilePath())
		entry := fs.getEntry(path.Join(s3tables.TablesPath, setup.BucketName, setup.dataPath(), "data"), name)
		if entry == nil {
			t.Fatalf("the table names %s, which does not exist", name)
		}
		for i, r := range readSpatialOutput(t, entry.Content) {
			var rowID int64
			switch first := e.DataFile().FirstRowID(); {
			case r.RowID != nil:
				rowID = *r.RowID
			case first != nil:
				rowID = *first + int64(i)
			default:
				t.Fatalf("%s: row %d has no _row_id", name, r.ID)
			}
			if _, dup := rows[r.ID]; dup {
				t.Fatalf("row %d is in the table twice", r.ID)
			}
			if other, dup := holder[rowID]; dup {
				t.Fatalf("rows %d and %d share _row_id %d", other, r.ID, rowID)
			}
			rows[r.ID], holder[rowID] = rowID, r.ID
		}
	}
	return rows
}

// While a merge runs, another writer commits. Appended files are carried on beside the merged one; a commit that took a
// merged file away, added deletes or changed the schema refuses the merge and leaves the table as that writer left it.
func TestCompactCommitsOverAppendsOnly(t *testing.T) {
	late := geoFile{Name: "late.parquet"}
	for i := int64(0); i < 40; i++ {
		late.Rows = append(late.Rows, geoRow{ID: 9000 + i, Geom: wkbPoint(float64(i)/10, 1)})
	}
	for _, tc := range []struct {
		name   string
		change func(*testing.T, *fakeFilerServer, filer_pb.SeaweedFilerClient, tableSetup)
		late   bool // the change comes while the compaction commits, not while it merges
		stale  bool
	}{
		{"an append", func(t *testing.T, fs *fakeFilerServer, c filer_pb.SeaweedFilerClient, s tableSetup) {
			commitGeoChange(t, fs, c, s, []geoFile{late}, nil, false)
		}, false, false},
		{"an append during the commit", func(t *testing.T, fs *fakeFilerServer, c filer_pb.SeaweedFilerClient, s tableSetup) {
			commitGeoChange(t, fs, c, s, []geoFile{late}, nil, false)
		}, true, false},
		{"a merged file dropped", func(t *testing.T, fs *fakeFilerServer, c filer_pb.SeaweedFilerClient, s tableSetup) {
			commitGeoChange(t, fs, c, s, []geoFile{late}, map[string]bool{"s01.parquet": true}, false)
		}, false, true},
		{"deletes added", func(t *testing.T, fs *fakeFilerServer, c filer_pb.SeaweedFilerClient, s tableSetup) {
			commitGeoChange(t, fs, c, s, nil, nil, true)
		}, false, true},
		{"an append and a new column", func(t *testing.T, fs *fakeFilerServer, c filer_pb.SeaweedFilerClient, s tableSetup) {
			commitGeoChange(t, fs, c, s, []geoFile{late}, nil, false)
			changeTable(t, c, s, func(meta table.Metadata, b *table.MetadataBuilder) error {
				fields := append(meta.CurrentSchema().Fields(), iceberg.NestedField{ID: meta.LastColumnID() + 1, Name: "added", Type: iceberg.PrimitiveTypes.String})
				if err := b.AddSchema(iceberg.NewSchema(meta.CurrentSchema().ID+1, fields...)); err != nil {
					return err
				}
				return b.SetCurrentSchemaID(-1)
			})
		}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, client := startFakeFiler(t)
			setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "geo"}
			populateGeoTable(t, fs, setup, scatteredGeoFiles(4, 50, 3), geoTableOptions{})
			before := geoRowIDs(t, fs, client, setup)
			config := Config{SpatialClustering: true, TargetFileSizeBytes: 64 << 20, MinInputFiles: 2, MaxCommitRetries: 3, ApplyDeletes: true}
			var during map[int64]int64
			var head table.Metadata
			change := func() {
				tc.change(t, fs, client, setup)
				during, head = geoRowIDs(t, fs, client, setup), currentTableMetadata(t, client, setup)
			}
			_, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, func(int, int) {
				if !tc.late { // the files are merged, nothing is committed
					change()
					return
				}
				fs.beforeUpdate = func(*fakeFilerServer, *filer_pb.UpdateEntryRequest) error {
					change()
					return nil
				}
			})
			after := geoRowIDs(t, fs, client, setup)
			if fmt.Sprint(sorted(after)) != fmt.Sprint(sorted(during)) {
				t.Errorf("rows and row ids changed: %d before the commit, %d after", len(during), len(after))
			}
			meta := currentTableMetadata(t, client, setup)
			if tc.stale {
				if !errors.Is(err, errStalePlan) {
					t.Fatalf("err = %v, want errStalePlan", err)
				}
				if meta.CurrentSnapshot().SnapshotID != head.CurrentSnapshot().SnapshotID {
					t.Errorf("a refused merge moved the head")
				}
				for _, e := range fs.listDir(path.Join(s3tables.TablesPath, setup.BucketName, setup.tablePath(), "data")) {
					if len(e.Name) > 8 && e.Name[:8] == "compact-" {
						t.Errorf("a refused merge left %s behind", e.Name)
					}
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(after) != len(before)+len(late.Rows) {
				t.Errorf("%d rows, want %d", len(after), len(before)+len(late.Rows))
			}
			if n := len(currentDataEntries(t, client, setup)); n != 2 {
				t.Errorf("%d data files, want the merged one and the appended one", n)
			}
			if parent := meta.CurrentSnapshot().ParentSnapshotID; parent == nil || *parent != head.CurrentSnapshot().SnapshotID {
				t.Errorf("the merge's parent is %v, want the append %d", parent, head.CurrentSnapshot().SnapshotID)
			}
			assertRowLineageCommitted(t, head, meta)
		})
	}
}

// The same over a table with equality deletes: they are applied once, whether they leave the table with the merge or stay
// for the files it did not take.
func TestCompactCommitsOverAnAppendWithEqualityDeletes(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	fs, client := startFakeFiler(t)
	setup := wholePassSetup
	populateWholePassTable(t, fs, wholePassFiles(), table.UnsortedSortOrder)
	before := readWholePassTable(t, client)
	moved := false
	_, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), wholePassConfig(""), func(int, int) {
		if !moved {
			moved = true
			commitOnto(t, client, setup, table.MainBranch, 9001)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	after := readWholePassTable(t, client)
	if !slices.Equal(after.rows, before.rows) {
		t.Errorf("the table reads %v after the pass, want %v", after.rows, before.rows)
	}
	if after.liveData >= before.liveData {
		t.Errorf("%d live data files after the pass, %d before it", after.liveData, before.liveData)
	}
	if parent := currentTableMetadata(t, client, setup).CurrentSnapshot().ParentSnapshotID; parent == nil || *parent != 9001 {
		t.Errorf("the merge's parent is %v, want 9001", parent)
	}
}

func sorted(m map[int64]int64) (out [][2]int64) {
	for k, v := range m {
		out = append(out, [2]int64{k, v})
	}
	sort.Slice(out, func(i, j int) bool { return out[i][0] < out[j][0] })
	return out
}
