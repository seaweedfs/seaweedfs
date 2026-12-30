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
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/parquet-go/parquet-go"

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

// appendWholePassFile commits, as another writer would, a snapshot that adds one data file to the table of wholePassSetup.
func appendWholePassFile(t *testing.T, fs *fakeFilerServer, client filer_pb.SeaweedFilerClient, f wholePassFile, snapID int64) {
	t.Helper()
	ctx := context.Background()
	setup := wholePassSetup
	state, err := loadCurrentMetadata(ctx, client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatal(err)
	}
	meta := state.Metadata
	manifests, err := loadCurrentManifests(ctx, client, setup.BucketName, state.DataPath, meta)
	if err != nil {
		t.Fatal(err)
	}
	metaDir := path.Join(s3tables.TablesPath, setup.BucketName, setup.dataPath(), "metadata")
	put := func(name string, data []byte) {
		fs.putEntry(metaDir, name, &filer_pb.Entry{Name: name, Content: data, Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(data))}})
	}
	spec, version := specByID(meta)[f.SpecID], meta.FormatVersion()
	size := putIDNameParquet(t, fs, wholePassDataDir(), f.Name, f.Rows)
	df, err := iceberg.NewDataFileBuilder(spec, f.Content, setup.fileRef("data", f.Name), iceberg.ParquetFile, f.Partition, nil, nil, int64(len(f.Rows)), size)
	if err != nil {
		t.Fatal(err)
	}
	var manifest, list bytes.Buffer
	manifestName, listName := fmt.Sprintf("append-%d.avro", snapID), fmt.Sprintf("snap-append-%d.avro", snapID)
	mf, err := iceberg.WriteManifest(setup.fileRef("metadata", manifestName), &manifest, version, spec, meta.CurrentSchema(), snapID,
		[]iceberg.ManifestEntry{iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, df.Build())})
	if err != nil {
		t.Fatal(err)
	}
	parent, seq := meta.CurrentSnapshot().SnapshotID, nextSequenceNumber(meta)
	firstRowID := rowLineageFirstRowID(meta)
	added, err := writeManifestList(version, &list, snapID, &parent, &seq, firstRowID, append(manifests, mf))
	if err != nil {
		t.Fatal(err)
	}
	put(manifestName, manifest.Bytes())
	put(listName, list.Bytes())
	changeTable(t, client, setup, func(_ table.Metadata, builder *table.MetadataBuilder) error {
		snap := &table.Snapshot{SnapshotID: snapID, ParentSnapshotID: &parent, SequenceNumber: seq, TimestampMs: time.Now().UnixMilli(),
			ManifestList: setup.fileRef("metadata", listName), Summary: &table.Summary{Operation: table.OpAppend}}
		setRowLineage(snap, version, firstRowID, added)
		if err := builder.AddSnapshot(snap); err != nil {
			return err
		}
		return builder.SetSnapshotRef(table.MainBranch, snapID, table.BranchRef)
	})
}

// The same over a table with equality deletes. They stay for the files the merge did not take, and delete no row that
// was appended after them under a key they name.
func TestCompactCommitsOverAnAppendWithEqualityDeletes(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	fs, client := startFakeFiler(t)
	setup := wholePassSetup
	populateWholePassTable(t, fs, wholePassFiles(), table.UnsortedSortOrder)
	before := readWholePassTable(t, client)
	appended := wholePassFile{Name: "late.parquet", Content: iceberg.EntryContentData, SpecID: 2, Partition: map[int]any{wholePassNameField: "a"},
		Rows: []idNameRow{{2, "a"}, {41, "a"}}} // both deleted before: 2 by eg, 41 by e2
	want := append(slices.Clone(before.rows), appended.Rows...)
	sortIDNameRows(want)
	moved := false
	_, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), wholePassConfig(""), func(int, int) {
		if !moved {
			moved = true
			appendWholePassFile(t, fs, client, appended, 9001)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	after := readWholePassTable(t, client)
	if !slices.Equal(after.rows, want) {
		t.Errorf("the table reads %v after the pass, want %v", after.rows, want)
	}
	if !slices.Equal(after.liveEqDel, before.liveEqDel) {
		t.Errorf("equality deletes %v after the pass, want %v", after.liveEqDel, before.liveEqDel)
	}
	if after.liveData >= before.liveData {
		t.Errorf("%d live data files after the pass, %d before it", after.liveData, before.liveData)
	}
	if parent := currentTableMetadata(t, client, setup).CurrentSnapshot().ParentSnapshotID; parent == nil || *parent != 9001 {
		t.Errorf("the merge's parent is %v, want 9001", parent)
	}
}

// rowIDsAsRead is each live row's _row_id as a reader sees it, "null" without one.
func rowIDsAsRead(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) map[int64]string {
	t.Helper()
	out := map[int64]string{}
	for _, e := range currentDataEntries(t, client, setup) {
		raw, err := loadFileByIcebergPath(context.Background(), client, setup.BucketName, setup.dataPath(), e.DataFile().FilePath())
		if err != nil {
			t.Fatal(err)
		}
		rows, err := parquet.Read[lineageRow](bytes.NewReader(raw), int64(len(raw)))
		if err != nil {
			t.Fatal(err)
		}
		for i, r := range rows {
			s := "null"
			if r.RowID != nil {
				s = fmt.Sprint(*r.RowID)
			} else if f := e.DataFile().FirstRowID(); f != nil {
				s = fmt.Sprint(*f + int64(i))
			}
			out[r.ID] = s
		}
	}
	return out
}

// The first commit after an upgrade to v3 gives the rows of the older files their ids. A merge that read the files before
// it has none to write, so it is refused: the rows would get other ids.
func TestCompactIsRefusedWhenItsFilesGotRowIDs(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := populateTwoSmallFiles(t, fs)
	upgradeTable(t, client, setup, 3)
	var during map[int64]string
	_, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), twoSmallFilesConfig, func(int, int) {
		commitGeoChange(t, fs, client, setup, nil, nil, false)
		during = rowIDsAsRead(t, client, setup)
	})
	if !errors.Is(err, errStalePlan) {
		t.Errorf("err = %v, want errStalePlan", err)
	}
	if after := rowIDsAsRead(t, client, setup); fmt.Sprint(after) != fmt.Sprint(during) {
		t.Errorf("the rows have the ids %v, want %v", after, during)
	}
	// planned again, the merge keeps them
	if err := compactTwoSmallFiles(client, setup); err != nil {
		t.Fatal(err)
	}
	if after := rowIDsAsRead(t, client, setup); fmt.Sprint(after) != fmt.Sprint(during) {
		t.Errorf("after the next run the rows have the ids %v, want %v", after, during)
	}
}

// A file removed and added again under its path is a new file: the deletes that were applied to it in the merge are older
// than it now, and its rows are live.
func TestCompactIsRefusedWhenAMergedFileWasAddedAgain(t *testing.T) {
	skipIfEqualityDeleteAvroUnsupported(t)
	fs, client := startFakeFiler(t)
	setup := wholePassSetup
	planned := populateWholePassTable(t, fs, wholePassFiles(), table.UnsortedSortOrder)
	before := readWholePassTable(t, client)
	var during wholePassTableState
	_, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), wholePassConfig(""), func(int, int) {
		if during.rows == nil {
			addFileAgain(t, fs, client, setup, planned, "pa1.parquet")
			during = readWholePassTable(t, client)
		}
	})
	if len(during.rows) <= len(before.rows) {
		t.Fatalf("precondition: the file added again brings no row back: %v, before %v", during.rows, before.rows)
	}
	if !errors.Is(err, errStalePlan) {
		t.Errorf("err = %v, want errStalePlan", err)
	}
	if after := readWholePassTable(t, client); !slices.Equal(after.rows, during.rows) {
		t.Errorf("the table reads %v, want %v", after.rows, during.rows)
	}
}

// addFileAgain commits a snapshot in which the data file is new, under the path it had.
func addFileAgain(t *testing.T, fs *fakeFilerServer, client filer_pb.SeaweedFilerClient, setup tableSetup, meta table.Metadata, name string) {
	t.Helper()
	ctx := context.Background()
	manifests, err := loadCurrentManifests(ctx, client, setup.BucketName, setup.dataPath(), meta)
	if err != nil {
		t.Fatal(err)
	}
	id, seq, parent := int64(9001), nextSequenceNumber(meta), meta.CurrentSnapshot().SnapshotID
	put := func(name string, data []byte) {
		fs.putEntry(path.Join(s3tables.TablesPath, setup.BucketName, setup.dataPath(), "metadata"), name,
			&filer_pb.Entry{Name: name, Content: data, Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(data))}})
	}
	for i, mf := range manifests {
		data, err := loadFileByIcebergPath(ctx, client, setup.BucketName, setup.dataPath(), mf.FilePath())
		if err != nil {
			t.Fatal(err)
		}
		entries, err := s3tables.ReadManifest(mf, data, true, specByID(meta), manifestSchema(meta))
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for j, e := range entries {
			if path.Base(e.DataFile().FilePath()) == name {
				found = true
				entries[j] = iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &id, nil, nil, e.DataFile())
				continue
			}
			snapshotID := e.SnapshotID()
			entries[j] = iceberg.NewManifestEntry(iceberg.EntryStatusEXISTING, &snapshotID, manifestEntrySeqNum(e), manifestEntryFileSeqNum(e), e.DataFile())
		}
		if !found {
			continue
		}
		var buf bytes.Buffer
		if manifests[i], err = iceberg.WriteManifest(setup.fileRef("metadata", "again.avro"), &buf, meta.FormatVersion(),
			specByID(meta)[int(mf.PartitionSpecID())], manifestSchema(meta), id, entries); err != nil {
			t.Fatal(err)
		}
		put("again.avro", buf.Bytes())
	}
	var list bytes.Buffer
	if err := iceberg.WriteManifestList(meta.FormatVersion(), &list, id, &parent, &seq, 0, manifests); err != nil {
		t.Fatal(err)
	}
	put("again-list.avro", list.Bytes())
	changeTable(t, client, setup, func(_ table.Metadata, b *table.MetadataBuilder) error {
		if err := b.AddSnapshot(&table.Snapshot{SnapshotID: id, ParentSnapshotID: &parent, SequenceNumber: seq, TimestampMs: time.Now().UnixMilli(),
			ManifestList: setup.fileRef("metadata", "again-list.avro"), Summary: &table.Summary{Operation: table.OpOverwrite}}); err != nil {
			return err
		}
		return b.SetSnapshotRef(table.MainBranch, id, table.BranchRef)
	})
}

func sorted(m map[int64]int64) (out [][2]int64) {
	for k, v := range m {
		out = append(out, [2]int64{k, v})
	}
	sort.Slice(out, func(i, j int) bool { return out[i][0] < out[j][0] })
	return out
}
