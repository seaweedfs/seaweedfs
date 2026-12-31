package iceberg

import (
	"bytes"
	"context"
	"fmt"
	"path"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// Merging manifests a foreign producer wrote used to fail for good on a
// day-partitioned table, whichever way round the producer spelled the
// partition union: nothing between reading an entry and writing it looks at
// its partition, so the time.Time the Avro decoder produced is still there
// when the manifest writer, which has no date logical type for a day
// partition, tries to encode it.
func TestRewriteManifestsNormalizesForeignDayPartitions(t *testing.T) {
	for _, valueFirst := range []bool{true, false} {
		name := "null-first partition union"
		if valueFirst {
			name = "value-first partition union"
		}
		t.Run(name, func(t *testing.T) {
			rewriteForeignDayPartitions(t, valueFirst)
		})
	}
}

func rewriteForeignDayPartitions(t *testing.T, valueFirst bool) {
	t.Helper()
	fs, client := startFakeFiler(t)

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "event_time", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "event_time_day", Transform: iceberg.DayTransform{},
	})
	setup := tableSetup{
		BucketName: "test-bucket",
		Namespace:  "analytics",
		TableName:  "events",
		Schema:     schema,
		Spec:       &spec,
		Snapshots: []table.Snapshot{{
			SnapshotID:   1,
			TimestampMs:  time.Now().UnixMilli(),
			ManifestList: "metadata/snap-1.avro",
		}},
	}
	meta := populateTable(t, fs, setup)

	metaDir := path.Join(s3tables.TablesPath, setup.BucketName, setup.tablePath(), "metadata")
	wantDays := make(map[string]iceberg.Date)
	var manifests []iceberg.ManifestFile
	for i := 0; i < 3; i++ {
		day := iceberg.Date(20737 + i)
		filePath := setup.fileRef("data", fmt.Sprintf("foreign-%d.parquet", i))
		dfBuilder, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, filePath, iceberg.ParquetFile,
			map[int]any{1000: day}, nil, nil, 1, 1)
		if err != nil {
			t.Fatalf("build data file %d: %v", i, err)
		}
		snapshotID := int64(1)
		entry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, dfBuilder.Build())

		manifestName := fmt.Sprintf("foreign-manifest-%d.avro", i)
		foreignBytes, manifest := s3tablestest.ForeignPartitionManifest(t, schema, spec, entry,
			setup.fileRef("metadata", manifestName), "date", time.Unix(int64(day)*24*60*60, 0).UTC(), valueFirst)
		fs.putEntry(metaDir, manifestName, &filer_pb.Entry{
			Name: manifestName, Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix()}, Content: foreignBytes,
		})
		manifests = append(manifests, manifest)
		wantDays[filePath] = day
	}

	var manifestList bytes.Buffer
	seqNum := int64(1)
	if err := iceberg.WriteManifestList(meta.FormatVersion(), &manifestList, 1, nil, &seqNum, 0, manifests); err != nil {
		t.Fatalf("write manifest list: %v", err)
	}
	fs.putEntry(metaDir, "snap-1.avro", &filer_pb.Entry{
		Name: "snap-1.avro", Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix()}, Content: manifestList.Bytes(),
	})

	result, _, err := NewHandler(nil).rewriteManifests(context.Background(), client, setup.BucketName, setup.tablePath(), Config{
		MinManifestsToRewrite: 3,
		MaxCommitRetries:      3,
	})
	if err != nil {
		t.Fatalf("rewriteManifests failed for foreign day partitions: %v", err)
	}
	if result != "rewrote 3 manifests into 1 (3 entries)" {
		t.Fatalf("rewriteManifests result = %q, want 3 manifests merged", result)
	}

	// The merged manifest has to carry the days the foreign manifests held.
	// iceberg-go writes a day partition as a bare Avro int, without the date
	// logical type, but now converts day-transform partitions to iceberg.Date
	// on read (applyDayTransformDates), so they read back as iceberg.Date.
	got := make(map[string]any)
	for _, mf := range currentManifests(t, client, setup) {
		manifestData, err := loadFileByIcebergPath(context.Background(), client, setup.BucketName, setup.tablePath(), mf.FilePath())
		if err != nil {
			t.Fatalf("load merged manifest %s: %v", mf.FilePath(), err)
		}
		entries, err := iceberg.ReadManifest(mf, bytes.NewReader(manifestData), true)
		if err != nil {
			t.Fatalf("parse merged manifest %s: %v", mf.FilePath(), err)
		}
		for _, entry := range entries {
			got[entry.DataFile().FilePath()] = entry.DataFile().Partition()[1000]
		}
	}
	if len(got) != len(wantDays) {
		t.Fatalf("merged manifests hold %d entries, want %d", len(got), len(wantDays))
	}
	for filePath, day := range wantDays {
		if got[filePath] != day {
			t.Errorf("%s partition = %#v (%T), want %d", filePath, got[filePath], got[filePath], day)
		}
	}
}

// currentManifests reads the manifests of the table's current snapshot.
func currentManifests(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) []iceberg.ManifestFile {
	t.Helper()
	state, err := loadCurrentMetadata(context.Background(), client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatalf("reload metadata: %v", err)
	}
	snapshot := state.Metadata.CurrentSnapshot()
	if snapshot == nil {
		t.Fatal("table has no current snapshot")
	}
	manifestListData, err := loadFileByIcebergPath(context.Background(), client, setup.BucketName, setup.tablePath(), snapshot.ManifestList)
	if err != nil {
		t.Fatalf("load manifest list: %v", err)
	}
	manifests, err := s3tables.ReadManifestList(manifestListData)
	if err != nil {
		t.Fatalf("parse manifest list: %v", err)
	}
	return manifests
}

// Two partition fields that iceberg-go writes as Avro fixed types of one name:
// PyIceberg cannot open the manifest, so the spec is left alone. One such field,
// or two of different names, is written.
func TestCheckSpecSourcesRefusesTwoFixedPartitionFieldsOfOneName(t *testing.T) {
	decimal := func(precision int) iceberg.Type {
		typ, err := iceberg.DecimalTypeOf(precision, 2)
		if err != nil {
			t.Fatal(err)
		}
		return typ
	}
	fixed := func(length int) iceberg.Type {
		typ, err := iceberg.FixedTypeOf(length)
		if err != nil {
			t.Fatal(err)
		}
		return typ
	}
	small, large := decimal(10), decimal(30)
	for _, tc := range []struct {
		name    string
		a, b    iceberg.Type
		refused bool
	}{
		{"two decimals", small, small, true},
		{"two decimals of different sizes", small, large, true},
		{"two fixed of one length", fixed(7), fixed(7), true},
		{"two uuids", iceberg.PrimitiveTypes.UUID, iceberg.PrimitiveTypes.UUID, true},
		{"a decimal and a uuid", small, iceberg.PrimitiveTypes.UUID, false},
		{"two fixed of different lengths", fixed(7), fixed(8), false},
		{"two longs", iceberg.PrimitiveTypes.Int64, iceberg.PrimitiveTypes.Int64, false},
	} {
		schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "a", Type: tc.a}, iceberg.NestedField{ID: 2, Name: "b", Type: tc.b})
		spec := iceberg.NewPartitionSpec(
			iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "a", Transform: iceberg.IdentityTransform{}},
			iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Name: "b", Transform: iceberg.IdentityTransform{}})
		if err := checkSpecSources(spec, schema); (err != nil) != tc.refused {
			t.Errorf("%s: %v, want refused %t", tc.name, err, tc.refused)
		}
	}
}

// A manifest that lists only files that left the table goes with the merge, whichever spec it is of: the writer refuses
// a manifest without entries, which failed the job once a compaction had taken the last files of an old spec. When no
// file is left at all, or each spec has one manifest, there is nothing to merge, and no job for it.
func TestRewriteManifestsDropsAManifestWithoutLiveFiles(t *testing.T) {
	for _, tc := range []struct {
		name     string
		gone     map[string]bool
		merged   int // manifests after the merge
		eligible bool
	}{
		{"the last file of a spec", map[string]bool{"p1.parquet": true}, 1, true},
		{"one manifest left of each spec", map[string]bool{}, 2, false},
		{"every file", map[string]bool{"u1.parquet": true, "u2.parquet": true, "p1.parquet": true}, 3, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, client := startFakeFiler(t)
			setup := wholePassSetup
			files := []wholePassFile{
				{Name: "u1.parquet", Content: iceberg.EntryContentData, SpecID: 0, Seq: 1, Rows: []idNameRow{{1, "a"}}},
				{Name: "p1.parquet", Content: iceberg.EntryContentData, SpecID: 1, Partition: map[int]any{wholePassNameField: "a"}, Seq: 2, Rows: []idNameRow{{3, "a"}}},
				{Name: "u2.parquet", Content: iceberg.EntryContentData, SpecID: 0, Seq: 3, Rows: []idNameRow{{2, "a"}}},
			}
			if len(tc.gone) == 0 {
				files = files[:2]
			}
			meta := populateWholePassTable(t, fs, files, table.UnsortedSortOrder)

			// the files leave the table: their manifests are written again with the entries DELETED
			metaDir := path.Join(s3tables.TablesPath, setup.BucketName, setup.dataPath(), "metadata")
			put := func(name string, data []byte) {
				fs.putEntry(metaDir, name, &filer_pb.Entry{Name: name, Content: data, Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), FileSize: uint64(len(data))}})
			}
			snap := meta.CurrentSnapshot()
			listed := currentManifests(t, client, setup)
			for i, mf := range listed {
				data, err := loadFileByIcebergPath(context.Background(), client, setup.BucketName, setup.dataPath(), mf.FilePath())
				if err != nil {
					t.Fatal(err)
				}
				entries, err := s3tables.ReadManifest(mf, data, true, specByID(meta), meta.CurrentSchema())
				if err != nil || len(entries) != 1 {
					t.Fatalf("precondition: %d entries, %v", len(entries), err)
				}
				if !tc.gone[path.Base(entries[0].DataFile().FilePath())] {
					continue
				}
				seq := entries[0].DataSequenceNumber()
				gone := iceberg.NewManifestEntry(iceberg.EntryStatusDELETED, &snap.SnapshotID, &seq, &seq, entries[0].DataFile())
				var buf bytes.Buffer
				name := fmt.Sprintf("gone%d.avro", i)
				if listed[i], err = iceberg.WriteManifest(setup.fileRef("metadata", name), &buf, meta.FormatVersion(), specByID(meta)[int(mf.PartitionSpecID())],
					meta.CurrentSchema(), snap.SnapshotID, []iceberg.ManifestEntry{gone}); err != nil {
					t.Fatal(err)
				}
				put(name, buf.Bytes())
			}
			var list bytes.Buffer
			if err := iceberg.WriteManifestList(meta.FormatVersion(), &list, snap.SnapshotID, snap.ParentSnapshotID, &snap.SequenceNumber, 0, listed); err != nil {
				t.Fatal(err)
			}
			put(path.Base(snap.ManifestList), list.Bytes())

			config := Config{Operations: "rewrite_manifests", MinManifestsToRewrite: 2, MaxCommitRetries: 3}
			if got := detectsMaintenance(t, client, config); got != tc.eligible {
				t.Errorf("detection proposes the table: %v, want %v", got, tc.eligible)
			}
			result, _, err := NewHandler(nil).rewriteManifests(context.Background(), client, setup.BucketName, setup.tablePath(), config)
			if err != nil {
				t.Fatalf("rewriteManifests: %v", err)
			}
			if committed := currentTableMetadata(t, client, setup).CurrentSnapshot().SnapshotID != snap.SnapshotID; committed != tc.eligible {
				t.Errorf("%q made a new snapshot: %v, want %v", result, committed, tc.eligible)
			}
			if after := currentManifests(t, client, setup); len(after) != tc.merged {
				t.Errorf("%q left %d manifests, want %d", result, len(after), tc.merged)
			}
			if rows := readWholePassTable(t, client).rows; len(rows) != len(files)-len(tc.gone) {
				t.Errorf("the table reads %v, want %d rows", rows, len(files)-len(tc.gone))
			}
		})
	}
}

// A manifest cut short after its header reads as one without entries. The manifest list knows better: its files are not
// dropped with it.
func TestRewriteManifestsRefusesAManifestThatLostItsEntries(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := wholePassSetup
	populateWholePassTable(t, fs, []wholePassFile{
		{Name: "u1.parquet", Content: iceberg.EntryContentData, SpecID: 0, Seq: 1, Rows: []idNameRow{{1, "a"}}},
		{Name: "u2.parquet", Content: iceberg.EntryContentData, SpecID: 0, Seq: 2, Rows: []idNameRow{{2, "a"}}},
		{Name: "p1.parquet", Content: iceberg.EntryContentData, SpecID: 1, Partition: map[int]any{wholePassNameField: "a"}, Seq: 3, Rows: []idNameRow{{3, "a"}}},
	}, table.UnsortedSortOrder)
	metaDir := path.Join(s3tables.TablesPath, setup.BucketName, setup.dataPath(), "metadata")
	for _, mf := range currentManifests(t, client, setup) {
		if mf.PartitionSpecID() != 1 {
			continue
		}
		name := path.Base(mf.FilePath())
		data := fs.getEntry(metaDir, name).Content
		marker := data[len(data)-16:] // the sync marker ends the header, and every block
		header := data[:bytes.Index(data, marker)+16]
		fs.putEntry(metaDir, name, &filer_pb.Entry{Name: name, Content: header, Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(header))}})
	}
	before := currentTableMetadata(t, client, setup).CurrentSnapshot().SnapshotID
	result, _, err := NewHandler(nil).rewriteManifests(context.Background(), client, setup.BucketName, setup.tablePath(), Config{MinManifestsToRewrite: 2, MaxCommitRetries: 3})
	if err == nil {
		t.Errorf("%q, want an error", result)
	}
	if after := currentTableMetadata(t, client, setup).CurrentSnapshot().SnapshotID; after != before {
		t.Error("the table lost the manifest's file")
	}
}

// listedManifest is a manifest with the counts its list gives, -1 for none.
type listedManifest struct {
	iceberg.ManifestFile
	added, existing int32
}

func (m listedManifest) AddedDataFiles() int32    { return m.added }
func (m listedManifest) ExistingDataFiles() int32 { return m.existing }

// Without counts in the manifest list, which v1 allows, a manifest is taken for one without live files only when it lists
// files that left.
func TestCheckNoLiveFilesWithoutCounts(t *testing.T) {
	schema, spec := newTestSchema(), *iceberg.UnpartitionedSpec
	specs := map[int]iceberg.PartitionSpec{spec.ID(): spec}
	df, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, "s3://b/t/data/a.parquet", iceberg.ParquetFile, nil, nil, nil, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	snap, seq := int64(1), int64(0)
	var buf bytes.Buffer
	written, err := iceberg.WriteManifest("s3://b/t/metadata/m.avro", &buf, 1, spec, schema, snap,
		[]iceberg.ManifestEntry{iceberg.NewManifestEntry(iceberg.EntryStatusDELETED, &snap, &seq, &seq, df.Build())})
	if err != nil {
		t.Fatal(err)
	}
	data := buf.Bytes()
	header := data[:bytes.Index(data, data[len(data)-16:])+16]
	manifest := func(added, existing int32) iceberg.ManifestFile {
		return listedManifest{written, added, existing}
	}
	for _, tc := range []struct {
		name            string
		added, existing int32
		data            []byte
		refused         bool
	}{
		{"counted as none", 0, 0, data, false},
		{"no counts, a file that left", -1, -1, data, false},
		{"no counts, cut after its header", -1, -1, header, true},
		{"one count missing, cut after its header", 0, -1, header, true},
		{"counted as live", 1, 0, data, true},
		{"counted as live, the other missing", -1, 2, data, true},
	} {
		if err := checkNoLiveFiles(manifest(tc.added, tc.existing), tc.data, specs, schema); (err != nil) != tc.refused {
			t.Errorf("%s: %v, want refused %v", tc.name, err, tc.refused)
		}
	}
}

// Under a where filter too, manifests that are each the only one of their spec in scope are no work, though there may be
// as many as the threshold.
func TestManifestsInScopeCountOnlyWhenTheyMerge(t *testing.T) {
	a := map[int]any{wholePassNameField: "a"}
	files := []wholePassFile{
		{Name: "p1.parquet", Content: iceberg.EntryContentData, SpecID: 1, Partition: a, Seq: 1, Rows: []idNameRow{{1, "a"}}},
		{Name: "q1.parquet", Content: iceberg.EntryContentData, SpecID: 2, Partition: a, Seq: 2, Rows: []idNameRow{{2, "a"}}},
		{Name: "p2.parquet", Content: iceberg.EntryContentData, SpecID: 1, Partition: a, Seq: 3, Rows: []idNameRow{{3, "a"}}},
	}
	everything := &partitionPredicate{} // has no clause a file could fail
	for n, want := range map[int]int64{1: 0, 2: 0, 3: 3} {
		fs, client := startFakeFiler(t)
		meta := populateWholePassTable(t, fs, files[:n], table.UnsortedSortOrder)
		got, err := countDataManifestsInScope(context.Background(), client, wholePassSetup.BucketName, wholePassSetup.dataPath(),
			currentManifests(t, client, wholePassSetup), meta, everything, 2)
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("%d manifests of 2 specs: %d to merge, want %d", n, got, want)
		}
	}
}
