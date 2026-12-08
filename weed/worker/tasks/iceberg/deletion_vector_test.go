package iceberg

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"math"
	"path"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/dv"
	"github.com/parquet-go/parquet-go"

	filer_pb "github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

const dvTestDataDir = "/buckets/test-bucket/ns/tbl/data"

// putDeletionVector stores a Puffin-shaped file holding one deletion vector
// (after a 4-byte header, so the blob offset is not 0) and returns the
// manifest entry a v3 writer commits for it.
func putDeletionVector(t *testing.T, fs *fakeFilerServer, setup tableSetup, name, ref string, positions ...uint64) iceberg.ManifestEntry {
	t.Helper()
	bitmap := dv.NewRoaringPositionBitmap()
	for _, p := range positions {
		bitmap.Set(p)
	}
	return putDeletionVectorBitmap(t, fs, setup, name, ref, bitmap)
}

func putDeletionVectorBitmap(t *testing.T, fs *fakeFilerServer, setup tableSetup, name, ref string, bitmap *dv.RoaringPositionBitmap) iceberg.ManifestEntry {
	t.Helper()
	cardinality := bitmap.Cardinality()
	blob, err := dv.SerializeDV(bitmap)
	if err != nil {
		t.Fatalf("serialize dv: %v", err)
	}
	content := append([]byte("PFA1"), blob...)
	fs.putEntry(dvTestDataDir, name, &filer_pb.Entry{Name: name, Content: content})
	dfb, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		setup.fileRef("data", name), iceberg.PuffinFile, map[int]any{}, nil, nil, cardinality, int64(len(content)))
	if err != nil {
		t.Fatalf("build dv file: %v", err)
	}
	dfb.ReferencedDataFile(ref).ContentOffset(4).ContentSizeInBytes(int64(len(blob)))
	snapID := int64(1)
	return iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, dfb.Build())
}

func dvDataEntry(t *testing.T, name string, count int64) iceberg.ManifestEntry {
	snapID := int64(1)
	return iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil,
		mustDataFile(t, *iceberg.UnpartitionedSpec, "data/"+name, count))
}

// liveFiles lists the current snapshot's live data and delete files.
func liveFiles(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup) (data, deletes []iceberg.DataFile) {
	t.Helper()
	ctx := context.Background()
	state, err := loadCurrentMetadata(ctx, client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatalf("loadCurrentMetadata: %v", err)
	}
	manifests, err := loadCurrentManifests(ctx, client, setup.BucketName, state.DataPath, state.Metadata)
	if err != nil {
		t.Fatalf("loadCurrentManifests: %v", err)
	}
	for _, mf := range manifests {
		body, err := loadFileByIcebergPath(ctx, client, setup.BucketName, state.DataPath, mf.FilePath())
		if err != nil {
			t.Fatalf("read manifest: %v", err)
		}
		entries, err := s3tables.ReadManifest(mf, body, true, specByID(state.Metadata), state.Metadata.CurrentSchema())
		if err != nil {
			t.Fatalf("parse manifest: %v", err)
		}
		for _, e := range entries {
			if e.Status() == iceberg.EntryStatusDELETED {
				continue
			}
			if mf.ManifestContent() == iceberg.ManifestContentData {
				data = append(data, e.DataFile())
			} else {
				deletes = append(deletes, e.DataFile())
			}
		}
	}
	return data, deletes
}

func readLiveRows(t *testing.T, client filer_pb.SeaweedFilerClient, setup tableSetup, df iceberg.DataFile) (ids, rowIDs []any) {
	t.Helper()
	state, err := loadCurrentMetadata(context.Background(), client, setup.BucketName, setup.tablePath())
	if err != nil {
		t.Fatalf("loadCurrentMetadata: %v", err)
	}
	body, err := loadFileByIcebergPath(context.Background(), client, setup.BucketName, state.DataPath, df.FilePath())
	if err != nil {
		t.Fatalf("read %s: %v", df.FilePath(), err)
	}
	ids, _, rowIDs, _ = mergedColumns(t, body)
	return ids, rowIDs
}

type lowercasePuffinEntry struct{ iceberg.ManifestEntry }

func (e lowercasePuffinEntry) DataFile() iceberg.DataFile {
	return lowercasePuffinFile{e.ManifestEntry.DataFile()}
}

type lowercasePuffinFile struct{ iceberg.DataFile }

func (f lowercasePuffinFile) FileFormat() iceberg.FileFormat { return "puffin" }

// The vector's data file is matched on the normalized path either side takes:
// a miss here would merge the file without its deletes.
func TestDeletionVectorPathMatching(t *testing.T) {
	fs, _ := startFakeFiler(t)
	setup := tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}
	// DuckDB's format is "puffin", in lowercase: compared exactly, its vectors were never taken for vectors
	entry := lowercasePuffinEntry{putDeletionVector(t, fs, setup, "dv.puffin", "s3://test-bucket/ns/tbl/data/f1.parquet", 0)}
	set, err := indexDeletionVectors([]iceberg.ManifestEntry{entry}, "test-bucket", "ns/tbl")
	if err != nil {
		t.Fatalf("indexDeletionVectors: %v", err)
	}
	for _, p := range []string{"data/f1.parquet", "s3://test-bucket/ns/tbl/data/f1.parquet"} {
		key, err := normalizeIcebergPath(p, "test-bucket", "ns/tbl")
		if err != nil {
			t.Fatalf("normalize %s: %v", p, err)
		}
		if !set.covers(key) {
			t.Fatalf("%s not matched to its vector (keys %v)", p, set.entries)
		}
	}
}

// Vectors are applied like Parquet position deletes: every file merges, each
// minus its deleted rows, row IDs kept; with every file rewritten the delete
// files leave the table.
func TestCompactDataFilesDeletionVector(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}
	spec := *iceberg.UnpartitionedSpec
	snapID := int64(1)

	putDataFileRows(t, fs, "f1.parquet", []lineageDataRow{{1, "a"}, {2, "b"}})
	putDataFileRows(t, fs, "f2.parquet", []lineageDataRow{{3, "c"}, {4, "d"}})
	putDataFileRows(t, fs, "f3.parquet", []lineageDataRow{{5, "e"}})

	type posRow struct {
		FilePath string `parquet:"file_path"`
		Pos      int64  `parquet:"pos"`
	}
	var pdBuf bytes.Buffer
	w := parquet.NewWriter(&pdBuf, parquet.SchemaOf(new(posRow)))
	if err := w.Write(&posRow{"data/f2.parquet", 0}); err != nil {
		t.Fatalf("write pos delete: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close pos delete: %v", err)
	}
	fs.putEntry(dvTestDataDir, "pd1.parquet", &filer_pb.Entry{Name: "pd1.parquet", Content: pdBuf.Bytes()})
	posDF, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentPosDeletes,
		setup.fileRef("data", "pd1.parquet"), iceberg.ParquetFile, map[int]any{}, nil, nil, 1, int64(pdBuf.Len()))
	if err != nil {
		t.Fatalf("build pos delete file: %v", err)
	}

	writeV3Table(t, fs, setup,
		[]iceberg.ManifestEntry{dvDataEntry(t, "f1.parquet", 2), dvDataEntry(t, "f2.parquet", 2), dvDataEntry(t, "f3.parquet", 1)},
		[]iceberg.ManifestEntry{
			iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, posDF.Build()),
			putDeletionVector(t, fs, setup, "dv.puffin", "s3://test-bucket/ns/tbl/data/f1.parquet", 1),
		}, 0, 5)

	config := Config{TargetFileSizeBytes: 4096, MinInputFiles: 2, ApplyDeletes: true}
	result, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
	if err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	if !strings.Contains(result, "compacted 3 files into 1") {
		t.Fatalf("unexpected result: %q", result)
	}
	data, deletes := liveFiles(t, client, setup)
	if len(data) != 1 || len(deletes) != 0 {
		t.Fatalf("live data %d, deletes %d; want 1 merged file and no delete files", len(data), len(deletes))
	}
	ids, rowIDs := readLiveRows(t, client, setup, data[0])
	if len(ids) != 3 || ids[0] != int64(1) || ids[1] != int64(4) || ids[2] != int64(5) {
		t.Fatalf("merged ids = %v, want [1 4 5] (f1 minus its vector's row, f2 minus its position delete, f3)", ids)
	}
	if rowIDs[0] != int64(0) || rowIDs[1] != int64(3) || rowIDs[2] != int64(4) {
		t.Fatalf("merged _row_id = %v, want [0 3 4]", rowIDs)
	}
}

// A table reloaded with DELETE + INSERT: the old file is wholly deleted by its
// vector, the new one is alone. min_input_files is not met, yet the old file
// and its vector leave the table, without the old file being read (it is not
// even in the store here), and the new file is untouched.
func TestCompactDropsWhollyDeletedFile(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}
	putDataFileRows(t, fs, "new.parquet", []lineageDataRow{{1, "a"}, {2, "b"}, {3, "c"}})
	writeV3Table(t, fs, setup,
		[]iceberg.ManifestEntry{dvDataEntry(t, "old.parquet", 3), dvDataEntry(t, "new.parquet", 3)},
		[]iceberg.ManifestEntry{putDeletionVector(t, fs, setup, "dv.puffin", "data/old.parquet", 0, 1, 2)},
		0, 6)

	config := Config{TargetFileSizeBytes: 4096, MinInputFiles: 10, ApplyDeletes: true, DeleteRatioThresholdPercent: 30}
	result, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
	if err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	if !strings.Contains(result, "compacted 1 files into 0") {
		t.Fatalf("unexpected result: %q", result)
	}
	data, deletes := liveFiles(t, client, setup)
	if len(data) != 1 || data[0].FilePath() != "data/new.parquet" {
		t.Fatalf("live data files = %v, want only data/new.parquet", data)
	}
	if len(deletes) != 0 {
		t.Fatalf("live delete files = %d, want 0 (the vector leaves with its file)", len(deletes))
	}
}

// A file past the ratio is rewritten alone; one under it, or one whose vector
// does not decode, is left exactly as it was (never merged without its deletes).
func TestCompactDeleteRatio(t *testing.T) {
	rows := []lineageDataRow{{1, "a"}, {2, "b"}, {3, "c"}, {4, "d"}}
	config := Config{TargetFileSizeBytes: 4096, MinInputFiles: 10, ApplyDeletes: true, DeleteRatioThresholdPercent: 30}

	t.Run("past the ratio", func(t *testing.T) {
		fs, client := startFakeFiler(t)
		setup := tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}
		putDataFileRows(t, fs, "f1.parquet", rows)
		writeV3Table(t, fs, setup, []iceberg.ManifestEntry{dvDataEntry(t, "f1.parquet", 4)},
			[]iceberg.ManifestEntry{putDeletionVector(t, fs, setup, "dv.puffin", "data/f1.parquet", 1, 3)}, 0, 4)
		result, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
		if err != nil {
			t.Fatalf("compactDataFiles: %v", err)
		}
		if !strings.Contains(result, "compacted 1 files into 1") {
			t.Fatalf("unexpected result: %q", result)
		}
		data, deletes := liveFiles(t, client, setup)
		if len(data) != 1 || len(deletes) != 0 || data[0].Count() != 2 {
			t.Fatalf("live data %v, deletes %d; want one 2-row file and no delete files", data, len(deletes))
		}
		ids, rowIDs := readLiveRows(t, client, setup, data[0])
		if len(ids) != 2 || ids[0] != int64(1) || ids[1] != int64(3) || rowIDs[0] != int64(0) || rowIDs[1] != int64(2) {
			t.Fatalf("rows = %v / _row_id %v, want ids [1 3] row ids [0 2]", ids, rowIDs)
		}
	})

	// the count says every row, the positions say otherwise: rewritten, never dropped
	t.Run("count covers the file, positions do not", func(t *testing.T) {
		fs, client := startFakeFiler(t)
		setup := tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}
		putDataFileRows(t, fs, "f1.parquet", rows[:3])
		writeV3Table(t, fs, setup, []iceberg.ManifestEntry{dvDataEntry(t, "f1.parquet", 3)},
			[]iceberg.ManifestEntry{putDeletionVector(t, fs, setup, "dv.puffin", "data/f1.parquet", 0, 1, 5)}, 0, 3)
		if _, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil); err != nil {
			t.Fatalf("compactDataFiles: %v", err)
		}
		data, _ := liveFiles(t, client, setup)
		if len(data) != 1 {
			t.Fatalf("live data files = %v, want the rewritten file holding row 3", data)
		}
		if ids, _ := readLiveRows(t, client, setup, data[0]); len(ids) != 1 || ids[0] != int64(3) {
			t.Fatalf("rows = %v, want [3]", ids)
		}
	})

	// a partly deleted file past the target size is not read whole into memory: left as it is
	t.Run("past the target size", func(t *testing.T) {
		fs, client := startFakeFiler(t)
		setup := tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}
		putDataFileRows(t, fs, "f1.parquet", rows)
		writeV3Table(t, fs, setup, []iceberg.ManifestEntry{dvDataEntry(t, "f1.parquet", 4)},
			[]iceberg.ManifestEntry{putDeletionVector(t, fs, setup, "dv.puffin", "data/f1.parquet", 1, 3)}, 0, 4)
		small := config
		small.TargetFileSizeBytes = 512 // the entry says 1024 bytes
		result, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), small, nil)
		if err != nil {
			t.Fatalf("compactDataFiles: %v", err)
		}
		if strings.Contains(result, "compacted") {
			t.Fatalf("unexpected compaction: %q", result)
		}
	})

	untouched := func(t *testing.T, positions []uint64, corrupt bool) {
		fs, client := startFakeFiler(t)
		setup := tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}
		putDataFileRows(t, fs, "f1.parquet", rows)
		dvEntry := putDeletionVector(t, fs, setup, "dv.puffin", "data/f1.parquet", positions...)
		if corrupt {
			e := fs.getEntry(dvTestDataDir, "dv.puffin")
			e.Content[len(e.Content)-1] ^= 0xff // CRC no longer matches
		}
		writeV3Table(t, fs, setup, []iceberg.ManifestEntry{dvDataEntry(t, "f1.parquet", 4)},
			[]iceberg.ManifestEntry{dvEntry}, 0, 4)
		result, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
		if err != nil {
			t.Fatalf("compactDataFiles: %v", err)
		}
		if strings.Contains(result, "compacted") {
			t.Fatalf("unexpected compaction: %q", result)
		}
		data, deletes := liveFiles(t, client, setup)
		if len(data) != 1 || data[0].FilePath() != "data/f1.parquet" || len(deletes) != 1 {
			t.Fatalf("live data %v, deletes %d; want f1 and its vector unchanged", data, len(deletes))
		}
	}
	t.Run("under the ratio", func(t *testing.T) { untouched(t, []uint64{2}, false) })
	t.Run("vector does not decode", func(t *testing.T) { untouched(t, []uint64{0, 1, 2}, true) })
}

// Two vectors in one Puffin file (Spark writes them so): compacting the file
// one covers removes that vector only; the other file keeps its vector, and
// its deleted row stays deleted.
func TestCompactSharedPuffinKeepsOtherVector(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}
	rows := []lineageDataRow{{1, "a"}, {2, "b"}, {3, "c"}, {4, "d"}}
	putDataFileRows(t, fs, "fa.parquet", rows)
	putDataFileRows(t, fs, "fb.parquet", rows)

	blob := func(positions ...uint64) []byte {
		b := dv.NewRoaringPositionBitmap()
		for _, p := range positions {
			b.Set(p)
		}
		out, err := dv.SerializeDV(b)
		if err != nil {
			t.Fatalf("serialize dv: %v", err)
		}
		return out
	}
	ba, bb := blob(1, 3), blob(0)
	content := append(append([]byte("PFA1"), ba...), bb...)
	fs.putEntry(dvTestDataDir, "shared.puffin", &filer_pb.Entry{Name: "shared.puffin", Content: content})
	vector := func(ref string, count, offset int64, b []byte) iceberg.ManifestEntry {
		dfb, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
			setup.fileRef("data", "shared.puffin"), iceberg.PuffinFile, map[int]any{}, nil, nil, count, int64(len(content)))
		if err != nil {
			t.Fatalf("build dv file: %v", err)
		}
		dfb.ReferencedDataFile(ref).ContentOffset(offset).ContentSizeInBytes(int64(len(b)))
		snapID := int64(1)
		return iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, dfb.Build())
	}
	writeV3Table(t, fs, setup,
		[]iceberg.ManifestEntry{dvDataEntry(t, "fa.parquet", 4), dvDataEntry(t, "fb.parquet", 4)},
		[]iceberg.ManifestEntry{vector("data/fa.parquet", 2, 4, ba), vector("data/fb.parquet", 1, int64(4+len(ba)), bb)},
		0, 8)

	config := Config{TargetFileSizeBytes: 4096, MinInputFiles: 10, ApplyDeletes: true, DeleteRatioThresholdPercent: 30}
	result, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
	if err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	if !strings.Contains(result, "compacted 1 files into 1") {
		t.Fatalf("unexpected result: %q (fa alone past the ratio, fb under it)", result)
	}
	data, deletes := liveFiles(t, client, setup)
	var fbLive bool
	for _, df := range data {
		fbLive = fbLive || df.FilePath() == "data/fb.parquet"
	}
	if !fbLive || len(data) != 2 {
		t.Fatalf("live data %v, want fb and fa's rewrite", data)
	}
	if len(deletes) != 1 || deletes[0].ReferencedDataFile() == nil || *deletes[0].ReferencedDataFile() != "data/fb.parquet" {
		t.Fatalf("live delete files %v, want fb's vector only", deletes)
	}
}

// Detection proposes the reloaded table although min_input_files is not met,
// and does not when the ratio selection is off.
func TestDetectSchedulesDeletionVector(t *testing.T) {
	config := Config{
		SnapshotRetentionMs: hoursToMs(24 * 365),
		MaxSnapshotsToKeep:  10,
		TargetFileSizeBytes: 4096,
		MinInputFiles:       10,
		Operations:          "compact",
		ApplyDeletes:        true,
	}
	for _, tc := range []struct {
		name      string
		threshold int64
		want      int
		positions []uint64
	}{
		{"ratio on", 30, 1, []uint64{0, 1, 2}},
		{"ratio off", 0, 0, []uint64{0, 1, 2}},
		{"vector names more rows than the file has", 30, 0, []uint64{0, 1, 2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, client := startFakeFiler(t)
			setup := tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}
			writeV3Table(t, fs, setup,
				[]iceberg.ManifestEntry{dvDataEntry(t, "old.parquet", 3), dvDataEntry(t, "new.parquet", 3)},
				[]iceberg.ManifestEntry{putDeletionVector(t, fs, setup, "dv.puffin", "data/old.parquet", tc.positions...)},
				0, 6)
			cfg := config
			cfg.DeleteRatioThresholdPercent = tc.threshold
			tables, err := NewHandler(nil).scanTablesForMaintenance(context.Background(), client, cfg, "", "", "", 0)
			if err != nil {
				t.Fatalf("scanTablesForMaintenance: %v", err)
			}
			if len(tables) != tc.want {
				t.Fatalf("candidates = %d, want %d", len(tables), tc.want)
			}
		})
	}
}

// writeV3Table stores a format-version-3 table in the fake filer: a data
// manifest whose entries carry no first_row_id (so readers exercise manifest
// first_row_id inheritance), an optional delete manifest, and the manifest
// list + snapshot that commit them at sequence number 1.
func writeV3Table(t *testing.T, fs *fakeFilerServer, setup tableSetup,
	dataManifestEntries, deleteManifestEntries []iceberg.ManifestEntry,
	listFirstRowID, addedRows int64) table.Metadata {
	t.Helper()

	schema := newTestSchema()
	spec := *iceberg.UnpartitionedSpec
	location := "s3://" + setup.BucketName + "/" + setup.dataPath()

	base, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, location, nil)
	if err != nil {
		t.Fatalf("new metadata: %v", err)
	}
	builder, err := table.MetadataBuilderFromBase(base, location)
	if err != nil {
		t.Fatalf("metadata builder: %v", err)
	}
	if err := builder.SetFormatVersion(3); err != nil {
		t.Fatalf("set format version: %v", err)
	}
	if _, err := builder.Build(); err != nil {
		t.Fatalf("build v3 metadata: %v", err)
	}

	snapID := int64(1)
	var manifestBuf bytes.Buffer
	dataMf, err := iceberg.WriteManifest(setup.fileRef("metadata", "m0.avro"), &manifestBuf, 3, spec, schema, snapID, dataManifestEntries)
	if err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	metaDir := path.Join(s3tables.TablesPath, setup.BucketName, setup.dataPath(), "metadata")
	fs.putEntry(metaDir, "m0.avro", &filer_pb.Entry{
		Name:    "m0.avro",
		Content: manifestBuf.Bytes(),
	})

	manifests := []iceberg.ManifestFile{dataMf}
	if len(deleteManifestEntries) > 0 {
		delMf, delBytes := writeDeleteManifestForTest(
			t, setup.fileRef("metadata", "del.avro"), 3, spec, schema, snapID, deleteManifestEntries)
		fs.putEntry(metaDir, "del.avro", &filer_pb.Entry{
			Name:    "del.avro",
			Content: delBytes,
		})
		manifests = append(manifests, delMf)
	}

	var listBuf bytes.Buffer
	seqNum := int64(1)
	if err := iceberg.WriteManifestList(3, &listBuf, snapID, nil, &seqNum, listFirstRowID, manifests); err != nil {
		t.Fatalf("write manifest list: %v", err)
	}
	fs.putEntry(metaDir, "snap-1.avro", &filer_pb.Entry{
		Name:    "snap-1.avro",
		Content: listBuf.Bytes(),
	})

	snap := table.Snapshot{
		SnapshotID:     snapID,
		SequenceNumber: seqNum,
		TimestampMs:    time.Now().UnixMilli(),
		ManifestList:   setup.fileRef("metadata", "snap-1.avro"),
		FirstRowID:     ptrInt64(listFirstRowID),
		AddedRows:      &addedRows,
	}
	if err := builder.AddSnapshot(&snap); err != nil {
		t.Fatalf("add snapshot: %v", err)
	}
	if err := builder.SetSnapshotRef(table.MainBranch, snapID, table.BranchRef); err != nil {
		t.Fatalf("set snapshot ref: %v", err)
	}
	meta, err := builder.Build()
	if err != nil {
		t.Fatalf("build metadata with snapshot: %v", err)
	}

	fullMetadataJSON, err := json.Marshal(meta)
	if err != nil {
		t.Fatalf("marshal metadata: %v", err)
	}
	internalMeta := map[string]interface{}{
		"metadataVersion":  1,
		"metadataLocation": setup.fileRef("metadata", "v1.metadata.json"),
		"metadata":         map[string]interface{}{"fullMetadata": json.RawMessage(fullMetadataJSON)},
	}
	xattr, err := json.Marshal(internalMeta)
	if err != nil {
		t.Fatalf("marshal xattr: %v", err)
	}
	bucketPath := path.Join(s3tables.TablesPath, setup.BucketName)
	fs.putEntry(s3tables.TablesPath, setup.BucketName, &filer_pb.Entry{
		Name:        setup.BucketName,
		IsDirectory: true,
		Extended:    map[string][]byte{s3tables.ExtendedKeyTableBucket: []byte("true")},
	})
	fs.putEntry(bucketPath, setup.Namespace, &filer_pb.Entry{Name: setup.Namespace, IsDirectory: true})
	fs.putEntry(path.Join(bucketPath, setup.Namespace), setup.TableName, &filer_pb.Entry{
		Name:        setup.TableName,
		IsDirectory: true,
		Extended: map[string][]byte{
			s3tables.ExtendedKeyMetadata:        xattr,
			s3tables.ExtendedKeyMetadataVersion: metadataVersionXattr(1),
		},
	})
	return meta
}

func ptrInt64(v int64) *int64 { return &v }

func TestReadDeletionVectorBlobPastTheEnd(t *testing.T) {
	dfb, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		"data/dv.puffin", iceberg.PuffinFile, map[int]any{}, nil, nil, 1, 8)
	if err != nil {
		t.Fatalf("build dv file: %v", err)
	}
	dfb.ReferencedDataFile("data/f1.parquet").ContentOffset(math.MaxInt64).ContentSizeInBytes(2)
	cache := map[string][]byte{"data/dv.puffin": make([]byte, 8)}
	if _, err := readDeletionVector(context.Background(), nil, "test-bucket", "ns/tbl", dfb.Build(), cache); err == nil {
		t.Fatal("blob past the end of the Puffin file was accepted")
	}
}

func readRawDeletionVector(t *testing.T, bitmap []byte, count int64) (*roaring64.Bitmap, error) {
	t.Helper()
	body := binary.LittleEndian.AppendUint32(nil, dv.DVMagicNumber)
	body = append(body, bitmap...)
	blob := binary.BigEndian.AppendUint32(nil, uint32(len(body)))
	blob = append(blob, body...)
	blob = binary.BigEndian.AppendUint32(blob, crc32.ChecksumIEEE(body))

	dfb, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		"data/dv.puffin", iceberg.PuffinFile, map[int]any{}, nil, nil, count, int64(len(blob)))
	if err != nil {
		t.Fatalf("build dv file: %v", err)
	}
	dfb.ReferencedDataFile("data/f1.parquet").ContentOffset(0).ContentSizeInBytes(int64(len(blob)))
	cache := map[string][]byte{"data/dv.puffin": blob}
	return readDeletionVector(context.Background(), nil, "test-bucket", "ns/tbl", dfb.Build(), cache)
}

func TestReadDeletionVectorRejectsEmptyBucket(t *testing.T) {
	var buckets bytes.Buffer
	binary.Write(&buckets, binary.LittleEndian, uint64(2))
	for key, bucket := range []*roaring.Bitmap{roaring.BitmapOf(0, 1, 2), roaring.New()} {
		binary.Write(&buckets, binary.LittleEndian, uint32(key))
		if _, err := bucket.WriteTo(&buckets); err != nil {
			t.Fatalf("write bucket: %v", err)
		}
	}
	if _, err := readRawDeletionVector(t, buckets.Bytes(), 3); err == nil {
		t.Fatal("vector with an empty bucket was accepted")
	}
}

func TestReadDeletionVectorRejectsOverlappingRuns(t *testing.T) {
	bitmap := binary.LittleEndian.AppendUint64(nil, 1)
	bitmap = binary.LittleEndian.AppendUint32(bitmap, 0)
	bitmap = binary.LittleEndian.AppendUint32(bitmap, 12347)
	bitmap = append(bitmap, 1)
	for _, v := range []uint16{0, 9, 2, 0, 4, 2, 4} {
		bitmap = binary.LittleEndian.AppendUint16(bitmap, v)
	}
	if _, err := readRawDeletionVector(t, bitmap, 10); err == nil {
		t.Fatal("vector with overlapping runs was accepted")
	}
}

func TestReadDeletionVectorAcceptsFragmentedVector(t *testing.T) {
	want := roaring64.New()
	for _, bucket := range []uint64{0, 3} {
		for container := uint64(0); container < 4; container++ {
			base := bucket<<32 | container<<16
			for k := uint64(0); k < 2047; k++ {
				want.AddRange(base+4*k, base+4*k+3)
			}
		}
		base := bucket<<32 | 5<<16
		for k := uint64(0); k < 1<<16; k += 2 {
			want.Add(base + k)
		}
		want.AddMany([]uint64{bucket<<32 | 7<<16 | 1, bucket<<32 | 7<<16 | 9})
	}
	want.AddRange(9<<32, 9<<32+100)
	want.RunOptimize()
	if err := want.Validate(); err != nil {
		t.Fatalf("test vector is not valid: %v", err)
	}
	var bitmap bytes.Buffer
	if _, err := want.WriteTo(&bitmap); err != nil {
		t.Fatalf("write vector: %v", err)
	}
	got, err := readRawDeletionVector(t, bitmap.Bytes(), int64(want.GetCardinality()))
	if err != nil {
		t.Fatalf("valid fragmented vector rejected: %v", err)
	}
	if !got.Equals(want) {
		t.Fatal("decoded vector differs")
	}
}

func TestCompactionPlanningConfigHashCoversApplyDeletes(t *testing.T) {
	on := Config{ApplyDeletes: true, DeleteRatioThresholdPercent: 30}
	off := on
	off.ApplyDeletes = false
	if compactionPlanningConfigHash(on) == compactionPlanningConfigHash(off) {
		t.Fatal("apply_deletes on and off share a cached compaction plan")
	}
}

// Execution skips a table with deletes while apply_deletes is off, so
// detection must not propose it either.
func TestDetectSkipsDeletesWhenApplyDeletesOff(t *testing.T) {
	config := Config{
		SnapshotRetentionMs: hoursToMs(24 * 365),
		MaxSnapshotsToKeep:  10,
		TargetFileSizeBytes: 4096,
		MinInputFiles:       2,
		Operations:          "compact",
	}
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}
	writeV3Table(t, fs, setup,
		[]iceberg.ManifestEntry{dvDataEntry(t, "a.parquet", 3), dvDataEntry(t, "b.parquet", 3)},
		[]iceberg.ManifestEntry{putDeletionVector(t, fs, setup, "dv.puffin", "data/a.parquet", 0)},
		0, 6)
	tables, err := NewHandler(nil).scanTablesForMaintenance(context.Background(), client, config, "", "", "", 0)
	if err != nil {
		t.Fatalf("scanTablesForMaintenance: %v", err)
	}
	if len(tables) != 0 {
		t.Fatalf("candidates = %d, want 0: execution skips this table", len(tables))
	}
}

// A drop-only bin reads nothing, so the sort input cap does not apply to it.
func TestSortInputCapKeepsDropOnlyBin(t *testing.T) {
	config := Config{SortMaxInputBytes: 100}
	plan := &compactionRewritePlan{strategy: "sort"}
	bins := filterCompactionBinsByPlan([]compactionBin{
		{TotalSize: 1000, DropOnly: true},
		{TotalSize: 1000},
	}, config, plan)
	if len(bins) != 1 || !bins[0].DropOnly {
		t.Fatalf("bins = %+v, want only the drop-only bin", bins)
	}
}

// Under the sort input cap, delete-heavy files pack by their input bytes too:
// two half-deleted 75-byte files fit a 100-byte cap by live bytes, but not
// together by the bytes the merge reads.
func TestDeleteHeavyBinsKeepSortInputCap(t *testing.T) {
	dvs := &deletionVectorSet{cardinality: map[string]int64{}, entries: map[string]iceberg.ManifestEntry{}}
	var entries []iceberg.ManifestEntry
	for _, name := range []string{"a.parquet", "b.parquet"} {
		dfb, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "data/"+name,
			iceberg.ParquetFile, map[int]any{}, nil, nil, 4, 75)
		if err != nil {
			t.Fatalf("build data file: %v", err)
		}
		snapID := int64(1)
		entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, dfb.Build()))
		key, err := normalizeIcebergPath("data/"+name, "test-bucket", "ns/tbl")
		if err != nil {
			t.Fatal(err)
		}
		dvs.cardinality[key] = 2
	}
	bins, err := buildDeleteHeavyBins(entries, dvs, 100, 100, nil, nil, "test-bucket", "ns/tbl")
	if err != nil {
		t.Fatalf("buildDeleteHeavyBins: %v", err)
	}
	for _, bin := range bins {
		if bin.TotalSize > 100 {
			t.Fatalf("bin reads %d bytes, past the 100-byte sort input cap", bin.TotalSize)
		}
	}
	if len(bins) != 2 {
		t.Fatalf("bins = %d, want 2", len(bins))
	}
}

// 29 of 50 rows is exactly 58%: a float share (29.0/50*100 = 57.99...) missed it.
func TestSplitDeleteHeavyAtExactThreshold(t *testing.T) {
	snapID := int64(1)
	entry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil,
		mustDataFile(t, *iceberg.UnpartitionedSpec, "data/a.parquet", 50))
	key, err := normalizeIcebergPath("data/a.parquet", "test-bucket", "ns/tbl")
	if err != nil {
		t.Fatal(err)
	}
	dvs := &deletionVectorSet{cardinality: map[string]int64{key: 29}}
	heavy, _, err := splitDeleteHeavy([]iceberg.ManifestEntry{entry}, dvs, 58, 4096, "test-bucket", "ns/tbl")
	if err != nil {
		t.Fatalf("splitDeleteHeavy: %v", err)
	}
	if len(heavy) != 1 {
		t.Fatal("a file deleted exactly at the threshold was not selected")
	}
}

// Delete-heavy files merge in the order of their bounds, not manifest order.
func TestDeleteHeavyBinsFollowBounds(t *testing.T) {
	meta, err := table.NewMetadata(newTestSchema(), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://test-bucket/ns/tbl", nil)
	if err != nil {
		t.Fatalf("create metadata: %v", err)
	}
	dvs := &deletionVectorSet{cardinality: map[string]int64{}}
	var entries []iceberg.ManifestEntry
	for _, f := range []struct {
		name   string
		lo, hi int64
	}{{"c.parquet", 20, 29}, {"a.parquet", 0, 9}, {"b.parquet", 10, 19}} {
		dfb, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "data/"+f.name,
			iceberg.ParquetFile, map[int]any{}, nil, nil, 10, 100)
		if err != nil {
			t.Fatalf("build data file: %v", err)
		}
		lo, _ := iceberg.Int64Literal(f.lo).MarshalBinary()
		hi, _ := iceberg.Int64Literal(f.hi).MarshalBinary()
		dfb.LowerBoundValues(map[int][]byte{1: lo}).UpperBoundValues(map[int][]byte{1: hi})
		snapID := int64(1)
		entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, dfb.Build()))
		key, err := normalizeIcebergPath("data/"+f.name, "test-bucket", "ns/tbl")
		if err != nil {
			t.Fatal(err)
		}
		dvs.cardinality[key] = 5
	}
	bins, err := buildDeleteHeavyBins(entries, dvs, 4096, 0, meta, nil, "test-bucket", "ns/tbl")
	if err != nil {
		t.Fatalf("buildDeleteHeavyBins: %v", err)
	}
	if len(bins) != 1 || len(bins[0].Entries) != 3 {
		t.Fatalf("bins = %+v, want one bin of 3 files", bins)
	}
	for i, want := range []string{"data/a.parquet", "data/b.parquet", "data/c.parquet"} {
		if got := bins[0].Entries[i].DataFile().FilePath(); got != want {
			t.Fatalf("file %d = %s, want %s", i, got, want)
		}
	}
}

// A vector naming more rows than its data file has is never loaded: its file
// stays as it is, with its vector, while the other files compact.
func TestCompactSkipsVectorLargerThanItsFile(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}
	rows := []lineageDataRow{{1, "a"}, {2, "b"}, {3, "c"}, {4, "d"}}
	for _, name := range []string{"f1.parquet", "f2.parquet", "f3.parquet"} {
		putDataFileRows(t, fs, name, rows)
	}
	bitmap := dv.NewRoaringPositionBitmap()
	bitmap.SetRange(0, 1<<28)
	writeV3Table(t, fs, setup,
		[]iceberg.ManifestEntry{dvDataEntry(t, "f1.parquet", 4), dvDataEntry(t, "f2.parquet", 4), dvDataEntry(t, "f3.parquet", 4)},
		[]iceberg.ManifestEntry{putDeletionVectorBitmap(t, fs, setup, "dv.puffin", "data/f1.parquet", bitmap)}, 0, 12)
	var read bool
	fs.beforeLookup = func(_ *fakeFilerServer, req *filer_pb.LookupDirectoryEntryRequest) {
		if req.Name == "dv.puffin" {
			read = true
		}
	}
	config := Config{TargetFileSizeBytes: 4096, MinInputFiles: 2, ApplyDeletes: true}
	result, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
	if err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	if read {
		t.Fatal("loaded a vector naming more rows than its file has")
	}
	if !strings.Contains(result, "compacted 2 files into 1") {
		t.Fatalf("unexpected result: %q", result)
	}
	data, deletes := liveFiles(t, client, setup)
	kept := false
	for _, df := range data {
		kept = kept || df.FilePath() == "data/f1.parquet"
	}
	if len(data) != 2 || !kept || len(deletes) != 1 {
		t.Fatalf("live data %v, deletes %d; want f1 with its vector and the merged file", data, len(deletes))
	}
}

// A vector whose data file claims as many rows is applied by membership: the
// merge never holds a position per deleted row.
func TestCompactAppliesLargeVectorWithoutExpandingIt(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}
	rows := []lineageDataRow{{1, "a"}, {2, "b"}, {3, "c"}, {4, "d"}}
	for _, name := range []string{"f1.parquet", "f2.parquet", "f3.parquet"} {
		putDataFileRows(t, fs, name, rows)
	}
	bitmap := dv.NewRoaringPositionBitmap()
	bitmap.SetRange(1, 1<<28)
	writeV3Table(t, fs, setup,
		[]iceberg.ManifestEntry{dvDataEntry(t, "f1.parquet", 1<<28), dvDataEntry(t, "f2.parquet", 4), dvDataEntry(t, "f3.parquet", 4)},
		[]iceberg.ManifestEntry{putDeletionVectorBitmap(t, fs, setup, "dv.puffin", "data/f1.parquet", bitmap)}, 0, 12)
	config := Config{TargetFileSizeBytes: 4096, MinInputFiles: 2, ApplyDeletes: true}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	result, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 256<<20 {
		t.Fatalf("compaction allocated %d bytes for a vector of %d positions", allocated, bitmap.Cardinality())
	}
	if !strings.Contains(result, "compacted 3 files into 1") {
		t.Fatalf("unexpected result: %q", result)
	}
	data, deletes := liveFiles(t, client, setup)
	if len(data) != 1 || data[0].Count() != 9 || len(deletes) != 0 {
		t.Fatalf("live data %v, deletes %d; want one 9-row file and no vector", data, len(deletes))
	}
}

// A covered file at the target size enters no bin, so its vector is not read.
func TestCompactSkipsVectorOfFileAtTargetSize(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}
	putDataFileRows(t, fs, "f1.parquet", []lineageDataRow{{1, "a"}, {2, "b"}, {3, "c"}, {4, "d"}})
	writeV3Table(t, fs, setup, []iceberg.ManifestEntry{dvDataEntry(t, "f1.parquet", 4)},
		[]iceberg.ManifestEntry{putDeletionVector(t, fs, setup, "dv.puffin", "data/f1.parquet", 1)}, 0, 4)
	var read bool
	fs.beforeLookup = func(_ *fakeFilerServer, req *filer_pb.LookupDirectoryEntryRequest) {
		if req.Name == "dv.puffin" {
			read = true
		}
	}
	config := Config{TargetFileSizeBytes: 512, MinInputFiles: 2, ApplyDeletes: true} // the entry says 1024 bytes
	if _, _, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil); err != nil {
		t.Fatalf("compactDataFiles: %v", err)
	}
	if read {
		t.Fatal("read the vector of a file no bin can take")
	}
}

// A file whose count says every row is deleted but whose positions do not is
// rewritten, and packs by its whole size rather than by zero live bytes.
func TestDeleteHeavyBinsCountWholeFileWhenPositionsDisagree(t *testing.T) {
	dvs := &deletionVectorSet{cardinality: map[string]int64{}, positions: map[string]*roaring64.Bitmap{}}
	var entries []iceberg.ManifestEntry
	for _, name := range []string{"a.parquet", "b.parquet"} {
		dfb, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "data/"+name,
			iceberg.ParquetFile, map[int]any{}, nil, nil, 4, 75)
		if err != nil {
			t.Fatalf("build data file: %v", err)
		}
		snapID := int64(1)
		entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, dfb.Build()))
		key, err := normalizeIcebergPath("data/"+name, "test-bucket", "ns/tbl")
		if err != nil {
			t.Fatal(err)
		}
		dvs.cardinality[key] = 4
		dvs.positions[key] = roaring64.New()
		dvs.positions[key].AddRange(4, 8)
	}
	bins, err := buildDeleteHeavyBins(entries, dvs, 100, 0, nil, nil, "test-bucket", "ns/tbl")
	if err != nil {
		t.Fatalf("buildDeleteHeavyBins: %v", err)
	}
	if len(bins) != 2 || bins[0].DropOnly || bins[1].DropOnly {
		t.Fatalf("bins = %+v, want two rewrite bins of one file each", bins)
	}
}

// coversWholeFile checks a vector's bounds without visiting its positions.
func TestCoversWholeFileChecksBounds(t *testing.T) {
	dvs := &deletionVectorSet{positions: map[string]*roaring64.Bitmap{}}
	dvs.positions["whole"] = roaring64.New()
	dvs.positions["whole"].AddRange(0, 1<<34)
	dvs.positions["shifted"] = roaring64.New()
	dvs.positions["shifted"].AddRange(1, 1<<34+1)
	if !dvs.coversWholeFile("whole", 1<<34) {
		t.Error("a vector of every position does not cover its file")
	}
	if dvs.coversWholeFile("shifted", 1<<34) {
		t.Error("a vector past the file's last row covers it")
	}
	if dvs.coversWholeFile("whole", 1<<34+1) {
		t.Error("a vector missing the last row covers the file")
	}
}
