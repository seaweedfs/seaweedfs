package iceberg

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/parquet-go/parquet-go"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// BOOLEAN columns that Arrow and parquet-mr write with data page v2 are
// RLE-encoded. parquet-go v0.32.0 read such a column wrong (a run's value
// expanded byte by byte, runs taken as multiples of 8 values) and wrote its own
// runs of trues with the value byte 0xFF, which DuckDB refuses ("Payload value
// bigger than allowed"). v0.33.0 reads and writes them as the format says.
//
// testdata/arrow-rle-boolean-{a,b}.parquet: pyarrow 25.0.1, data page v2, the
// boolean RLE encoding, zstd, 4 KB pages; ids 0-5999 and 6000-8999, field ids 1
// (id, long, required) and 2 (flag, boolean, optional). flag(id) is
// rleFixtureFlag.

func rleFixtureFlag(id int64) (value, null bool) {
	if id%97 == 5 {
		return false, true
	}
	r := id % 4112
	switch {
	case r < 1001:
		return true, false
	case r < 2000:
		return false, false
	case r < 2013:
		return true, false
	case r < 2016:
		return false, false
	}
	return r%3 == 0, false
}

const (
	rleFixtureIDField   = 1
	rleFixtureFlagField = 2
)

// readFlags reads (id, flag) from a Parquet file with this package's reader, by column name.
func readFlags(t *testing.T, name string, data []byte) map[int64]*bool {
	t.Helper()
	f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("%s: open: %v", name, err)
	}
	idCol, okID := f.Schema().Lookup("id")
	flagCol, okFlag := f.Schema().Lookup("flag")
	if !okID || !okFlag {
		t.Fatalf("%s: no id or flag column", name)
	}
	out := map[int64]*bool{}
	r := parquet.NewReader(f)
	rows := make([]parquet.Row, 1024)
	for {
		n, err := r.ReadRows(rows)
		for _, row := range rows[:n] {
			var id int64
			var flag *bool
			for _, v := range row {
				switch v.Column() {
				case idCol.ColumnIndex:
					id = v.Int64()
				case flagCol.ColumnIndex:
					if !v.IsNull() {
						b := v.Boolean()
						flag = &b
					}
				}
			}
			if _, dup := out[id]; dup {
				t.Fatalf("%s: id %d read twice", name, id)
			}
			out[id] = flag
		}
		if err != nil {
			if err != io.EOF {
				t.Fatalf("%s: read rows: %v", name, err)
			}
			break
		}
	}
	return out
}

func checkFlags(t *testing.T, what string, got map[int64]*bool, lo, hi int64) {
	t.Helper()
	if len(got) != int(hi-lo) {
		t.Fatalf("%s: %d rows, want %d", what, len(got), hi-lo)
	}
	wrong := 0
	first := int64(-1)
	for id := lo; id < hi; id++ {
		want, null := rleFixtureFlag(id)
		g, ok := got[id]
		if !ok || (g == nil) != null || (g != nil && *g != want) {
			if first < 0 {
				first = id
			}
			wrong++
		}
	}
	if wrong > 0 {
		t.Fatalf("%s: %d of %d flags wrong, the first at id %d", what, wrong, hi-lo, first)
	}
}

func rleFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(path.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// The reader alone: both fixtures read back every flag.
func TestReadArrowRLEBooleans(t *testing.T) {
	checkFlags(t, "fixture a", readFlags(t, "a", rleFixture(t, "arrow-rle-boolean-a.parquet")), 0, 6000)
	checkFlags(t, "fixture b", readFlags(t, "b", rleFixture(t, "arrow-rle-boolean-b.parquet")), 6000, 9000)
}

// namedParquet is one data file of a table built by populateParquetTable.
type namedParquet struct {
	name string
	data []byte
	rows int64
}

// populateParquetTable is a v2 unpartitioned table of the given Iceberg schema whose data files are the given Parquet
// files, in this order, one manifest each.
func populateParquetTable(t *testing.T, fs *fakeFilerServer, setup tableSetup, schema *iceberg.Schema, files []namedParquet) {
	t.Helper()
	spec := *iceberg.UnpartitionedSpec
	location := "s3://" + setup.BucketName + "/" + setup.dataPath()
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, location, iceberg.Properties{"format-version": "2"})
	if err != nil {
		t.Fatal(err)
	}
	bucketPath := path.Join(s3tables.TablesPath, setup.BucketName)
	tableFilerPath := path.Join(bucketPath, setup.dataPath())
	metaDir, dataDir := path.Join(tableFilerPath, "metadata"), path.Join(tableFilerPath, "data")
	putFile := func(dir, name string, data []byte) {
		fs.putEntry(dir, name, &filer_pb.Entry{Name: name, Content: data,
			Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), FileSize: uint64(len(data))}})
	}
	snapID := int64(1)
	var manifests []iceberg.ManifestFile
	for i, f := range files {
		putFile(dataDir, f.name, f.data)
		dfb, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, setup.fileRef("data", f.name), iceberg.ParquetFile, map[int]any{}, nil, nil, f.rows, int64(len(f.data)))
		if err != nil {
			t.Fatal(err)
		}
		entry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, nil, nil, dfb.Build())
		mname := fmt.Sprintf("data-manifest-%d.avro", i)
		var buf bytes.Buffer
		mf, err := iceberg.WriteManifest(setup.fileRef("metadata", mname), &buf, 2, spec, schema, snapID, []iceberg.ManifestEntry{entry})
		if err != nil {
			t.Fatal(err)
		}
		putFile(metaDir, mname, buf.Bytes())
		manifests = append(manifests, mf)
	}
	var mlBuf bytes.Buffer
	seqNum := int64(1)
	if err := iceberg.WriteManifestList(2, &mlBuf, snapID, nil, &seqNum, 0, manifests); err != nil {
		t.Fatal(err)
	}
	putFile(metaDir, "snap-1.avro", mlBuf.Bytes())
	snap := table.Snapshot{SnapshotID: snapID, SequenceNumber: 1, TimestampMs: time.Now().UnixMilli(),
		ManifestList: setup.fileRef("metadata", "snap-1.avro"),
		Summary:      &table.Summary{Operation: table.OpAppend, Properties: map[string]string{}}}
	builder, err := table.MetadataBuilderFromBase(meta, location)
	if err != nil {
		t.Fatal(err)
	}
	if err := builder.AddSnapshot(&snap); err != nil {
		t.Fatal(err)
	}
	if err := builder.SetSnapshotRef(table.MainBranch, snapID, table.BranchRef); err != nil {
		t.Fatal(err)
	}
	if meta, err = builder.Build(); err != nil {
		t.Fatal(err)
	}
	full, _ := json.Marshal(meta)
	xattr, _ := json.Marshal(map[string]interface{}{
		"metadataVersion":  1,
		"metadataLocation": setup.fileRef("metadata", "v1.metadata.json"),
		"metadata":         map[string]interface{}{"fullMetadata": json.RawMessage(full)},
	})
	fs.putEntry(s3tables.TablesPath, setup.BucketName, &filer_pb.Entry{
		Name: setup.BucketName, IsDirectory: true, Extended: map[string][]byte{s3tables.ExtendedKeyTableBucket: []byte("true")},
	})
	fs.putEntry(bucketPath, setup.Namespace, &filer_pb.Entry{Name: setup.Namespace, IsDirectory: true})
	fs.putEntry(path.Join(bucketPath, setup.Namespace), setup.TableName, &filer_pb.Entry{
		Name: setup.TableName, IsDirectory: true, Extended: map[string][]byte{s3tables.ExtendedKeyMetadata: xattr},
	})
}

// The compactor end to end: the two Arrow files merge into one, and every flag of the 9,000 rows survives.
func TestCompactKeepsArrowRLEBooleans(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "flags"}
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: rleFixtureIDField, Type: iceberg.PrimitiveTypes.Int64, Name: "id", Required: true},
		iceberg.NestedField{ID: rleFixtureFlagField, Type: iceberg.PrimitiveTypes.Bool, Name: "flag", Required: false},
	)
	populateParquetTable(t, fs, setup, schema, []namedParquet{
		{"arrow-rle-boolean-a.parquet", rleFixture(t, "arrow-rle-boolean-a.parquet"), 6000},
		{"arrow-rle-boolean-b.parquet", rleFixture(t, "arrow-rle-boolean-b.parquet"), 3000},
	})
	result := compactGeo(t, client, setup, Config{})
	if want := "compacted 2 files into 1"; !bytes.Contains([]byte(result), []byte(want)) {
		t.Fatalf("result %q, want %q", result, want)
	}
	outputs := compactedFiles(t, fs, setup)
	if len(outputs) != 1 {
		t.Fatalf("%d compacted files, want 1", len(outputs))
	}
	for name, data := range outputs {
		checkFlags(t, "compacted "+name, readFlags(t, name, data), 0, 9000)
	}
}

// testdata/arrow-plain-int32-{a,b}.parquet: pyarrow without dictionaries, so
// the INT32 and DATE column chunks list the encodings [RLE, PLAIN]. parquet-go
// v0.32.0 took the level encoding RLE as the column's encoding and the merge
// could not write ("RLE: cannot encode INT32 with invalid bit-width=0").
func TestCompactMergesNonDictionaryInt32AndDateColumns(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "ints"}
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Type: iceberg.PrimitiveTypes.Int64, Name: "id", Required: true},
		iceberg.NestedField{ID: 2, Type: iceberg.PrimitiveTypes.Int32, Name: "n", Required: false},
		iceberg.NestedField{ID: 3, Type: iceberg.PrimitiveTypes.Date, Name: "d", Required: false},
	)
	populateParquetTable(t, fs, setup, schema, []namedParquet{
		{"arrow-plain-int32-a.parquet", rleFixture(t, "arrow-plain-int32-a.parquet"), 2000},
		{"arrow-plain-int32-b.parquet", rleFixture(t, "arrow-plain-int32-b.parquet"), 1000},
	})
	if result := compactGeo(t, client, setup, Config{}); !bytes.Contains([]byte(result), []byte("compacted 2 files into 1")) {
		t.Fatalf("result %q", result)
	}
	firstDay := int32(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix() / 86400)
	for name, data := range compactedFiles(t, fs, setup) {
		f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatal(err)
		}
		cols := map[string]int{}
		for i, leaf := range f.Schema().Fields() {
			cols[leaf.Name()] = i
		}
		r := parquet.NewReader(f)
		rows := make([]parquet.Row, 512)
		seen, wrong := map[int64]bool{}, 0
		for {
			n, err := r.ReadRows(rows)
			for _, row := range rows[:n] {
				var id int64
				var num, day parquet.Value
				for _, v := range row {
					switch v.Column() {
					case cols["id"]:
						id = v.Int64()
					case cols["n"]:
						num = v
					case cols["d"]:
						day = v
					}
				}
				if seen[id] || id < 0 || id >= 3000 {
					wrong++
				}
				seen[id] = true
				if (id%7 == 0) != num.IsNull() || (!num.IsNull() && int64(num.Int32()) != id) || day.Int32() != firstDay+int32(id%300) {
					wrong++
				}
			}
			if err != nil {
				if err != io.EOF {
					t.Fatalf("%s: read rows: %v", name, err)
				}
				break
			}
		}
		if len(seen) != 3000 || wrong != 0 {
			t.Fatalf("%s: %d distinct ids, %d wrong", name, len(seen), wrong)
		}
	}
}
