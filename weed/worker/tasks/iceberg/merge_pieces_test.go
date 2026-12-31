package iceberg

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// A spatial merge cut into files: together they hold every row, with its row id, each covers a stretch of the curve that
// no other does, and says which. Without a size there is one file.
func TestSpatialMergeInPieces(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "geo"}
	files := scatteredGeoFiles(6, 400, 58)
	files[2].Rows = append(files[2].Rows, geoRow{ID: 100000}) // no geometry: it has no key, and comes last
	meta := populateGeoTable(t, fs, setup, files, geoTableOptions{})
	bin := compactionBin{Entries: currentDataEntries(t, client, setup)}
	want := map[int64]int64{}
	for i, e := range bin.Entries {
		bin.TotalSize += e.DataFile().FileSizeBytes()
		for j, row := range readSpatialOutput(t, fs.getEntry(path.Join(s3tables.TablesPath, setup.BucketName, setup.dataPath(), "data"), path.Base(e.DataFile().FilePath())).Content) {
			want[row.ID] = *bin.Entries[i].DataFile().FirstRowID() + int64(j)
		}
	}
	world := geoBox4{-180, -90, 180, 90}
	spill := t.TempDir()
	plan := &compactionRewritePlan{strategy: rewriteStrategySpatial, bufferRows: minSortBufferRows, spillDir: spill,
		spatial: &spatialPlan{fieldID: geoTestGeomField, column: "geom", geographic: true}}
	merge := func(rowGroupRows, pieceSize int64, emit func(mergedPiece) error) (int64, error) {
		return mergeParquetFilesSorted(context.Background(), client, setup.BucketName, setup.dataPath(), bin, nil, nil, nil, meta.CurrentSchema(),
			plan, rowGroupRows, true, pieceSize, emit)
	}
	for _, tc := range []struct {
		rowGroupRows, pieceSize int64
		min, max                int
	}{{50, 0, 1, 1}, {50, bin.TotalSize / 4, 3, 6}, {50, 1 << 40, 1, 1}, {0, bin.TotalSize / 4, 1, 1}} {
		var pieces []mergedPiece
		rows, err := merge(tc.rowGroupRows, tc.pieceSize, func(p mergedPiece) error { pieces = append(pieces, p); return nil })
		if err != nil {
			t.Fatal(err)
		}
		if len(pieces) < tc.min || len(pieces) > tc.max || rows != int64(len(want)) {
			t.Fatalf("pieces of %d bytes: %d files, %d rows; want %d to %d files, %d rows", tc.pieceSize, len(pieces), rows, tc.min, tc.max, len(want))
		}
		got := map[int64]int64{}
		last := int64(-1)
		for i, p := range pieces {
			out := readSpatialOutput(t, p.data)
			if int64(len(out)) != p.rows {
				t.Errorf("file %d holds %d rows, reported %d", i, len(out), p.rows)
			}
			first, end := int64(spatialKeyNone), int64(spatialKeyNone)
			for _, row := range out {
				if _, twice := got[row.ID]; twice {
					t.Fatalf("file %d: row %d is written twice", i, row.ID)
				}
				got[row.ID] = *row.RowID
				key := keyOfWKB(t, row.Geom, world)
				if key < last {
					t.Fatalf("file %d: row %d is out of order", i, row.ID)
				}
				last = key
				if key != spatialKeyNone {
					if first == spatialKeyNone {
						first = key
					}
					end = key
				}
			}
			if p.lo != first || p.hi != end {
				t.Errorf("file %d spans keys %x..%x, reported %x..%x", i, first, end, p.lo, p.hi)
			}
		}
		if len(got) != len(want) {
			t.Fatalf("%d different rows, want %d", len(got), len(want))
		}
		for id, rowID := range want {
			if got[id] != rowID {
				t.Fatalf("row %d has _row_id %d, want %d", id, got[id], rowID)
			}
		}
	}

	full := errors.New("no space")
	calls := 0
	if _, err := merge(50, bin.TotalSize/4, func(mergedPiece) error { calls++; return full }); !errors.Is(err, full) || calls != 1 {
		t.Errorf("err = %v after %d files, want the merge to stop at the first that cannot be saved", err, calls)
	}
	if left, _ := os.ReadDir(spill); len(left) != 0 {
		t.Errorf("%d temporary files left", len(left))
	}
}

// A large input is read through a temporary file, which goes with the next one, and a short read is an error.
func TestMergeInputsThroughAFile(t *testing.T) {
	fs, client := startRemoteCachingFiler(t)
	dir := path.Join(s3tables.TablesPath, "tb", "ns/tbl", "data")
	put := func(name, fid string, size int, body []byte) {
		fs.volume.put(fid, body)
		fs.putEntry(dir, name, &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{FileSize: uint64(size)},
			Chunks: []*filer_pb.FileChunk{{FileId: fid, Size: uint64(len(body)), ModifiedTsNs: 1}}})
	}
	var a, b bytes.Buffer
	if err := errors.Join(parquet.Write(&a, []narrowSchemaRow{{1, "a"}, {2, "b"}}), parquet.Write(&b, []narrowSchemaRow{{3, "c"}})); err != nil {
		t.Fatal(err)
	}
	put("a.parquet", "7,000000a1", a.Len(), a.Bytes())
	put("b.parquet", "7,000000b1", b.Len(), b.Bytes())
	put("broken.parquet", "7,000000c1", a.Len(), bytes.Repeat([]byte{1}, a.Len()))

	inputs := &mergeInputs{dir: t.TempDir(), maxInMemory: int64(b.Len())}
	onDisk := func() int {
		left, err := os.ReadDir(inputs.dir)
		if err != nil {
			t.Fatal(err)
		}
		return len(left)
	}
	for _, tc := range []struct {
		name         string
		rows, onDisk int
	}{{"a.parquet", 2, 1}, {"b.parquet", 1, 0}, {"a.parquet", 2, 1}} {
		reader, err := inputs.open(context.Background(), client, "tb", "ns/tbl", "data/"+tc.name)
		if err != nil {
			t.Fatal(err)
		}
		rows := make([]parquet.Row, 10)
		if n, _ := reader.ReadRows(rows); n != tc.rows || onDisk() != tc.onDisk {
			t.Errorf("%s: %d rows, %d temporary files; want %d and %d", tc.name, n, onDisk(), tc.rows, tc.onDisk)
		}
		reader.Close()
	}
	if _, err := inputs.open(context.Background(), client, "tb", "ns/tbl", "data/broken.parquet"); err == nil || !strings.Contains(err.Error(), "broken.parquet") {
		t.Errorf("a broken file: err = %v, want it named", err)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := copyEntryContent(cancelled, &bytes.Buffer{}, client, fs.getEntry(dir, "a.parquet")); !errors.Is(err, context.Canceled) {
		t.Errorf("a cancelled copy: err = %v", err)
	}
	inputs.close()
	if n := onDisk(); n != 0 {
		t.Errorf("%d temporary files left", n)
	}
}
