package iceberg

import (
	"context"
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

// A backlog larger than one job may merge is worked off job by job, oldest data
// first and each a commit that keeps every row. A bin that cannot be merged does
// not use up the jobs, and without a limit one job takes everything.
func TestCompactMaxInput(t *testing.T) {
	ctx := context.Background()
	setup := wholePassSetup
	// partitions in the order they are planned, each with two files; the later
	// the partition, the older its data
	partitions := []string{"a", "b", "c", "d"}
	populate := func(t *testing.T) (*fakeFilerServer, filer_pb.SeaweedFilerClient) {
		fs, client := startFakeFiler(t)
		var files []wholePassFile
		for i, name := range partitions {
			for j := range 2 {
				files = append(files, wholePassFile{Name: fmt.Sprintf("%s%d.parquet", name, j), Content: iceberg.EntryContentData, SpecID: 1,
					Partition: map[int]any{wholePassNameField: name}, Seq: int64(len(partitions) - i), Rows: []idNameRow{{int64(10*i + j), name}}})
			}
		}
		populateWholePassTable(t, fs, files, table.UnsortedSortOrder)
		return fs, client
	}
	// small is the partitions whose two files are not merged yet
	small := func(t *testing.T, client filer_pb.SeaweedFilerClient) (out []string) {
		for _, e := range currentDataEntries(t, client, setup) {
			if name := e.DataFile().FilePath(); strings.HasSuffix(name, "0.parquet") && !strings.Contains(name, "compact-") {
				out = append(out, e.DataFile().Partition()[wholePassNameField].(string))
			}
		}
		slices.Sort(out)
		return out
	}
	config := wholePassConfig("")
	config.MinInputFiles = 2

	t.Run("no limit", func(t *testing.T) {
		_, client := populate(t)
		if result, _, err := NewHandler(nil).compactDataFiles(ctx, client, setup.BucketName, setup.tablePath(), config, nil); err != nil || strings.Contains(result, "left for") {
			t.Fatalf("%q, %v", result, err)
		}
		if left := small(t, client); len(left) != 0 {
			t.Errorf("partitions %v are not merged", left)
		}
	})
	t.Run("limit", func(t *testing.T) {
		fs, client := populate(t)
		before := readWholePassTable(t, client)
		// the oldest partition's bin cannot be merged
		broken := fs.getEntry(wholePassDataDir(), "d0.parquet")
		fs.putEntry(wholePassDataDir(), "d0.parquet", &filer_pb.Entry{Name: "d0.parquet", Content: make([]byte, len(broken.Content))})
		config := config
		config.CompactMaxInputBytes = 1 // a job always merges one bin
		for _, left := range [][]string{{"a", "b", "d"}, {"a", "d"}, {"d"}} {
			result, metrics, err := NewHandler(nil).compactDataFiles(ctx, client, setup.BucketName, setup.tablePath(), config, nil)
			if err != nil {
				t.Fatal(err)
			}
			if metrics[MetricFilesMerged] != 2 {
				t.Errorf("%q: %d files merged, want 2", result, metrics[MetricFilesMerged])
			}
			if got := small(t, client); !slices.Equal(got, left) {
				t.Fatalf("%q: partitions %v are left, want %v", result, got, left)
			}
			if waiting := len(left) > 1; strings.Contains(result, "left for the next run") != waiting {
				t.Errorf("%q, want bins left for the next run: %v", result, waiting)
			}
		}
		fs.putEntry(wholePassDataDir(), "d0.parquet", broken)
		if after := readWholePassTable(t, client); !slices.Equal(after.rows, before.rows) {
			t.Errorf("the table reads %v, want %v", after.rows, before.rows)
		}
	})
	// the bins of a job share the limit, and may use all of it
	for _, tc := range []struct {
		name  string
		short int64 // how much less than the two oldest bins hold
		left  []string
	}{
		{"two bins fit exactly", 0, []string{"a", "b"}},
		{"the second bin is a byte too large", 1, []string{"a", "b", "c"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, client := populate(t)
			config := config
			for _, e := range currentDataEntries(t, client, setup) {
				if name := e.DataFile().Partition()[wholePassNameField].(string); name == "c" || name == "d" {
					config.CompactMaxInputBytes += e.DataFile().FileSizeBytes()
				}
			}
			config.CompactMaxInputBytes -= tc.short
			result, _, err := NewHandler(nil).compactDataFiles(ctx, client, setup.BucketName, setup.tablePath(), config, nil)
			if err != nil {
				t.Fatal(err)
			}
			if got := small(t, client); !slices.Equal(got, tc.left) {
				t.Errorf("%q: partitions %v are left, want %v", result, got, tc.left)
			}
		})
	}
}

// The files of a v1 table all have sequence number 0: their snapshots tell which
// are the oldest. One the table no longer lists is older than those it does.
func TestCompactMaxInputTakesTheOldestFilesOfAV1Table(t *testing.T) {
	f := newAppendTable(t, "1")
	for range 2 {
		if err := f.appendRow(t); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Millisecond)
	}
	meta := f.state(t).Metadata
	second := meta.CurrentSnapshot()
	first := *second.ParentSnapshotID
	bin := func(name string, snapshots ...int64) compactionBin {
		b := compactionBin{PartitionKey: name}
		for _, id := range snapshots {
			zero := int64(0)
			df, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, name, iceberg.ParquetFile, nil, nil, nil, 1, 1)
			if err != nil {
				t.Fatal(err)
			}
			b.Entries = append(b.Entries, iceberg.NewManifestEntry(iceberg.EntryStatusEXISTING, &id, &zero, &zero, df.Build()))
		}
		return b
	}
	bins := []compactionBin{bin("second", second.SnapshotID), bin("first", second.SnapshotID, first), bin("expired", second.SnapshotID, 1)}
	sortOldestFirst(bins, meta)
	var got []string
	for _, b := range bins {
		got = append(got, b.PartitionKey)
	}
	if want := []string{"expired", "first", "second"}; !slices.Equal(got, want) {
		t.Errorf("bins in the order %v, want %v", got, want)
	}
}

// A bin of files with many deleted rows is packed by the bytes that are left of
// them. The limit is on what the job reads.
func TestCompactMaxInputLimitsDeleteHeavyBins(t *testing.T) {
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "test-bucket", Namespace: "ns", TableName: "tbl"}
	var data, vectors []iceberg.ManifestEntry
	for i := range int64(8) {
		name := fmt.Sprintf("f%d.parquet", i)
		putDataFileRows(t, fs, name, []lineageDataRow{{4 * i, "a"}, {4*i + 1, "b"}, {4*i + 2, "c"}, {4*i + 3, "d"}})
		data = append(data, dvDataEntry(t, name, 4))
		vectors = append(vectors, putDeletionVector(t, fs, setup, fmt.Sprintf("dv%d.puffin", i), "data/"+name, 0, 1, 2))
	}
	writeV3Table(t, fs, setup, data, vectors, 0, 32)
	size := data[0].DataFile().FileSizeBytes()
	config := Config{TargetFileSizeBytes: size * 4, MinInputFiles: 10, MaxCommitRetries: 3, ApplyDeletes: true,
		DeleteRatioThresholdPercent: 30, CompactMaxInputBytes: size * 5 / 2}
	result, metrics, err := NewHandler(nil).compactDataFiles(context.Background(), client, setup.BucketName, setup.tablePath(), config, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n := metrics[MetricFilesMerged]; n != 2 || !strings.Contains(result, "left for the next run") {
		t.Errorf("%q: %d files merged, want the two that fit the limit", result, n)
	}
}

// A file without geometry bounds is ordered over the table's grid like the rest,
// so today's waits until the day is over, also in a bin of its own.
func TestFileWithoutBoundsWaitsForItsDay(t *testing.T) {
	ctx := context.Background()
	fs, client := startFakeFiler(t)
	setup := tableSetup{BucketName: "tb", Namespace: "ns", TableName: "positions"}
	today := int32(time.Now().UTC().Unix()/86400) + 1 // still open if midnight passes during the test
	rows := []geoRow{{1, wkbPoint(1, 1)}, {2, wkbPoint(2, 2)}, {3, wkbPoint(3, 3)}, {4, wkbPoint(4, 4)}}
	feet, err := iceberg.GeometryTypeOf("EPSG:2913")
	if err != nil {
		t.Fatal(err)
	}
	meta := populateGeoTable(t, fs, setup, []geoFile{{Name: "bounds.parquet", Rows: rows, Day: today}, {Name: "none.parquet", Rows: rows, Day: today, NoBounds: true}},
		geoTableOptions{icebergType: feet, parquetCRS: "EPSG:2913", dayPartitioned: true})
	manifests, err := loadCurrentManifests(ctx, client, setup.BucketName, setup.dataPath(), meta)
	if err != nil {
		t.Fatal(err)
	}
	var vectors []iceberg.ManifestEntry
	var size int64
	for _, e := range currentDataEntries(t, client, setup) {
		df := e.DataFile()
		size = max(size, df.FileSizeBytes())
		b, err := iceberg.NewDataFileBuilder(meta.PartitionSpec(), iceberg.EntryContentPosDeletes, df.FilePath()+".puffin", iceberg.PuffinFile, df.Partition(), nil, nil, 3, 50)
		if err != nil {
			t.Fatal(err)
		}
		id := meta.CurrentSnapshot().SnapshotID
		vectors = append(vectors, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &id, nil, nil, b.ReferencedDataFile(df.FilePath()).ContentOffset(4).ContentSizeInBytes(46).Build()))
	}
	deletes, data := writeDeleteManifestForTest(t, setup.fileRef("metadata", "del.avro"), 3, meta.PartitionSpec(), meta.CurrentSchema(), meta.CurrentSnapshot().SnapshotID, vectors)
	fs.putEntry(path.Join(s3tables.TablesPath, setup.BucketName, setup.dataPath(), "metadata"), "del.avro", &filer_pb.Entry{Name: "del.avro", Content: data})
	manifests = append(manifests, deletes)

	config := spatialHoldConfig(true)
	config.TargetFileSizeBytes, config.MinInputFiles, config.ApplyDeletes, config.DeleteRatioThresholdPercent = 256<<20, 10, true, 30
	unlimited := compactionPlanningConfigHash(config)
	for limit, limited := range map[int64]bool{0: false, size: true} {
		config.CompactMaxInputBytes = limit
		got, release, err := compactionEligibility(ctx, client, setup.BucketName, setup.tablePath(), setup.dataPath(), manifests, config, meta, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got || release.IsZero() {
			t.Errorf("limit %d: eligible = %v, release %v; want the open day held", limit, got, release)
		}
		if changed := compactionPlanningConfigHash(config) != unlimited; changed != limited {
			t.Errorf("limit %d: the planning hash changed = %v, want %v", limit, changed, limited)
		}
	}
}
