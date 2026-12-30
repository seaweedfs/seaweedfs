package iceberg

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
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
}
