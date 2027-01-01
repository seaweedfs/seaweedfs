package s3tables

import (
	"context"
	"fmt"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
	"github.com/seaweedfs/seaweedfs/weed/worker/tasks/iceberg"
)

// runCompactionJob runs the iceberg_maintenance job for tbl as a worker would.
// It merges any two data files, and records its status on the table. A job that
// ran and failed is an error too.
func runCompactionJob(tbl rowsTable) error {
	return runCompactionJobAt(sharedCluster.filerGrpcPort, tbl)
}

// runCompactionJobAt is runCompactionJob against the filer at filerGrpcPort.
func runCompactionJobAt(filerGrpcPort int, tbl rowsTable) error {
	handler := iceberg.NewHandler(grpc.WithTransportCredentials(insecure.NewCredentials()))
	text := func(s string) *plugin_pb.ConfigValue {
		return &plugin_pb.ConfigValue{Kind: &plugin_pb.ConfigValue_StringValue{StringValue: s}}
	}
	sender := &completedSender{}
	err := handler.Execute(context.Background(), &plugin_pb.ExecuteJobRequest{
		Job: &plugin_pb.JobSpec{
			JobId: fmt.Sprintf("test-%d", time.Now().UnixNano()), JobType: "iceberg_maintenance",
			Parameters: map[string]*plugin_pb.ConfigValue{
				"bucket_name":   text(tbl.bucket),
				"namespace":     text(path.Base(path.Dir(tbl.path))),
				"table_name":    text(path.Base(tbl.path)),
				"filer_address": text(fmt.Sprintf("127.0.0.1:%d", filerGrpcPort)),
			},
		},
		WorkerConfigValues: map[string]*plugin_pb.ConfigValue{
			"operations":      text("compact"),
			"min_input_files": {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: 2}},
		},
	}, sender)
	if err != nil {
		return err
	}
	if !sender.completed.GetSuccess() {
		return fmt.Errorf("job failed: %s", sender.completed.GetErrorMessage())
	}
	return nil
}

// createTwoFileTable creates a table of rows 1 to 4 in two data files, which
// compaction merges.
func createTwoFileTable(t *testing.T, client *S3TablesClient, f filerAPI, prefix string) rowsTable {
	t.Helper()
	tbl := createIcebergRowsTable(t, client, prefix)
	enableRows(t, f, tbl, rowchannel.Limits{})
	for _, ids := range [][]int{{1, 2}, {3, 4}} {
		result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(ids...))
		requireAccepted(t, result, err, int64(len(ids)))
		requireRowIngestJob(t, sharedCluster.filerPort, sharedCluster.filerGrpcPort, tbl)
	}
	return tbl
}

func (tbl rowsTable) bucketARN() string { return tbl.arn[:strings.Index(tbl.arn, "/table/")] }

func (tbl rowsTable) named(name string) rowsTable {
	return rowsTable{bucket: tbl.bucket, arn: tbl.bucketARN() + "/table/ns/" + name, path: path.Join(path.Dir(tbl.path), name), warehouse: tbl.warehouse}
}

func recordOf(t *testing.T, f filerAPI, tbl rowsTable) map[string][]byte {
	t.Helper()
	resp, err := filer_pb.LookupEntry(context.Background(), f, &filer_pb.LookupDirectoryEntryRequest{Directory: path.Dir(tbl.path), Name: path.Base(tbl.path)})
	if err != nil {
		require.ErrorIs(t, err, filer_pb.ErrNotFound)
		return nil
	}
	return resp.Entry.Extended
}

// claimForRename leaves the claim of a rename whose gateway stopped.
func claimForRename(t *testing.T, f filerAPI, tbl rowsTable) {
	t.Helper()
	require.NoError(t, s3tables.MutateCatalogEntry(context.Background(), f, tbl.path, nil, func(entry *filer_pb.Entry) error {
		entry.Extended[s3tables.ExtendedKeyDeleting] = []byte("rename")
		return nil
	}))
}

// A maintenance job changes nothing on the record of a table a rename has
// claimed, over either way the record is written: under the table lock with row
// ingestion enabled, and without it. The rename then finishes, maintenance goes
// on at the new name, and the old name is free.
func TestMaintenanceLeavesAClaimedTableAlone(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	f := dialFiler(t, sharedCluster.filerGrpcPort)
	for _, ingesting := range []bool{true, false} {
		t.Run(fmt.Sprintf("row ingestion %v", ingesting), func(t *testing.T) {
			tbl := createTwoFileTable(t, client, f, "maint-claim")
			if !ingesting {
				require.NoError(t, rowchannel.Disable(context.Background(), f, tbl.path, "test", 10*time.Second))
			}
			claimForRename(t, f, tbl)

			before := recordOf(t, f, tbl)
			_ = runCompactionJob(tbl)
			assert.Equal(t, before, recordOf(t, f, tbl), "maintenance changed the claimed record")

			require.NoError(t, client.RenameTable(tbl.bucketARN(), []string{"ns"}, "events", "", "renamed", ""))
			renamed := tbl.named("renamed")
			_ = runCompactionJob(tbl) // a job still running at the old name
			before = recordOf(t, f, renamed)
			require.NoError(t, runCompactionJob(renamed))
			after := recordOf(t, f, renamed)
			assert.NotEqual(t, before[s3tables.ExtendedKeyMetadataVersion], after[s3tables.ExtendedKeyMetadataVersion], "maintenance did not commit at the new name")
			assert.NotEmpty(t, after[s3tables.ExtendedKeyMaintenanceStatus])
			requireRows(t, scanRows(t, f, sharedCluster.filerPort, renamed), 1, 2, 3, 4)

			_, err := client.CreateTable(tbl.bucketARN(), []string{"ns"}, "events", "ICEBERG", nil, nil)
			require.NoError(t, err, "the old name is taken")
		})
	}
}

// Renames race maintenance jobs at both names. A rename may lose to a write
// that landed before its claim, but one that was refused leaves no claim, so
// the table can always be renamed again.
func TestRenameWhileMaintenanceRuns(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	f := dialFiler(t, sharedCluster.filerGrpcPort)
	tbl := createTwoFileTable(t, client, f, "maint-race")
	require.NoError(t, rowchannel.Disable(context.Background(), f, tbl.path, "test", 10*time.Second))

	var stop atomic.Bool
	var jobs atomic.Int64
	var workers sync.WaitGroup
	stopWorkers := func() {
		stop.Store(true)
		workers.Wait()
	}
	defer stopWorkers() // also when an assertion ends the test early
	for _, name := range []string{"events", "renamed"} {
		workers.Go(func() {
			for !stop.Load() {
				if runCompactionJob(tbl.named(name)) == nil {
					jobs.Add(1)
				}
			}
		})
	}
	const renames = 40
	from, to, refused := "events", "renamed", 0
	for i := 0; i < renames && !t.Failed(); i++ {
		deadline := time.Now().Add(30 * time.Second)
		for {
			err := client.RenameTable(tbl.bucketARN(), []string{"ns"}, from, "", to, "")
			for _, name := range []string{from, to} {
				assert.Empty(t, string(recordOf(t, f, tbl.named(name))[s3tables.ExtendedKeyDeleting]), "%s after rename %d: %v", name, i, err)
			}
			if err == nil || t.Failed() {
				break
			}
			refused++
			require.True(t, time.Now().Before(deadline), "rename %d is always refused: %v", i, err)
		}
		from, to = to, from
	}
	stopWorkers()
	t.Logf("%d renames, %d refused, against %d jobs", renames, refused, jobs.Load())
	require.Positive(t, jobs.Load())
	if !t.Failed() {
		requireRows(t, scanRows(t, f, sharedCluster.filerPort, tbl.named(from)), 1, 2, 3, 4)
	}
}

// A gateway stopped in the middle of a rename and its fence was recovered, so
// rows are admitted to the claimed table. Running the rename again waits for
// those rows, and the worker commits them.
func TestRowIngestionRenameAfterOneThatStopped(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	f := dialFiler(t, sharedCluster.filerGrpcPort)
	tbl := createIcebergRowsTable(t, client, "rows-rename-again")
	enableRows(t, f, tbl, rowchannel.Limits{})
	claimForRename(t, f, tbl)
	result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(1, 2))
	requireAccepted(t, result, err, 2)

	done := make(chan struct{})
	go func() {
		defer close(done)
		time.Sleep(300 * time.Millisecond)
		_, _ = runRowIngestJob(t, context.Background(), sharedCluster.filerPort, sharedCluster.filerGrpcPort, tbl)
	}()
	err = client.RenameTable(tbl.bucketARN(), []string{"ns"}, "events", "", "renamed", "")
	<-done
	require.NoError(t, err)
	renamed := tbl.named("renamed")
	assert.Equal(t, uint64(2), ingestState(t, f, renamed).Watermark.Rows)
	requireRows(t, scanRows(t, f, sharedCluster.filerPort, renamed), 1, 2)
}
