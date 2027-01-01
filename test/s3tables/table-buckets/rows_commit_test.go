package s3tables

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/worker/tasks/iceberg"
)

type completedSender struct {
	mu        sync.Mutex
	completed *plugin_pb.JobCompleted
}

func (s *completedSender) SendProgress(*plugin_pb.JobProgressUpdate) error { return nil }
func (s *completedSender) SendCompleted(c *plugin_pb.JobCompleted) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.completed = c
	return nil
}

// runRowIngestJob runs the s3tables_row_ingest job for tbl against the
// filer at filerPort, as a worker would, and returns how it completed.
func runRowIngestJob(t *testing.T, ctx context.Context, filerPort, filerGrpcPort int, tbl rowsTable) (*plugin_pb.JobCompleted, error) {
	t.Helper()
	handler := iceberg.NewRowIngestHandler(grpc.WithTransportCredentials(insecure.NewCredentials()))
	sender := &completedSender{}
	address := pb.NewServerAddressWithGrpcPort(fmt.Sprintf("127.0.0.1:%d", filerPort), filerGrpcPort)
	err := handler.Execute(ctx, &plugin_pb.ExecuteJobRequest{Job: &plugin_pb.JobSpec{
		JobId: fmt.Sprintf("test-%d", time.Now().UnixNano()), JobType: "s3tables_row_ingest",
		Parameters: map[string]*plugin_pb.ConfigValue{
			"table_bucket":    {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: tbl.bucket}},
			"table_namespace": {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: path.Base(path.Dir(tbl.path))}},
			"table_name":      {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: path.Base(tbl.path)}},
			"filer_address":   {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: string(address)}},
		},
	}}, sender)
	sender.mu.Lock()
	defer sender.mu.Unlock()
	return sender.completed, err
}

func requireRowIngestJob(t *testing.T, filerPort, filerGrpcPort int, tbl rowsTable) *plugin_pb.JobCompleted {
	t.Helper()
	completed, err := runRowIngestJob(t, context.Background(), filerPort, filerGrpcPort, tbl)
	require.NoError(t, err)
	require.NotNil(t, completed)
	require.True(t, completed.Success, "job: %s", completed.ErrorMessage)
	return completed
}

// filerHTTPIO reads an Iceberg table's files over the filer's HTTP API: the
// table bucket's s3://<bucket>/... is <filer>/buckets/<bucket>/....
type filerHTTPIO struct{ base string }

func (f filerHTTPIO) Open(ctx context.Context, name string) (icebergio.File, error) {
	rel, ok := strings.CutPrefix(name, "s3://")
	if !ok {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrInvalid}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.base+path.Join(s3tables.TablesPath, rel), nil)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: err}
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: err}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fmt.Errorf("status %d: %w", resp.StatusCode, fs.ErrNotExist)}
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: err}
	}
	return &memFile{Reader: bytes.NewReader(data), name: path.Base(name), size: int64(len(data))}, nil
}

func (filerHTTPIO) Remove(_ context.Context, name string) error {
	return &fs.PathError{Op: "remove", Path: name, Err: errors.ErrUnsupported}
}

type memFile struct {
	*bytes.Reader
	name string
	size int64
}

func (f *memFile) Close() error               { return nil }
func (f *memFile) Stat() (fs.FileInfo, error) { return f, nil }
func (f *memFile) Name() string               { return f.name }
func (f *memFile) Size() int64                { return f.size }
func (f *memFile) Mode() fs.FileMode          { return 0444 }
func (f *memFile) ModTime() time.Time         { return time.Time{} }
func (f *memFile) IsDir() bool                { return false }
func (f *memFile) Sys() any                   { return nil }

// scanRows reads every row of tbl's current snapshot with iceberg-go's
// table scan and returns its names by id, failing on an id seen twice.
func scanRows(t *testing.T, f filerAPI, filerPort int, tbl rowsTable) map[int64]string {
	t.Helper()
	ctx := context.Background()
	entry, err := filer_pb.LookupEntry(ctx, f, &filer_pb.LookupDirectoryEntryRequest{Directory: path.Dir(tbl.path), Name: path.Base(tbl.path)})
	require.NoError(t, err)
	record, err := rowchannel.ReadRecord(entry.Entry)
	require.NoError(t, err)
	meta, err := table.ParseMetadataBytes(record.FullMetadata)
	require.NoError(t, err)
	rows := map[int64]string{}
	if meta.CurrentSnapshot() == nil {
		return rows
	}
	io := filerHTTPIO{base: fmt.Sprintf("http://127.0.0.1:%d", filerPort)}
	tb := table.New(table.Identifier{"ns", "events"}, meta, record.MetadataLocation,
		func(context.Context) (icebergio.IO, error) { return io, nil }, nil)
	arrowTable, err := tb.Scan().ToArrowTable(ctx)
	require.NoError(t, err)
	defer arrowTable.Release()
	idCol := arrowTable.Column(arrowTable.Schema().FieldIndices("id")[0]).Data()
	nameCol := arrowTable.Column(arrowTable.Schema().FieldIndices("name")[0]).Data()
	for c, chunk := range idCol.Chunks() {
		ids := chunk.(*array.Int64)
		names := nameCol.Chunk(c).(*array.String)
		for i := 0; i < ids.Len(); i++ {
			_, seen := rows[ids.Value(i)]
			require.False(t, seen, "row %d is in the table twice", ids.Value(i))
			rows[ids.Value(i)] = names.Value(i)
		}
	}
	return rows
}

func requireRows(t *testing.T, got map[int64]string, ids ...int) {
	t.Helper()
	want := map[int64]string{}
	for _, id := range ids {
		want[int64(id)] = fmt.Sprintf("row-%d", id)
	}
	require.Equal(t, want, got)
}

func ingestState(t *testing.T, f filerAPI, tbl rowsTable) s3tables.IngestState {
	t.Helper()
	entry, err := filer_pb.LookupEntry(context.Background(), f, &filer_pb.LookupDirectoryEntryRequest{Directory: path.Dir(tbl.path), Name: path.Base(tbl.path)})
	require.NoError(t, err)
	record, err := rowchannel.ReadRecord(entry.Entry)
	require.NoError(t, err)
	return record.Ingest
}

func batchFiles(t *testing.T, f filerAPI, ch rowchannel.Table) []string {
	t.Helper()
	var names []string
	err := filer_pb.ReadDirAllEntries(context.Background(), f, util.FullPath(ch.Root()+"/batches"), "", func(entry *filer_pb.Entry, isLast bool) error {
		names = append(names, entry.Name)
		return nil
	})
	if errors.Is(err, filer_pb.ErrNotFound) {
		err = nil
	}
	require.NoError(t, err)
	return names
}

// The row-ingest job commits the JSON and Avro rows admitted to a table: an
// Iceberg scan of the table returns every row once, GetChannel counts no
// buffered rows, and the committed batches are gone from the ingest root.
func TestRowIngestionCommit(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	f := dialFiler(t, sharedCluster.filerGrpcPort)
	tbl := createIcebergRowsTable(t, client, "rows-commit")
	ch := enableRows(t, f, tbl, rowchannel.Limits{RingCapacity: 4})

	result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(1, 2, 3))
	requireAccepted(t, result, err, 3)
	result, err = client.PutRows(tbl.arn, "", "AVRO", avroRows(t, 4, 5))
	requireAccepted(t, result, err, 2)
	for id := 6; id <= 9; id++ {
		result, err = client.PutRows(tbl.arn, "", "JSON", jsonRows(id))
		requireAccepted(t, result, err, 1)
	}
	result, err = client.GetChannel(tbl.arn, "")
	requireBuffered(t, result, err, 9)

	completed := requireRowIngestJob(t, sharedCluster.filerPort, sharedCluster.filerGrpcPort, tbl)
	assert.Equal(t, int64(9), completed.Result.OutputValues["rows_committed"].GetInt64Value())
	requireRows(t, scanRows(t, f, sharedCluster.filerPort, tbl), 1, 2, 3, 4, 5, 6, 7, 8, 9)
	result, err = client.GetChannel(tbl.arn, "")
	requireBuffered(t, result, err, 0)
	ingest := ingestState(t, f, tbl)
	assert.Equal(t, uint64(6), ingest.Watermark.Sequence)
	assert.Equal(t, uint64(9), ingest.Watermark.Rows)
	assert.Empty(t, batchFiles(t, f, ch))

	// again with nothing pending: no new commit
	completed = requireRowIngestJob(t, sharedCluster.filerPort, sharedCluster.filerGrpcPort, tbl)
	assert.Equal(t, int64(0), completed.Result.OutputValues["rows_committed"].GetInt64Value())

	result, err = client.PutRows(tbl.arn, "", "JSON", jsonRows(10, 11))
	requireAccepted(t, result, err, 2)
	requireRowIngestJob(t, sharedCluster.filerPort, sharedCluster.filerGrpcPort, tbl)
	requireRows(t, scanRows(t, f, sharedCluster.filerPort, tbl), 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11)
	result, err = client.GetChannel(tbl.arn, "")
	requireBuffered(t, result, err, 0)
}

// A TTL rule on the table's warehouse path fails the commit and keeps the
// rows pending; once the rule is gone the job commits them.
func TestRowIngestionCommitTTLRule(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	f := dialFiler(t, sharedCluster.filerGrpcPort)
	tbl := createIcebergRowsTable(t, client, "rows-commit-ttl")
	ch := enableRows(t, f, tbl, rowchannel.Limits{})
	result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(1, 2))
	requireAccepted(t, result, err, 2)

	restore := withIngestTTL(t, f, tbl.warehouse+"/", tbl.warehouse+"/data/probe")
	completed, err := runRowIngestJob(t, context.Background(), sharedCluster.filerPort, sharedCluster.filerGrpcPort, tbl)
	require.NoError(t, err)
	require.False(t, completed.Success, "a commit under a TTL rule succeeded")
	assert.Contains(t, completed.ErrorMessage, filer_pb.ErrTtlNotAllowed.Error())
	result, err = client.GetChannel(tbl.arn, "")
	requireBuffered(t, result, err, 2)
	assert.Equal(t, uint64(0), ingestState(t, f, tbl).Watermark.Sequence)
	assert.Len(t, batchFiles(t, f, ch), 1)
	restore()

	requireRowIngestJob(t, sharedCluster.filerPort, sharedCluster.filerGrpcPort, tbl)
	requireRows(t, scanRows(t, f, sharedCluster.filerPort, tbl), 1, 2)
	result, err = client.GetChannel(tbl.arn, "")
	requireBuffered(t, result, err, 0)
}

// Killing weed mini while the job commits, once it has written a data file
// and again once its commit has landed and the trim runs, then starting it
// again, commits every admitted row exactly once. Batches a commit left
// untrimmed are proposed and deleted with no new put.
func TestRowIngestionCommitSurvivesRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	for _, kill := range []struct {
		name string
		at   func(f filerAPI, tbl rowsTable) bool
	}{
		{"after the first data file", func(f filerAPI, tbl rowsTable) bool {
			resp, err := f.ListEntries(context.Background(), &filer_pb.ListEntriesRequest{Directory: tbl.warehouse + "/data", Limit: 1})
			if err != nil {
				return false
			}
			_, err = resp.Recv()
			return err == nil
		}},
		{"after the commit", func(f filerAPI, tbl rowsTable) bool {
			entry, err := filer_pb.LookupEntry(context.Background(), f, &filer_pb.LookupDirectoryEntryRequest{Directory: path.Dir(tbl.path), Name: path.Base(tbl.path)})
			if err != nil {
				return false
			}
			record, err := rowchannel.ReadRecord(entry.Entry)
			return err == nil && record.Ingest.Watermark.Sequence > 0
		}},
	} {
		t.Run(kill.name, func(t *testing.T) {
			mini := startMiniProcess(t)
			client := NewS3TablesClient(mini.s3Endpoint(), testRegion, testAccessKey, testSecretKey)
			client.client.Timeout = 10 * time.Second
			tbl := createIcebergRowsTable(t, client, "rows-commit-restart")
			ch := enableRows(t, dialFiler(t, mini.ports.filerGrpc), tbl, rowchannel.Limits{RingCapacity: 16})

			var ids []int
			for put := 0; put < 60; put++ {
				batch := make([]int, 50)
				for i := range batch {
					batch[i] = put*50 + i + 1
				}
				result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(batch...))
				requireAccepted(t, result, err, int64(len(batch)))
				ids = append(ids, batch...)
			}

			f := dialFiler(t, mini.ports.filerGrpc)
			done := make(chan struct{})
			go func() {
				defer close(done)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				runRowIngestJob(t, ctx, mini.ports.filer, mini.ports.filerGrpc, tbl)
			}()
			require.Eventually(t, func() bool {
				select {
				case <-done:
					return true
				default:
				}
				return kill.at(f, tbl)
			}, 60*time.Second, 2*time.Millisecond, "the job did not reach the kill point")
			mini.kill()
			<-done

			mini.start(t)
			f = dialFiler(t, mini.ports.filerGrpc)
			watermark := ingestStateEventually(t, f, tbl).Watermark.Sequence
			left := len(batchFiles(t, f, ch))
			t.Logf("after the restart the watermark is at %d with %d batch files left", watermark, left)
			if watermark == 60 && left > 0 {
				// nothing new is pending, yet the committed batches are due
				require.Eventually(t, func() bool {
					return rowIngestProposed(t, mini.ports.filer, mini.ports.filerGrpc, tbl)
				}, 30*time.Second, time.Second, "detection did not propose a table with untrimmed batches")
			}
			require.Eventually(t, func() bool {
				completed, err := runRowIngestJob(t, context.Background(), mini.ports.filer, mini.ports.filerGrpc, tbl)
				return err == nil && completed != nil && completed.Success
			}, 60*time.Second, time.Second, "the job did not commit after the restart")

			requireRows(t, scanRows(t, f, mini.ports.filer, tbl), ids...)
			ingest := ingestState(t, f, tbl)
			assert.Equal(t, uint64(60), ingest.Watermark.Sequence)
			assert.Equal(t, uint64(len(ids)), ingest.Watermark.Rows)
			assert.Empty(t, batchFiles(t, f, ch))
			result, err := client.GetChannel(tbl.arn, "")
			requireBuffered(t, result, err, 0)
		})
	}
}

// rowIngestProposed runs the job's detection against the filer and reports
// whether it proposes tbl.
func rowIngestProposed(t *testing.T, filerPort, filerGrpcPort int, tbl rowsTable) bool {
	t.Helper()
	sender := &detectionSender{}
	address := pb.NewServerAddressWithGrpcPort(fmt.Sprintf("127.0.0.1:%d", filerPort), filerGrpcPort)
	err := iceberg.NewRowIngestHandler(grpc.WithTransportCredentials(insecure.NewCredentials())).Detect(context.Background(), &plugin_pb.RunDetectionRequest{
		JobType:        "s3tables_row_ingest",
		ClusterContext: &plugin_pb.ClusterContext{FilerAddresses: []string{string(address)}},
	}, sender)
	if err != nil {
		t.Logf("detect: %v", err)
		return false
	}
	for _, proposal := range sender.proposals {
		if proposal.Parameters["table_bucket"].GetStringValue() == tbl.bucket {
			t.Logf("proposed: %s", proposal.Summary)
			return true
		}
	}
	return false
}

type detectionSender struct {
	proposals []*plugin_pb.JobProposal
}

func (s *detectionSender) SendProposals(p *plugin_pb.DetectionProposals) error {
	s.proposals = append(s.proposals, p.Proposals...)
	return nil
}
func (s *detectionSender) SendComplete(*plugin_pb.DetectionComplete) error { return nil }
func (s *detectionSender) SendActivity(*plugin_pb.ActivityEvent) error     { return nil }

func ingestStateEventually(t *testing.T, f filerAPI, tbl rowsTable) s3tables.IngestState {
	t.Helper()
	var state s3tables.IngestState
	require.Eventually(t, func() bool {
		entry, err := filer_pb.LookupEntry(context.Background(), f, &filer_pb.LookupDirectoryEntryRequest{Directory: path.Dir(tbl.path), Name: path.Base(tbl.path)})
		if err != nil {
			return false
		}
		record, err := rowchannel.ReadRecord(entry.Entry)
		if err != nil {
			return false
		}
		state = record.Ingest
		return true
	}, 30*time.Second, 200*time.Millisecond)
	return state
}
