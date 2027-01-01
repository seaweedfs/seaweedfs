package s3tables

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
)

// filerAPI is a direct gRPC client of a cluster's filer.
type filerAPI struct {
	filer_pb.SeaweedFilerClient
}

func (f filerAPI) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(f.SeaweedFilerClient)
}
func (filerAPI) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (filerAPI) GetDataCenter() string                          { return "" }

func dialFiler(t *testing.T, grpcPort int) filerAPI {
	t.Helper()
	conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", grpcPort), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return filerAPI{filer_pb.NewSeaweedFilerClient(conn)}
}

// rowsTable is an Iceberg v2 table created for row ingestion: id is a
// required long and name an optional string. path is its catalog record, and
// warehouse the directory the catalog assigned to its files.
type rowsTable struct {
	bucket    string
	arn       string
	path      string
	warehouse string
}

func rowsSchema() *iceberg.Schema {
	return iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
	)
}

func createIcebergRowsTable(t *testing.T, client *S3TablesClient, prefix string) rowsTable {
	t.Helper()
	bucket, err := client.CreateTableBucket(prefix+"-"+randomString(8), nil)
	require.NoError(t, err)
	name := bucket.ARN[strings.LastIndex(bucket.ARN, "/")+1:]
	_, err = client.CreateNamespace(bucket.ARN, []string{"ns"})
	require.NoError(t, err)
	created, err := client.CreateTable(bucket.ARN, []string{"ns"}, "events", "ICEBERG", &s3tables.TableMetadata{FullMetadata: rowsTableMetadata(t, name)}, nil)
	require.NoError(t, err)
	location, err := client.GetTableMetadataLocation(bucket.ARN, "ns", "events")
	require.NoError(t, err)
	return rowsTable{bucket: name, arn: created.TableARN, path: path.Join(s3tables.TablesPath, name, "ns", "events"),
		warehouse: path.Join(s3tables.TablesPath, strings.TrimPrefix(location.WarehouseLocation, "s3://"))}
}

// rowsTableMetadata is the Iceberg metadata of table ns/events in bucket.
func rowsTableMetadata(t *testing.T, bucket string) []byte {
	t.Helper()
	meta, err := table.NewMetadata(rowsSchema(), iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://"+bucket+"/ns/events", iceberg.Properties{"format-version": "2"})
	require.NoError(t, err)
	full, err := json.Marshal(meta)
	require.NoError(t, err)
	return full
}

// enableRows enables ingestion on tbl. The filers' lock-named writes wait for
// the master's lock ring and filer list after startup.
func enableRows(t *testing.T, f filerAPI, tbl rowsTable, limits rowchannel.Limits) rowchannel.Table {
	t.Helper()
	var err error
	var ch rowchannel.Table
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		ch, err = rowchannel.Enable(context.Background(), f, tbl.path, rowchannel.EnableOptions{
			Limits:         limits,
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		})
		if err == nil || !errors.Is(err, filer_pb.ErrStoreNotShared) && !filer_pb.IsLockUnsettled(err) {
			break
		}
	}
	require.NoError(t, err, "enable row ingestion on %s", tbl.path)
	return ch
}

func jsonRows(ids ...int) []byte {
	var b strings.Builder
	for _, id := range ids {
		fmt.Fprintf(&b, "{\"id\":%d,\"name\":\"row-%d\"}\n", id, id)
	}
	return []byte(b.String())
}

func avroRows(t *testing.T, ids ...int) []byte {
	t.Helper()
	const schema = `{"type":"record","name":"r","fields":[{"name":"id","type":"long"},{"name":"name","type":["null","string"]}]}`
	s, err := avro.Parse(schema)
	require.NoError(t, err)
	var buf bytes.Buffer
	w, err := ocf.NewWriter(&buf, s, ocf.WithSchema(schema), ocf.WithCodec(ocf.DeflateCodec(6)))
	require.NoError(t, err)
	for _, id := range ids {
		require.NoError(t, w.Encode(map[string]any{"id": int64(id), "name": "row-" + strconv.Itoa(id)}))
	}
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func requireAccepted(t *testing.T, result *rowsResult, err error, rows int64) {
	t.Helper()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, result.status, "body %s", result.body)
	var put s3tables.PutRowsResponse
	require.NoError(t, json.Unmarshal(result.body, &put))
	require.Equal(t, rows, put.AcceptedRows)
}

func requireBuffered(t *testing.T, result *rowsResult, err error, rows int64) {
	t.Helper()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, result.status, "body %s", result.body)
	var channel s3tables.GetChannelResponse
	require.NoError(t, json.Unmarshal(result.body, &channel))
	assert.Equal(t, "active", channel.State)
	assert.Equal(t, rows, channel.ApproximateNumberOfBufferedRows)
}

// admittedIDs reads every published batch of the channel and returns the
// ids it holds, in sequence order.
func admittedIDs(t *testing.T, f filerAPI, ch rowchannel.Table) ([]int64, *rowchannel.State) {
	t.Helper()
	in := rowchannel.NewIngester(f)
	refs, state, err := in.Refs(context.Background(), ch, 0)
	require.NoError(t, err)
	var ids []int64
	for _, ref := range refs {
		_, rec, err := in.ReadBatch(context.Background(), ch, ref)
		require.NoError(t, err, "batch %d", ref.Sequence)
		col := rec.Column(0)
		for i := 0; i < col.Len(); i++ {
			ids = append(ids, col.(interface{ Value(int) int64 }).Value(i))
		}
		rec.Release()
	}
	return ids, state
}

// withIngestTTL adds a filer.conf rule giving paths under prefix a TTL,
// waits until a volume assignment under probe is refused for it, and
// returns the function that restores the previous configuration.
func withIngestTTL(t *testing.T, f filerAPI, prefix, probe string) (restore func()) {
	t.Helper()
	ctx := context.Background()
	previous, err := filer.ReadInsideFiler(ctx, f, filer.DirectoryEtcSeaweedFS, filer.FilerConfName)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		require.NoError(t, err)
	}
	conf := filer.NewFilerConf()
	if len(previous) > 0 {
		require.NoError(t, conf.LoadFromBytes(previous))
	}
	require.NoError(t, conf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: prefix, Ttl: "1h"}))
	var buf bytes.Buffer
	require.NoError(t, conf.ToText(&buf))
	require.NoError(t, filer.SaveInsideFiler(ctx, f, filer.DirectoryEtcSeaweedFS, filer.FilerConfName, buf.Bytes()))
	awaitTTL(t, f, probe, true)
	return func() {
		content := previous
		if len(content) == 0 {
			content = []byte(`{"version":2,"locations":[]}`)
		}
		require.NoError(t, filer.SaveInsideFiler(ctx, f, filer.DirectoryEtcSeaweedFS, filer.FilerConfName, content))
		awaitTTL(t, f, probe, false)
	}
}

func awaitTTL(t *testing.T, f filerAPI, probe string, refused bool) {
	t.Helper()
	require.Eventually(t, func() bool {
		resp, err := f.AssignVolume(context.Background(), &filer_pb.AssignVolumeRequest{Count: 1, Path: probe, RequireNoTtl: true})
		return err == nil && (resp.ErrorCode == filer_pb.FilerError_TTL_NOT_ALLOWED) == refused
	}, 15*time.Second, 200*time.Millisecond, "TTL under %s refused=%v not in effect", probe, refused)
}

// A table with ingestion enabled admits JSON and Avro puts. The reply counts
// each whole batch, GetChannel reports the rows admitted and not committed,
// and the channel entry and batches in the private ingest root hold every
// acknowledged row, in the table bucket's collection.
func TestRowIngestionAdmission(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	f := dialFiler(t, sharedCluster.filerGrpcPort)
	tbl := createIcebergRowsTable(t, client, "rows-admit")

	result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(1))
	requireRowsError(t, result, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")

	ch := enableRows(t, f, tbl, rowchannel.Limits{})
	result, err = client.GetChannel(tbl.arn, "")
	requireRowsError(t, result, err, http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")

	result, err = client.PutRows(tbl.arn, "", "JSON", jsonRows(1, 2, 3))
	requireAccepted(t, result, err, 3)
	result, err = client.PutRows(tbl.arn, "default", "AVRO", avroRows(t, 4, 5))
	requireAccepted(t, result, err, 2)
	result, err = client.GetChannel(tbl.arn, "")
	requireBuffered(t, result, err, 5)

	result, err = client.PutRows(tbl.arn, "", "JSON", []byte("{\"id\":6}\n{\"id\":\"seven\"}\n"))
	requireRowsError(t, result, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "row 2")
	result, err = client.GetChannel(tbl.arn, "")
	requireBuffered(t, result, err, 5)

	ids, state := admittedIDs(t, f, ch)
	assert.Equal(t, []int64{1, 2, 3, 4, 5}, ids)
	assert.Equal(t, rowchannel.Head{Sequence: 2, Rows: 5, Bytes: state.Head.Bytes}, state.Head)
	assert.Equal(t, tbl.bucket, state.Collection)
	assert.NotEmpty(t, state.Replication)

	ctx := context.Background()
	channelEntry, err := filer_pb.LookupEntry(ctx, f, &filer_pb.LookupDirectoryEntryRequest{Directory: ch.Root(), Name: "channel"})
	require.NoError(t, err)
	assert.Equal(t, ch.LockName(), string(channelEntry.Entry.Extended[filer_pb.ExtLockRequiredKey]))
	tableEntry, err := filer_pb.LookupEntry(ctx, f, &filer_pb.LookupDirectoryEntryRequest{Directory: path.Dir(tbl.path), Name: path.Base(tbl.path)})
	require.NoError(t, err)
	assert.Equal(t, ch.LockName(), s3tables.TableLockName(tableEntry.Entry))
	assert.Eventually(t, func() bool {
		collections, err := f.CollectionList(ctx, &filer_pb.CollectionListRequest{IncludeNormalVolumes: true})
		if err != nil {
			return false
		}
		for _, c := range collections.Collections {
			if c.Name == tbl.bucket {
				return true
			}
		}
		return false
	}, 10*time.Second, 200*time.Millisecond, "batches are stored in the table bucket's collection")

	// A channel write that does not name the table lock is refused.
	resp, err := f.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: ch.Root(), Entry: channelEntry.Entry})
	require.NoError(t, err)
	assert.Equal(t, filer_pb.FilerError_LOCK_NOT_HELD, resp.ErrorCode, resp.Error)
}

// A TTL rule on the ingest root fails a put before it is acknowledged, and
// refuses to enable ingestion under it.
func TestRowIngestionTTLRule(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	f := dialFiler(t, sharedCluster.filerGrpcPort)
	tbl := createIcebergRowsTable(t, client, "rows-ttl")
	ch := enableRows(t, f, tbl, rowchannel.Limits{})

	restore := withIngestTTL(t, f, ch.Root()+"/batches/", ch.Root()+"/batches/probe")
	result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(1))
	requireRowsError(t, result, err, http.StatusInternalServerError, s3tables.ErrCodeInternalServerErrorException, "")
	result, err = client.GetChannel(tbl.arn, "")
	requireRowsError(t, result, err, http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")
	restore()

	result, err = client.PutRows(tbl.arn, "", "JSON", jsonRows(1))
	requireAccepted(t, result, err, 1)
	ids, _ := admittedIDs(t, f, ch)
	assert.Equal(t, []int64{1}, ids)

	other := createIcebergRowsTable(t, client, "rows-ttl-enable")
	restore = withIngestTTL(t, f, rowchannel.IngestRoot+"/", rowchannel.IngestRoot+"/probe")
	defer restore()
	_, err = rowchannel.Enable(context.Background(), f, other.path, rowchannel.EnableOptions{GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials())})
	require.ErrorIs(t, err, filer_pb.ErrTtlNotAllowed)
	entry, err := filer_pb.LookupEntry(context.Background(), f, &filer_pb.LookupDirectoryEntryRequest{Directory: path.Dir(other.path), Name: path.Base(other.path)})
	require.NoError(t, err)
	assert.Empty(t, s3tables.TableLockName(entry.Entry), "a refused enable leaves the table unmarked")
}

// A ring that cannot be paged fills and throttles puts with
// TooManyRequestsException; once paging works the channel admits again and
// keeps admitting past its capacity.
func TestRowIngestionTinyRing(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	f := dialFiler(t, sharedCluster.filerGrpcPort)
	tbl := createIcebergRowsTable(t, client, "rows-ring")
	ch := enableRows(t, f, tbl, rowchannel.Limits{RingCapacity: 2})

	restore := withIngestTTL(t, f, ch.Root()+"/pages/", ch.Root()+"/pages/probe")
	result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(1))
	requireAccepted(t, result, err, 1)
	result, err = client.PutRows(tbl.arn, "", "JSON", jsonRows(2))
	requireAccepted(t, result, err, 1)
	result, err = client.PutRows(tbl.arn, "", "JSON", jsonRows(3))
	requireRowsError(t, result, err, http.StatusTooManyRequests, s3tables.ErrCodeTooManyRequestsException, "full")
	result, err = client.GetChannel(tbl.arn, "")
	requireBuffered(t, result, err, 2)

	restore()
	// The next throttled put pages the ring before it answers.
	id := 3
	require.Eventually(t, func() bool {
		result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(id))
		return err == nil && result.status == http.StatusOK
	}, 10*time.Second, 100*time.Millisecond)
	for id = 4; id <= 12; id++ {
		result, err = client.PutRows(tbl.arn, "", "JSON", jsonRows(id))
		requireAccepted(t, result, err, 1)
	}
	ids, state := admittedIDs(t, f, ch)
	assert.Equal(t, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}, ids)
	assert.Greater(t, state.PagedThrough, uint64(0))
	assert.LessOrEqual(t, len(state.Ring), 2)
	result, err = client.GetChannel(tbl.arn, "")
	requireBuffered(t, result, err, 12)
}

// With ingestion enabled a put still needs all four table grants and
// GetChannel its own.
func TestRowIngestionPermissionsEnabled(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	configPath := filepath.Join(t.TempDir(), "s3.json")
	putActions := `"s3tables:GetTableData", "s3tables:PutTableData", "s3tables:GetTableMetadataLocation", "s3tables:UpdateTableMetadataLocation"`
	config := fmt.Sprintf(`{
  "identities": [
    {"name": "admin", "credentials": [{"accessKey": "%s", "secretKey": "%s"}], "actions": ["Admin", "Read", "Write", "List", "Tagging"]},
    {"name": "writer", "credentials": [{"accessKey": "writer", "secretKey": "writer-secret"}], "actions": [%s]},
    {"name": "watcher", "credentials": [{"accessKey": "watcher", "secretKey": "watcher-secret"}], "actions": ["s3tables:GetChannel"]},
    {"name": "partial", "credentials": [{"accessKey": "partial", "secretKey": "partial-secret"}],
     "actions": ["s3tables:GetTableData", "s3tables:PutTableData", "s3tables:GetTableMetadataLocation", "s3tables:GetChannel"]}
  ]
}`, testAccessKey, testSecretKey, putActions)
	require.NoError(t, os.WriteFile(configPath, []byte(config), 0644))
	cluster, err := startMiniClusterWithExtraArgs(t, []string{"-s3.config=" + configPath})
	require.NoError(t, err)
	defer cluster.Stop()

	admin := NewS3TablesClient(cluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	writer := NewS3TablesClient(cluster.s3Endpoint, testRegion, "writer", "writer-secret")
	watcher := NewS3TablesClient(cluster.s3Endpoint, testRegion, "watcher", "watcher-secret")
	partial := NewS3TablesClient(cluster.s3Endpoint, testRegion, "partial", "partial-secret")
	f := dialFiler(t, cluster.filerGrpcPort)
	tbl := createIcebergRowsTable(t, admin, "rows-perm-on")
	enableRows(t, f, tbl, rowchannel.Limits{})

	result, err := writer.PutRows(tbl.arn, "", "JSON", jsonRows(1, 2))
	requireAccepted(t, result, err, 2)
	result, err = writer.GetChannel(tbl.arn, "")
	requireRowsError(t, result, err, http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform GetChannel on this table")
	result, err = watcher.GetChannel(tbl.arn, "")
	requireBuffered(t, result, err, 2)
	result, err = watcher.PutRows(tbl.arn, "", "JSON", jsonRows(3))
	requireRowsError(t, result, err, http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform PutRows on this table")
	result, err = partial.PutRows(tbl.arn, "", "JSON", jsonRows(3))
	requireRowsError(t, result, err, http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform PutRows on this table")
	result, err = partial.GetChannel(tbl.arn, "")
	requireBuffered(t, result, err, 2)
}

// An unmodified boto3 client puts rows and reads the channel. It runs when
// ROWS_BOTO3_PYTHON names a Python interpreter with boto3.
func TestRowIngestionBoto3(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	python := os.Getenv("ROWS_BOTO3_PYTHON")
	if python == "" {
		t.Skip("ROWS_BOTO3_PYTHON is not set")
	}
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	tbl := createIcebergRowsTable(t, client, "rows-boto3")
	enableRows(t, dialFiler(t, sharedCluster.filerGrpcPort), tbl, rowchannel.Limits{})

	script := filepath.Join(packageDir, "testdata", "rows_boto3.py")
	out, err := exec.Command(python, "-I", script, sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey, tbl.arn).CombinedOutput()
	require.NoError(t, err, "%s", out)
	var got struct {
		AcceptedRows int64  `json:"acceptedRows"`
		State        string `json:"state"`
		Buffered     int64  `json:"buffered"`
	}
	require.NoError(t, json.Unmarshal(bytes.TrimSpace(out[bytes.LastIndexByte(bytes.TrimSpace(out), '\n')+1:]), &got), "%s", out)
	assert.Equal(t, int64(2), got.AcceptedRows)
	assert.Equal(t, "active", got.State)
	assert.Equal(t, int64(2), got.Buffered)
}
