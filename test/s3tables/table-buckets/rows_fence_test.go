package s3tables

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
)

// weedShell runs commands in weed shell against mini and returns what it
// printed; weed shell exits with an error when a command fails.
func (m *miniProcess) weedShell(t *testing.T, commands ...string) (string, error) {
	t.Helper()
	cmd := exec.Command(m.bin, "shell",
		fmt.Sprintf("-master=127.0.0.1:%d.%d", m.ports.master, m.ports.masterGrpc),
		fmt.Sprintf("-filer=127.0.0.1:%d.%d", m.ports.filer, m.ports.filerGrpc))
	cmd.Dir = m.dir
	cmd.Stdin = strings.NewReader(strings.Join(append(commands, "exit"), "\n") + "\n")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (m *miniProcess) mustShell(t *testing.T, commands ...string) string {
	t.Helper()
	out, err := m.weedShell(t, commands...)
	require.NoError(t, err, "weed shell: %s", out)
	return out
}

// enableFromShell enables ingestion on tbl with s3tables.ingest.enable,
// retrying while the filers settle their lock ring after startup.
func (m *miniProcess) enableFromShell(t *testing.T, tbl rowsTable) rowchannel.Table {
	t.Helper()
	var out string
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(time.Second) {
		out, _ = m.weedShell(t, "s3tables.ingest.enable -table "+tbl.arn)
		if strings.Contains(out, "row ingestion enabled on "+tbl.path) {
			status := rowsStatus(t, dialFiler(t, m.ports.filerGrpc), tbl)
			require.True(t, status.Enabled)
			return status.Table
		}
	}
	t.Fatalf("s3tables.ingest.enable: %s", out)
	return rowchannel.Table{}
}

func rowsStatus(t *testing.T, f filerAPI, tbl rowsTable) *rowchannel.Status {
	t.Helper()
	status, err := rowchannel.ReadStatus(context.Background(), f, tbl.path)
	require.NoError(t, err)
	return status
}

// icebergCommit sends an Iceberg REST commit of tbl, signed with the test
// credentials, and returns the status and body.
func (m *miniProcess) icebergCommit(t *testing.T, tbl rowsTable, commit any) (int, []byte) {
	t.Helper()
	body, err := json.Marshal(commit)
	require.NoError(t, err)
	namespace, name := path.Base(path.Dir(tbl.path)), path.Base(tbl.path)
	url := fmt.Sprintf("http://127.0.0.1:%d/v1/%s/namespaces/%s/tables/%s", m.ports.iceberg, tbl.bucket, namespace, name)
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	hash := sha256.Sum256(body)
	req.Header.Set("X-Amz-Content-Sha256", hex.EncodeToString(hash[:]))
	require.NoError(t, v4.NewSigner().SignHTTP(context.Background(), aws.Credentials{AccessKeyID: testAccessKey, SecretAccessKey: testSecretKey},
		req, hex.EncodeToString(hash[:]), "s3", testRegion, time.Now()))
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, out
}

// addExtraColumn is the Iceberg REST commit that adds the optional string
// column extra as schema 1.
var addExtraColumn = map[string]any{
	"requirements": []any{map[string]any{"type": "assert-current-schema-id", "current-schema-id": 0}},
	"updates": []any{
		map[string]any{"action": "add-schema", "last-column-id": 3, "schema": map[string]any{
			"type": "struct", "schema-id": 1,
			"fields": []any{
				map[string]any{"id": 1, "name": "id", "type": "long", "required": true},
				map[string]any{"id": 2, "name": "name", "type": "string", "required": false},
				map[string]any{"id": 3, "name": "extra", "type": "string", "required": false},
			},
		}},
		map[string]any{"action": "set-current-schema", "schema-id": -1},
	},
}

// producer puts rows of consecutive ids, a few per put, retrying a put the
// channel turned away with 503 while a fence held it closed. It records
// every id a 200 acknowledged.
type producer struct {
	mu       sync.Mutex
	acked    []int
	refusals int
}

func (p *producer) run(t *testing.T, client *S3TablesClient, tbl rowsTable, first, puts, per int, stop <-chan struct{}) {
	id := first
	for put := 0; put < puts; put++ {
		select {
		case <-stop:
			return
		default:
		}
		ids := make([]int, per)
		for i := range ids {
			ids[i] = id
			id++
		}
		for {
			result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(ids...))
			if !assert.NoError(t, err) {
				return
			}
			if result.status == http.StatusOK {
				p.mu.Lock()
				p.acked = append(p.acked, ids...)
				p.mu.Unlock()
				break
			}
			if !assert.Equal(t, http.StatusServiceUnavailable, result.status, "put: %s", result.body) {
				return
			}
			assert.Equal(t, s3tables.ErrCodeServiceUnavailableException, result.err.Type)
			p.mu.Lock()
			p.refusals++
			p.mu.Unlock()
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
}

func (p *producer) ids() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]int(nil), p.acked...)
}

// drain runs the row-ingest job until GetChannel reports nothing buffered.
func (m *miniProcess) drain(t *testing.T, client *S3TablesClient, tbl rowsTable) {
	t.Helper()
	require.Eventually(t, func() bool {
		completed, err := runRowIngestJob(t, context.Background(), m.ports.filer, m.ports.filerGrpc, tbl)
		if err != nil || completed == nil || !completed.Success {
			return false
		}
		result, err := client.GetChannel(tbl.arn, "")
		if err != nil || result.status != http.StatusOK {
			return false
		}
		var channel s3tables.GetChannelResponse
		return json.Unmarshal(result.body, &channel) == nil && channel.ApproximateNumberOfBufferedRows == 0
	}, 60*time.Second, 200*time.Millisecond, "the worker did not drain the channel")
}

// Ingestion enabled from weed shell, puts streaming in, the worker running
// and an Iceberg REST schema change landing concurrently: every
// acknowledged row is in the table exactly once, the change waited for the
// rows admitted before it, and puts after it take the new column.
func TestRowIngestionRESTCommitDuringIngestion(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	mini := startMiniProcess(t)
	client := NewS3TablesClient(mini.s3Endpoint(), testRegion, testAccessKey, testSecretKey)
	f := dialFiler(t, mini.ports.filerGrpc)
	tbl := createIcebergRowsTable(t, client, "rows-fence")
	mini.enableFromShell(t, tbl)
	assert.Contains(t, mini.mustShell(t, "s3tables.ingest.status -table "+tbl.bucket+"/ns/events"), "enabled: true")

	stop := make(chan struct{})
	var workers, producers sync.WaitGroup
	stopped := sync.OnceFunc(func() { close(stop) })
	// before mini stops
	t.Cleanup(func() {
		stopped()
		producers.Wait()
		workers.Wait()
	})
	workers.Add(1)
	go func() {
		defer workers.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			runRowIngestJob(t, context.Background(), mini.ports.filer, mini.ports.filerGrpc, tbl)
			time.Sleep(100 * time.Millisecond)
		}
	}()
	p := &producer{}
	producers.Add(1)
	go func() {
		defer producers.Done()
		p.run(t, client, tbl, 1, 60, 5, stop)
	}()

	require.Eventually(t, func() bool { return len(p.ids()) >= 50 }, 30*time.Second, 50*time.Millisecond)
	var status, conflicts int
	var body []byte
	for ; conflicts < 30; conflicts++ {
		if status, body = mini.icebergCommit(t, tbl, addExtraColumn); status == http.StatusOK {
			break
		}
		require.Equal(t, http.StatusConflict, status, "commit: %s", body)
		time.Sleep(200 * time.Millisecond)
	}
	require.Equal(t, http.StatusOK, status, "commit: %s", body)
	ingest := ingestState(t, f, tbl)
	assert.Equal(t, s3tables.FenceOpen, ingest.Fence.State)
	assert.Positive(t, ingest.Fence.Epoch)

	producers.Wait()
	result, err := client.PutRows(tbl.arn, "", "JSON", []byte("{\"id\":100000,\"name\":\"row-100000\",\"extra\":\"x\"}\n"))
	requireAccepted(t, result, err, 1)
	stopped()
	workers.Wait()
	mini.drain(t, client, tbl)

	want := append(p.ids(), 100000)
	t.Logf("%d rows acknowledged, %d puts turned away while the fence was closed, %d commits refused with rows pending", len(want), p.refusals, conflicts)
	requireRows(t, scanRows(t, f, mini.ports.filer, tbl), want...)
	assert.Equal(t, uint64(len(want)), ingestState(t, f, tbl).Watermark.Rows)
}

// A rename during ingestion keeps the table's lock and channel: rows put
// under the old name commit under the new one.
func TestRowIngestionRename(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	f := dialFiler(t, sharedCluster.filerGrpcPort)
	tbl := createIcebergRowsTable(t, client, "rows-rename")
	ch := enableRows(t, f, tbl, rowchannel.Limits{})
	result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(1, 2))
	requireAccepted(t, result, err, 2)

	bucketARN := tbl.arn[:strings.Index(tbl.arn, "/table/")]
	// rows pending: the rename waits for the worker
	done := make(chan struct{})
	go func() {
		defer close(done)
		time.Sleep(300 * time.Millisecond)
		runRowIngestJob(t, context.Background(), sharedCluster.filerPort, sharedCluster.filerGrpcPort, tbl)
	}()
	require.NoError(t, client.RenameTable(bucketARN, []string{"ns"}, "events", "ns", "renamed", ""))
	<-done
	renamed := rowsTable{bucket: tbl.bucket, arn: bucketARN + "/table/ns/renamed", path: path.Join(path.Dir(tbl.path), "renamed"), warehouse: tbl.warehouse}
	status := rowsStatus(t, f, renamed)
	assert.True(t, status.Enabled)
	assert.Equal(t, ch, status.Table, "the rename keeps the incarnation, lock and channel")
	assert.Equal(t, s3tables.FenceOpen, status.Ingest.Fence.State)

	result, err = client.PutRows(renamed.arn, "", "JSON", jsonRows(3))
	requireAccepted(t, result, err, 1)
	completed := requireRowIngestJob(t, sharedCluster.filerPort, sharedCluster.filerGrpcPort, renamed)
	assert.Equal(t, int64(1), completed.Result.OutputValues["rows_committed"].GetInt64Value())
	requireRows(t, scanRows(t, f, sharedCluster.filerPort, renamed), 1, 2, 3)
	result, err = client.GetChannel(renamed.arn, "")
	requireBuffered(t, result, err, 0)
}

// Deleting a table with rows pending discards its channel and ingest root;
// the table created again under the name starts without ingestion, and once
// enabled is a new incarnation whose rows are the only ones it holds.
func TestRowIngestionDeleteAndRecreate(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	f := dialFiler(t, sharedCluster.filerGrpcPort)
	tbl := createIcebergRowsTable(t, client, "rows-recreate")
	old := enableRows(t, f, tbl, rowchannel.Limits{})
	result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(1, 2, 3))
	requireAccepted(t, result, err, 3)
	require.NotEmpty(t, batchFiles(t, f, old))

	bucketARN := tbl.arn[:strings.Index(tbl.arn, "/table/")]
	require.NoError(t, client.DeleteTable(bucketARN, []string{"ns"}, "events"))
	_, err = filer_pb.LookupEntry(context.Background(), f, &filer_pb.LookupDirectoryEntryRequest{Directory: path.Dir(old.Root()), Name: path.Base(old.Root())})
	assert.True(t, errors.Is(err, filer_pb.ErrNotFound), "ingest root of the deleted table: %v", err)

	meta := rowsTableMetadata(t, tbl.bucket)
	created, err := client.CreateTable(bucketARN, []string{"ns"}, "events", "ICEBERG", &s3tables.TableMetadata{FullMetadata: meta}, nil)
	require.NoError(t, err)
	require.Equal(t, tbl.arn, created.TableARN)
	result, err = client.GetChannel(tbl.arn, "")
	require.NoError(t, err)
	assert.Equal(t, http.StatusNotFound, result.status, "%s", result.body)
	result, err = client.PutRows(tbl.arn, "", "JSON", jsonRows(4))
	require.NoError(t, err)
	assert.Equal(t, http.StatusBadRequest, result.status, "%s", result.body)

	fresh := enableRows(t, f, tbl, rowchannel.Limits{})
	assert.NotEqual(t, old.Incarnation, fresh.Incarnation)
	assert.NotEqual(t, old.Root(), fresh.Root())
	result, err = client.PutRows(tbl.arn, "", "JSON", jsonRows(4, 5))
	requireAccepted(t, result, err, 2)
	requireRowIngestJob(t, sharedCluster.filerPort, sharedCluster.filerGrpcPort, tbl)
	requireRows(t, scanRows(t, f, sharedCluster.filerPort, tbl), 4, 5)
}

// weed shell's disable refuses while rows are pending, then drains and
// unmarks the table; puts are refused until it is enabled again, and the
// channel continues where it stopped.
func TestRowIngestionDisable(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	mini := startMiniProcess(t)
	client := NewS3TablesClient(mini.s3Endpoint(), testRegion, testAccessKey, testSecretKey)
	f := dialFiler(t, mini.ports.filerGrpc)
	tbl := createIcebergRowsTable(t, client, "rows-disable")
	ch := mini.enableFromShell(t, tbl)
	result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(1, 2))
	requireAccepted(t, result, err, 2)

	out, err := mini.weedShell(t, "s3tables.ingest.disable -table "+tbl.arn+" -timeout 1s")
	assert.Error(t, err)
	assert.Contains(t, out, "not committed")
	assert.True(t, rowsStatus(t, f, tbl).Enabled)
	result, err = client.PutRows(tbl.arn, "", "JSON", jsonRows(3))
	requireAccepted(t, result, err, 1)

	mini.drain(t, client, tbl)
	out = mini.mustShell(t, "s3tables.ingest.disable -table "+tbl.arn)
	require.Contains(t, out, "row ingestion disabled on "+tbl.path)
	status := rowsStatus(t, f, tbl)
	assert.False(t, status.Enabled)
	require.NotNil(t, status.Channel)
	assert.Equal(t, rowchannel.StateClosed, status.Channel.State)
	assert.Contains(t, mini.mustShell(t, "s3tables.ingest.status -table "+tbl.arn), "enabled: false")
	result, err = client.PutRows(tbl.arn, "", "JSON", jsonRows(4))
	require.NoError(t, err)
	assert.Equal(t, http.StatusBadRequest, result.status, "%s", result.body)

	assert.Equal(t, ch, mini.enableFromShell(t, tbl))
	result, err = client.PutRows(tbl.arn, "", "JSON", jsonRows(4))
	requireAccepted(t, result, err, 1)
	mini.drain(t, client, tbl)
	requireRows(t, scanRows(t, f, mini.ports.filer, tbl), 1, 2, 3, 4)
	assert.Equal(t, uint64(3), ingestState(t, f, tbl).Watermark.Sequence)
}

// A delete that removed the catalog record and stopped before discarding
// the channel left it deleting: the sweep lists and discards it, and never
// lists the channel of a live table, even while its delete runs.
func TestRowIngestionSweepsADeleteCutShort(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	ctx := context.Background()
	client := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	f := dialFiler(t, sharedCluster.filerGrpcPort)
	tbl := createIcebergRowsTable(t, client, "rows-sweep")
	ch := enableRows(t, f, tbl, rowchannel.Limits{})
	result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(1, 2))
	requireAccepted(t, result, err, 2)

	_, err = s3tables.CloseFence(ctx, f, tbl.path, s3tables.IngestState{}, "test", true, 0)
	require.NoError(t, err)
	found, err := rowchannel.DeletedChannels(ctx, f)
	require.NoError(t, err)
	assert.NotContains(t, found, ch, "the channel of a table being deleted")

	// the delete removes the record under the table lock, then stops
	lock, err := cluster.NewLockClientVia(f).NewBlockingLongLivedLockContext(ctx, ch.LockName(), "test", 0, time.Minute)
	require.NoError(t, err)
	resp, err := f.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: path.Dir(tbl.path), Name: path.Base(tbl.path), LockName: ch.LockName(), LockToken: lock.Token()})
	lock.Stop()
	require.NoError(t, err)
	require.Empty(t, resp.GetError())

	found, err = rowchannel.DeletedChannels(ctx, f)
	require.NoError(t, err)
	assert.Contains(t, found, ch)
	discarded, err := rowchannel.SweepDeleted(ctx, f, ch)
	require.NoError(t, err)
	assert.True(t, discarded)
	_, err = filer_pb.LookupEntry(ctx, f, &filer_pb.LookupDirectoryEntryRequest{Directory: path.Dir(ch.Root()), Name: path.Base(ch.Root())})
	assert.True(t, errors.Is(err, filer_pb.ErrNotFound), "ingest root after the sweep: %v", err)
}
