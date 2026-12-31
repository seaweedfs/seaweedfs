package s3tables

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/test/testutil"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
)

// packageDir is read at start: the in-process cluster changes the working directory.
var packageDir, _ = os.Getwd()

// weedBinary is the weed binary WEED_BINARY names, or one built for the test.
func weedBinary(t *testing.T) string {
	t.Helper()
	if bin := os.Getenv("WEED_BINARY"); bin != "" {
		return bin
	}
	bin := filepath.Join(t.TempDir(), "weed")
	build := exec.Command("go", "build", "-o", bin, "github.com/seaweedfs/seaweedfs/weed")
	build.Dir = packageDir
	build.Stdout, build.Stderr = os.Stderr, os.Stderr
	require.NoError(t, build.Run(), "build weed")
	return bin
}

// miniProcess is weed mini run as its own process, so a test can kill it.
type miniProcess struct {
	bin   string
	dir   string
	ports miniPorts
	args  []string // beyond miniArgs
	cmd   *exec.Cmd
	log   *os.File
}

func (m *miniProcess) s3Endpoint() string {
	return fmt.Sprintf("http://127.0.0.1:%d", m.ports.s3)
}

func (m *miniProcess) start(t *testing.T) {
	t.Helper()
	m.cmd = exec.Command(m.bin, append(append([]string{"mini"}, miniArgs(m.dir, m.ports)...), m.args...)...)
	m.cmd.Dir = m.dir
	m.cmd.Env = append(os.Environ(), "AWS_ACCESS_KEY_ID="+testAccessKey, "AWS_SECRET_ACCESS_KEY="+testSecretKey)
	m.cmd.Stdout, m.cmd.Stderr = m.log, m.log
	require.NoError(t, m.cmd.Start())
	require.NoError(t, waitForS3Ready(m.s3Endpoint(), 60*time.Second), "weed mini did not start; log %s", m.log.Name())
}

func (m *miniProcess) kill() {
	if m.cmd != nil && m.cmd.Process != nil {
		m.cmd.Process.Kill()
		m.cmd.Wait()
		m.cmd = nil
	}
}

func startMiniProcess(t *testing.T, args ...string) *miniProcess {
	t.Helper()
	ports, err := testutil.AllocatePorts(9)
	require.NoError(t, err)
	adminPorts, err := testutil.AllocateMiniPorts(1)
	require.NoError(t, err)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "security.toml"), []byte("# no security\n"), 0644))
	log, err := os.Create(filepath.Join(dir, "mini.log"))
	require.NoError(t, err)
	m := &miniProcess{bin: weedBinary(t), dir: dir, args: args, log: log, ports: miniPorts{
		master: ports[0], masterGrpc: ports[1], volume: ports[2], volumeGrpc: ports[3],
		filer: ports[4], filerGrpc: ports[5], s3: ports[6], s3Grpc: ports[7], iceberg: ports[8], admin: adminPorts[0],
	}}
	t.Cleanup(func() {
		m.kill()
		log.Close()
	})
	m.start(t)
	return m
}

// disableRowIngestJob keeps the worker of weed mini from committing rows on
// its own. The admin server stores the setting, so it outlives a restart. It
// needs -admin.ui, which serves the API.
func (m *miniProcess) disableRowIngestJob(t *testing.T) {
	t.Helper()
	url := fmt.Sprintf("http://127.0.0.1:%d/api/plugin/job-types/s3tables_row_ingest/config", m.ports.admin)
	require.Eventually(t, func() bool {
		req, err := http.NewRequest(http.MethodPut, url, strings.NewReader(`{"adminRuntime":{"enabled":false}}`))
		if err != nil {
			return false
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 30*time.Second, 200*time.Millisecond, "the row ingest job was not disabled")
}

// Killing weed mini while puts stream in, then starting it again on the same
// data, loses no acknowledged row: every row of every 200 reply is in a
// published batch, read back from the channel entry, its pages and batches,
// and no row is published twice.
func TestRowIngestionSurvivesRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	mini := startMiniProcess(t, "-admin.ui=true")
	mini.disableRowIngestJob(t) // a commit would take rows out of the channel
	client := NewS3TablesClient(mini.s3Endpoint(), testRegion, testAccessKey, testSecretKey)
	client.client.Timeout = 10 * time.Second
	tbl := createIcebergRowsTable(t, client, "rows-restart")
	ch := enableRows(t, dialFiler(t, mini.ports.filerGrpc), tbl, rowchannel.Limits{RingCapacity: 8})

	const rowsPerPut = 3
	var mu sync.Mutex
	acked := map[int64]bool{}
	sent := map[int64]bool{}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for put := 1; ; put++ {
			select {
			case <-stop:
				return
			default:
			}
			ids := []int{put * 10, put*10 + 1, put*10 + 2}
			mu.Lock()
			for _, id := range ids {
				sent[int64(id)] = true
			}
			mu.Unlock()
			result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(ids...))
			if err != nil {
				return
			}
			if result.status == http.StatusOK {
				mu.Lock()
				for _, id := range ids {
					acked[int64(id)] = true
				}
				mu.Unlock()
			}
		}
	}()
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(acked) >= 30*rowsPerPut
	}, 60*time.Second, 50*time.Millisecond, "puts were not acknowledged")
	mini.kill()
	close(stop)
	<-done
	mu.Lock()
	ackedCount := len(acked)
	mu.Unlock()
	t.Logf("killed weed mini after %d acknowledged rows", ackedCount)

	mini.start(t)
	f := dialFiler(t, mini.ports.filerGrpc)
	var ids []int64
	var state *rowchannel.State
	require.Eventually(t, func() bool {
		in := rowchannel.NewIngester(f)
		_, _, err := in.Refs(context.Background(), ch, 0)
		return err == nil
	}, 30*time.Second, 200*time.Millisecond, "channel not readable after restart")
	ids, state = admittedIDs(t, f, ch)

	seen := map[int64]bool{}
	for _, id := range ids {
		require.False(t, seen[id], "row %d published twice", id)
		require.True(t, sent[id], "row %d was never sent", id)
		seen[id] = true
	}
	for id := range acked {
		require.True(t, seen[id], "acknowledged row %d lost", id)
	}
	assert.Equal(t, uint64(len(ids)), state.Head.Rows)
	assert.Greater(t, state.PagedThrough, uint64(0), "the ring was paged before the kill")

	// After the restart the channel admits again and GetChannel counts it.
	require.Eventually(t, func() bool {
		result, err := client.PutRows(tbl.arn, "", "JSON", jsonRows(1, 2))
		return err == nil && result.status == http.StatusOK
	}, 30*time.Second, 500*time.Millisecond)
	result, err := client.GetChannel(tbl.arn, "")
	requireBuffered(t, result, err, int64(len(ids)+2))
}
