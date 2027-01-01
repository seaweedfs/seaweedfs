package s3tables

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// With -filer.encryptVolumeData no data file of a table is on a volume server
// in the clear: not the ones a worker commits ingested rows to, and not the one
// compaction merges them into. The table still reads back whole.
func TestWorkerEncryptsDataFilesWhenTheFilerDoes(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	mini := startMiniProcess(t, "-filer.encryptVolumeData")
	client := NewS3TablesClient(mini.s3Endpoint(), testRegion, testAccessKey, testSecretKey)
	f := dialFiler(t, mini.ports.filerGrpc)
	tbl := createIcebergRowsTable(t, client, "worker-encrypts")
	enableRows(t, f, tbl, rowchannel.Limits{})

	// names that do not compress, so each data file is too large to be kept in the filer
	const rowsPerFile = 8000
	want := map[int64]string{}
	for range 2 {
		var rows bytes.Buffer
		for range rowsPerFile {
			name := make([]byte, 40)
			rand.Read(name)
			id := int64(len(want))
			want[id] = hex.EncodeToString(name)
			fmt.Fprintf(&rows, "{\"id\":%d,\"name\":%q}\n", id, want[id])
		}
		result, err := client.PutRows(tbl.arn, "", "JSON", rows.Bytes())
		requireAccepted(t, result, err, rowsPerFile)
		requireRowIngestJob(t, mini.ports.filer, mini.ports.filerGrpc, tbl)
	}
	requireDataFilesEncrypted(t, f, mini, tbl, 2)

	require.NoError(t, runCompactionJobAt(mini.ports.filerGrpc, tbl))
	requireDataFilesEncrypted(t, f, mini, tbl, 3)
	assert.Equal(t, want, scanRows(t, f, mini.ports.filer, tbl))
}

// requireDataFilesEncrypted reads each chunk of tbl's data files from the
// volume server itself and its key from the filer, which must open it.
func requireDataFilesEncrypted(t *testing.T, f filerAPI, mini *miniProcess, tbl rowsTable, files int) {
	t.Helper()
	found := 0
	require.NoError(t, filer_pb.ReadDirAllEntries(context.Background(), f, util.FullPath(tbl.warehouse+"/data"), "", func(entry *filer_pb.Entry, _ bool) error {
		found++
		assert.NotEmpty(t, entry.Chunks, "%s is not on a volume server", entry.Name)
		for _, chunk := range entry.Chunks {
			resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/%s", mini.ports.volume, chunk.GetFileIdString()))
			require.NoError(t, err)
			stored, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			_, err = util.Decrypt(stored, util.CipherKey(chunk.CipherKey))
			assert.NoError(t, err, "%s does not open with its key of %d bytes", entry.Name, len(chunk.CipherKey))
		}
		return nil
	}))
	assert.Equal(t, files, found)
}
