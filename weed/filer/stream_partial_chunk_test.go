package filer

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A volume server finds out that a chunk is damaged once it has sent most of it,
// and aborts the response. None of those bytes may reach the reader.
func TestChunkStreamReaderDropsWhatADamagedReplicaSent(t *testing.T) {
	data := bytes.Repeat([]byte("good"), 64<<10)
	live := createMockVolumeServer(map[string][]byte{"1,01": data}, 0)
	defer live.Close()
	for _, sent := range []int{len(data) / 2, len(data) - 1} {
		damaged := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Write(bytes.Repeat([]byte("x"), sent))
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}))
		defer damaged.Close()
		lookup := func(_ context.Context, fileId string) ([]string, error) {
			return []string{damaged.URL + "/" + fileId, live.URL + "/" + fileId}, nil
		}

		reader := NewChunkStreamReaderFromLookup(context.Background(), lookup, []*filer_pb.FileChunk{{FileId: "1,01", Size: uint64(len(data)), ModifiedTsNs: 1}})
		got, err := io.ReadAll(reader)
		require.NoError(t, err)
		require.True(t, bytes.Equal(data, got), "%d damaged bytes sent", sent)
	}
}
