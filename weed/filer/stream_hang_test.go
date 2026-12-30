package filer

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// A volume server that hangs does not hold up the read of a file while another
// one has its chunks, neither before it answers nor in the middle of a chunk.
func TestReadOfAFileWhileAVolumeServerHangs(t *testing.T) {
	data := make([]byte, 3<<20)
	rand.New(rand.NewSource(1)).Read(data)
	const chunkSize = 1 << 20
	stored := map[string][]byte{}
	var chunks []*filer_pb.FileChunk
	for i, id := range []string{"1,01", "2,02", "3,03"} {
		stored[id] = data[i*chunkSize : (i+1)*chunkSize]
		chunks = append(chunks, &filer_pb.FileChunk{FileId: id, Offset: int64(i * chunkSize), Size: chunkSize, ModifiedTsNs: 1})
	}
	live := createMockVolumeServer(stored, 0)
	defer live.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	// earlier tests of this process may have used the hedge budget up
	for range 100 {
		_, _, _, err := util_http.StreamChunk(ctx, []string{live.URL + "/1,01"}, func() string { return "" }, nil, false, false, 0, 1, 0, io.Discard.Write)
		require.NoError(t, err)
	}

	for _, sent := range []int{0, chunkSize / 2} {
		hanging := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body := stored[r.URL.Path[1:]]
			var from, to int
			if n, _ := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &from, &to); n == 2 {
				body = body[from : to+1]
			}
			if sent > 0 {
				w.Header().Set("Content-Length", strconv.Itoa(len(body)))
				w.Write(body[:sent])
				w.(http.Flusher).Flush()
			}
			<-r.Context().Done()
		}))
		defer hanging.Close()
		master := &mockMasterClientForBenchmark{urls: map[string][]string{}}
		for id := range stored {
			master.urls[id] = []string{hanging.URL + "/" + id, live.URL + "/" + id}
		}

		start := time.Now()
		write, err := PrepareStreamContentWithThrottler(ctx, master, noopJwtFunc, chunks, 1000, int64(len(data)-2000), 0)
		require.NoError(t, err)
		var got bytes.Buffer
		require.NoError(t, write(&got))
		require.True(t, bytes.Equal(data[1000:len(data)-1000], got.Bytes()), "%d bytes", got.Len())
		require.Less(t, time.Since(start), 10*time.Second)
	}
}
