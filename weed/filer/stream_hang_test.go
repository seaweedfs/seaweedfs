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

	fillHedgeBudget(t, ctx, live.URL+"/1,01")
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

// Nor does it hold up the reader that log files are read with. That one goes on
// for good otherwise: nobody waits for it who could give up.
func TestChunkStreamReaderWhileAVolumeServerHangs(t *testing.T) {
	data := make([]byte, 1<<20)
	rand.New(rand.NewSource(1)).Read(data)
	live := createMockVolumeServer(map[string][]byte{"1,01": data}, 0)
	defer live.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	fillHedgeBudget(t, ctx, live.URL+"/1,01")

	for _, sent := range []int{0, len(data) / 2} {
		hanging := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if sent > 0 {
				w.Header().Set("Content-Length", strconv.Itoa(len(data)))
				w.Write(data[:sent])
				w.(http.Flusher).Flush()
			}
			<-r.Context().Done()
		}))
		defer hanging.Close()
		lookup := func(_ context.Context, fileId string) ([]string, error) {
			return []string{hanging.URL + "/" + fileId, live.URL + "/" + fileId}, nil
		}

		start := time.Now()
		reader := NewChunkStreamReaderFromLookup(ctx, lookup, []*filer_pb.FileChunk{{FileId: "1,01", Size: uint64(len(data)), ModifiedTsNs: 1}})
		got, err := io.ReadAll(reader)
		require.NoError(t, err)
		require.True(t, bytes.Equal(data, got), "%d bytes", len(got))
		require.Less(t, time.Since(start), 10*time.Second)
	}
}

// fillHedgeBudget: earlier tests of this process may have used it up.
func fillHedgeBudget(t *testing.T, ctx context.Context, url string) {
	t.Helper()
	for range 100 {
		_, _, err := util_http.StreamChunk(ctx, []string{url}, func() string { return "" }, nil, false, false, 0, 1, &util_http.PassedOn{}, io.Discard.Write)
		require.NoError(t, err)
	}
}
