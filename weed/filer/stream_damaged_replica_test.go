package filer

import (
	"bytes"
	"context"
	"errors"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// damagedReplica answers like a volume server whose copy of a large chunk is damaged. It
// finds that out when it has sent nearly all of it, and can only end the connection.
func damagedReplica(t *testing.T, data []byte, at int) string {
	bad := bytes.Clone(data)
	bad[at]++
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(bad)))
		w.Write(bad[:len(bad)-100_000])
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(server.Close)
	return server.URL + "/1,01"
}

// The first replica of a chunk is damaged. A download does not pass for whole then.
func TestDownloadFromADamagedReplica(t *testing.T) {
	data := make([]byte, 5<<20)
	rand.New(rand.NewSource(1)).Read(data)
	chunks := []*filer_pb.FileChunk{{FileId: "1,01", Size: uint64(len(data)), ModifiedTsNs: 1}}
	server := createMockVolumeServer(map[string][]byte{"1,01": data}, 0)
	defer server.Close()
	live := server.URL + "/1,01"

	download := func(prefetch int, urls ...string) (got bytes.Buffer, err error) {
		master := &mockMasterClientForBenchmark{urls: map[string][]string{"1,01": urls}}
		write, err := PrepareStreamContentWithPrefetch(context.Background(), master, noopJwtFunc, chunks, 0, int64(len(data)), 0, prefetch)
		if err != nil {
			t.Fatal(err)
		}
		err = write(&got)
		return got, err
	}
	for _, prefetch := range []int{1, 4} {
		damaged := damagedReplica(t, data, 1000)
		if got, err := download(prefetch, damaged, live); !errors.Is(err, util_http.ErrReplicasDiffer) || got.Len() >= len(data) {
			t.Errorf("prefetch %d: got %d of %d bytes, %v", prefetch, got.Len(), len(data), err)
		}
		// the client tries again
		if got, err := download(prefetch, damaged, live); err != nil || !bytes.Equal(got.Bytes(), data) {
			t.Errorf("prefetch %d, again: got %d of %d bytes, %v", prefetch, got.Len(), len(data), err)
		}
		// the damage is behind what has been passed on
		if got, err := download(prefetch, damagedReplica(t, data, len(data)-1), live); err != nil || !bytes.Equal(got.Bytes(), data) {
			t.Errorf("prefetch %d, damaged at the end: got %d of %d bytes, %v", prefetch, got.Len(), len(data), err)
		}
	}
}

// The good replica cannot be read in the first pass. In the next one it shows that what
// has been passed on is damaged, and there is no use in any more of them.
func TestDownloadFromADamagedReplicaInALaterPass(t *testing.T) {
	withRetryTimes(t, 20*time.Millisecond, 3*time.Second)
	data := make([]byte, 5<<20)
	rand.New(rand.NewSource(1)).Read(data)
	damaged := damagedReplica(t, data, 1000)
	var requests atomic.Int32
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			http.Error(w, "not yet", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.Write(data)
	}))
	defer live.Close()

	var got bytes.Buffer
	n, err := retriedStreamFetchChunkData(context.Background(), &got, []string{damaged, live.URL + "/1,01"}, func() string { return "" }, nil, false, true, 0, len(data), nil)
	if !errors.Is(err, util_http.ErrReplicasDiffer) || got.Len() != len(data)-100_000 || n != int64(got.Len()) || requests.Load() != 2 {
		t.Fatalf("got %d bytes, %d counted, %v, after %d requests to the good one", got.Len(), n, err, requests.Load())
	}
}
