package filer

import (
	"bytes"
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/require"
)

// A chunk of 2000 bytes whose entry records another size.
func TestReadChunkOfWrongSize(t *testing.T) {
	stored := bytes.Repeat([]byte("s"), 2000)
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(stored))
	}))
	t.Cleanup(volume.Close)
	lookup := func(ctx context.Context, fileId string) ([]string, error) {
		return []string{volume.URL + "/" + fileId}, nil
	}

	for _, size := range []uint64{util_http.MaxChunkBuffer, util_http.MaxChunkBuffer + 1, 1 << 50, math.MaxInt64} {
		for _, compressed := range []bool{false, true} {
			chunks := []*filer_pb.FileChunk{{FileId: "1,aaaaaaaa", Size: size, IsCompressed: compressed}}

			largest := int64(0)
			rc := NewReaderCache(4, newMockChunkCacheForReaderCache(), lookup, nil)
			rc.fetchChunkDataFn = func(ctx context.Context, buffer []byte, urls []string, cipherKey []byte, isGzipped, isFullChunk bool, offset int64, fileId string, _ util_http.RefreshUrlsFunc) (int, error) {
				largest = max(largest, int64(len(buffer)))
				if offset+int64(len(buffer)) > int64(len(stored)) {
					return 0, io.ErrUnexpectedEOF
				}
				return copy(buffer, stored[offset:]), nil
			}
			views := ViewFromVisibleIntervals(readResolvedChunks(chunks, 0, math.MaxInt64), 0, int64(size))
			reader := NewChunkReaderAtFromClient(context.Background(), rc, views, int64(size), DefaultPrefetchCount)
			n, err := reader.ReadAt(make([]byte, 100), 0)
			if size > util_http.MaxChunkBuffer {
				// read by ranges, which the volume server can answer
				require.NoError(t, err)
				require.Equal(t, 100, n)
			} else {
				require.Error(t, err)
			}
			if size <= math.MaxInt {
				_, err = rc.ReadChunkAt(context.Background(), make([]byte, 100), "1,bbbbbbbb", nil, compressed, 0, int(size), false)
				require.Error(t, err)
			}
			require.LessOrEqual(t, largest, int64(util_http.ChunkBufferAhead))
			rc.destroy()
		}

		stream := NewChunkStreamReaderFromLookup(context.Background(), lookup, []*filer_pb.FileChunk{{FileId: "1,cccccccc", Size: size}})
		_, err := stream.Read(make([]byte, 100))
		require.Error(t, err)
		require.NoError(t, stream.Close())
	}
}
