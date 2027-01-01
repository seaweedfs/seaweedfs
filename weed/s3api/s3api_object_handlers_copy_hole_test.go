package s3api

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

func TestPartCopyIsAtMostOnePartLong(t *testing.T) {
	for name, tt := range map[string]struct {
		size     uint64
		ranged   string
		extended map[string][]byte
		want     int
		calls    int32
	}{
		"whole source, a part long": {size: s3_constants.S3MaxPartSize, want: http.StatusOK, calls: 1},
		"whole source, longer":      {size: s3_constants.S3MaxPartSize + 1, want: http.StatusBadRequest},
		"range, a part long":        {size: 1 << 60, ranged: "bytes=1-5368709120", want: http.StatusOK, calls: 1},
		"range, longer":             {size: 1 << 60, ranged: "bytes=0-5368709120", want: http.StatusBadRequest},
		"longer, into SSE-S3": {size: 1 << 60, want: http.StatusBadRequest, extended: map[string][]byte{
			s3_constants.SeaweedFSSSES3Encryption: []byte(s3_constants.SSEAlgorithmAES256)}},
	} {
		t.Run(name, func(t *testing.T) {
			s3a, filer, calls := keepAliveCopyServer(t, 0, "", func() error { return nil })
			filer.entries["/buckets/"+keepAliveSrc+"/"+keepAliveObject].Attributes.FileSize = tt.size
			r := partCopyRequest(s3a, filer, tt.extended)
			if tt.ranged != "" {
				r.Header.Set("X-Amz-Copy-Source-Range", tt.ranged)
			}
			w := httptest.NewRecorder()
			s3a.CopyObjectPartHandler(w, r)
			require.Equal(t, tt.want, w.Code, w.Body.String())
			require.Equal(t, tt.calls, calls.Load())
			if tt.want != http.StatusOK {
				require.Contains(t, w.Body.String(), "<Code>EntityTooLarge</Code>")
			}
		})
	}
}

// The data is copied before the client leaves, so only the hash of the hole
// behind it is left to do.
func TestCopiedRangeWithAHoleEndsWithItsClient(t *testing.T) {
	f := newChunkCopyFixture(t)
	f.entry.Chunks = f.entry.Chunks[1:3]
	f.entry.Attributes.FileSize = 1 << 60
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	var stores atomic.Int32
	f.volume.beforeStore = func(string) {
		if stores.Add(1) == 2 {
			cancel()
		}
	}
	chunks, _, err := f.s3a.copyChunksForRange(ctx, f.entry, 0, 1<<60-1, "/buckets/b/dst")
	require.ErrorIs(t, err, errCopyAbandoned)
	require.Nil(t, chunks)
	require.Equal(t, f.copiedFids(), f.deletedFids())
}

func TestHashOfAHoleEndsWithItsClient(t *testing.T) {
	f := newChunkCopyFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	empty := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: 1 << 32}}

	_, _, err := f.s3a.copyChunksForRange(ctx, empty, 0, 1<<32-1, "/buckets/b/dst")
	require.ErrorIs(t, err, errCopyAbandoned)

	var read bytes.Buffer
	err = f.s3a.readCopySource(httptest.NewRequest(http.MethodPut, "/b/dst", nil).WithContext(ctx), empty, &read)
	require.ErrorIs(t, err, errCopyAbandoned)
	require.Zero(t, read.Len())
}

func TestCopySourceIsReadWithHolesUpToALimit(t *testing.T) {
	f := newChunkCopyFixture(t)
	for name, source := range map[string]*filer_pb.Entry{
		"chunks":     {Chunks: f.entry.Chunks[1:], Attributes: &filer_pb.FuseAttributes{FileSize: 1 << 60}},
		"inline":     {Content: []byte("data"), Attributes: &filer_pb.FuseAttributes{FileSize: 1 << 60}},
		"no content": {Attributes: &filer_pb.FuseAttributes{FileSize: 1 << 60}},
	} {
		t.Run(name, func(t *testing.T) {
			err := f.s3a.readCopySource(httptest.NewRequest(http.MethodPut, "/b/dst", nil), source, io.Discard)
			require.ErrorIs(t, err, errCopySourceSparse)
			require.Equal(t, s3err.ErrEntityTooLarge, f.s3a.mapCopyErrorToS3Error(err))
		})
	}
}
