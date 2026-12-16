package s3api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/iotest"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/mount_write"
	"github.com/stretchr/testify/require"
)

func TestMountSSES3UploadRanges(t *testing.T) {
	// One encrypted stream. The first range ends halfway through a 32-byte
	// upload chunk, and only the final range has a partial AES block.
	plain := make([]byte, 48+37)
	for i := range plain {
		plain[i] = byte(i)
	}
	ranges := mount_write.Ranges{{Start: 16, End: 64}, {Start: 96, End: 133}}
	key, err := GenerateSSES3Key()
	require.NoError(t, err)
	stream, iv, err := CreateSSES3EncryptedReader(bytes.NewReader(plain), key)
	require.NoError(t, err)
	vol := startSSES3RoundTripVolume(t)
	var next atomic.Uint32
	opt := &operation.ChunkedUploadOption{
		ChunkSize: 32, SkipMd5Hash: true,
		AssignFunc: func(context.Context, int, uint64) (*operation.VolumeAssignRequest, *operation.AssignResult, error) {
			return nil, &operation.AssignResult{
				Fid: fmt.Sprintf("3,%08x01", next.Add(1)), Url: vol.addr, Count: 1, Fsync: true,
			}, nil
		},
	}
	stages := newPutStages(httptest.NewRequest(http.MethodPost, "/b/file", nil))
	got, err := stages.uploadRanges(t.Context(), stream, opt, ranges)
	require.NoError(t, err)
	require.EqualValues(t, len(plain), got.TotalSize)
	require.Len(t, got.FileChunks, 4)
	for i, bounds := range [][2]int64{{0, 32}, {32, 48}, {48, 80}, {80, 85}} {
		c := got.FileChunks[i]
		require.Equal(t, bounds[0], c.Offset)
		require.EqualValues(t, bounds[1]-bounds[0], c.Size)
		partIV, skip := calculateIVWithOffset(iv, c.Offset)
		require.Zero(t, skip)
		stored := vol.stored(c.GetFileIdString())
		want := plain[bounds[0]:bounds[1]]
		require.False(t, bytes.Equal(stored, want))
		reader, err := CreateSSES3DecryptedReader(bytes.NewReader(stored), key, partIV)
		require.NoError(t, err)
		part, err := io.ReadAll(reader)
		require.NoError(t, err)
		require.True(t, bytes.Equal(part, want), "wrong plaintext at packed offset %d", c.Offset)
	}
}

func TestMountSSES3UploadRangeFailure(t *testing.T) {
	ranges := mount_write.Ranges{{Start: 16, End: 32}, {Start: 48, End: 64}}
	failed := errors.New("second range read failed")
	for _, tc := range []struct {
		name   string
		body   io.Reader
		want   error
		chunks int
	}{
		{"short first", bytes.NewReader(make([]byte, 8)), operation.ErrTruncatedBody, 1},
		{"missing last", bytes.NewReader(make([]byte, 16)), operation.ErrTruncatedBody, 1},
		{"overlong", bytes.NewReader(make([]byte, 64)), errDecodedLengthExceeded, 2},
		{"late read error", io.MultiReader(bytes.NewReader(make([]byte, 32)), iotest.ErrReader(failed)), failed, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stages := newPutStages(httptest.NewRequest(http.MethodPost, "/b/file", nil))
			opt := stagedUploadOption(0, nil)
			opt.ChunkSize = 16
			got, err := stages.uploadRanges(t.Context(), tc.body, opt, ranges)
			require.ErrorIs(t, err, tc.want)
			require.Len(t, got.FileChunks, tc.chunks, "cleanup must include all successful chunks")
			for i, c := range got.FileChunks {
				require.EqualValues(t, i*16, c.Offset)
			}
			require.True(t, stages.uploaded.IsZero(), "a failed upload never entered the metadata stage")
		})
	}
}

func TestMountSSES3Splice(t *testing.T) {
	var id int
	chunk := func(off int64) *filer_pb.FileChunk {
		id++
		return &filer_pb.FileChunk{FileId: fmt.Sprintf("3,%08x01", id), Offset: off, Size: 16,
			SseType: filer_pb.SSEType_SSE_S3, SseMetadata: []byte("wrapped")}
	}
	base := []*filer_pb.FileChunk{chunk(0), chunk(16), chunk(32), chunk(48)}
	rs := mount_write.Ranges{{Start: 16, End: 32}, {Start: 48, End: 64}}
	fresh := []*filer_pb.FileChunk{chunk(0), chunk(16)}
	merged, ok := spliceMountChunks(base, fresh, rs)
	if !ok || len(merged) != 4 || merged[0] != base[0] || merged[1] != fresh[0] || merged[2] != base[2] || merged[3] != fresh[1] {
		t.Fatal("expected only the two replaced chunks to change")
	}
	for i, c := range merged {
		if c.Offset != int64(i*16) || base[i].Offset != c.Offset {
			t.Fatalf("unexpected logical offset at chunk %d", i)
		}
	}
	// Neither the CAS operand nor the cleanup list may alias the merged slice.
	merged[0], merged[1] = nil, nil
	if base[0] == nil || fresh[0] == nil {
		t.Fatal("splice overwrote an input slice")
	}
	crossing, unmarked := chunk(0), chunk(16)
	crossing.Size++
	unmarked.SseMetadata = nil
	noID, manifest := chunk(16), chunk(16)
	noID.FileId = ""
	manifest.IsChunkManifest = true
	for name, invalid := range map[string][]*filer_pb.FileChunk{
		"missing":              {chunk(0)},
		"nil chunk":            {chunk(0), nil},
		"missing file id":      {chunk(0), noID},
		"manifest":             {chunk(0), manifest},
		"extra":                {chunk(0), chunk(16), chunk(32)},
		"gap":                  {chunk(0), chunk(17)},
		"crossing":             {crossing, chunk(17)},
		"missing SSE metadata": {chunk(0), unmarked},
	} {
		if _, ok := spliceMountChunks(base, invalid, rs); ok {
			t.Errorf("accepted %s", name)
		}
	}
}
