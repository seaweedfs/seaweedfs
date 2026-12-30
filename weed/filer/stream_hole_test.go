package filer

import (
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChunkStreamReaderReadsHolesAsZeros(t *testing.T) {
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, map[string]string{"/1,aa": "AB", "/1,bb": "CD"}[r.URL.Path])
	}))
	t.Cleanup(volume.Close)
	lookup := func(_ context.Context, fileId string) ([]string, error) {
		return []string{volume.URL + "/" + fileId}, nil
	}
	chunks := []*filer_pb.FileChunk{{FileId: "1,aa", Offset: 1, Size: 2}, {FileId: "1,bb", Offset: 5, Size: 2}}

	reader := NewChunkStreamReaderFromLookup(context.Background(), lookup, chunks)
	t.Cleanup(func() { _ = reader.Close() })
	reader.readHolesAsZeros(9)

	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	assert.Equal(t, "\x00AB\x00\x00CD\x00\x00", string(data))

	for _, tc := range []struct {
		off  int64
		want string
	}{{7, "\x00\x00"}, {1, "AB"}, {3, "\x00\x00"}, {0, "\x00A"}, {5, "CD"}, {2, "B\x00\x00C"}, {6, "D\x00\x00"}} {
		buf := make([]byte, len(tc.want))
		n, err := reader.ReadAt(buf, tc.off)
		require.NoError(t, err, "ReadAt %d", tc.off)
		assert.Equal(t, tc.want, string(buf[:n]), "ReadAt %d", tc.off)
	}

	size, err := reader.Seek(0, io.SeekEnd)
	require.NoError(t, err)
	assert.Equal(t, int64(9), size)

	plain := NewChunkStreamReaderFromLookup(context.Background(), lookup, chunks)
	t.Cleanup(func() { _ = plain.Close() })
	data, err = io.ReadAll(plain)
	require.NoError(t, err)
	assert.Empty(t, data, "readers not built by NewFileReader still stop at a hole")
}

func TestFileReaderSizesByEntry(t *testing.T) {
	entry := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: 9}}
	data, err := io.ReadAll(NewFileReader(nil, entry))
	require.NoError(t, err)
	assert.Equal(t, make([]byte, 9), data)

	entry.RemoteEntry = &filer_pb.RemoteEntry{RemoteSize: 9}
	data, err = io.ReadAll(NewFileReader(nil, entry))
	require.NoError(t, err)
	assert.Empty(t, data, "a remote-only entry has no local data to read")

	cached := &filer_pb.Entry{
		Chunks:      []*filer_pb.FileChunk{{FileId: "1,aa", Offset: 0, Size: 2}},
		Attributes:  &filer_pb.FuseAttributes{FileSize: 2, Mtime: 50},
		RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 9, RemoteMtime: 100},
	}
	require.Equal(t, uint64(9), FileSize(cached))
	size, err := NewFileReader(nil, cached).(*ChunkStreamReader).Seek(0, io.SeekEnd)
	require.NoError(t, err)
	assert.Equal(t, int64(2), size, "a stale remote size does not extend the local data")

	inline := &filer_pb.Entry{Content: []byte("abc"), Attributes: &filer_pb.FuseAttributes{FileSize: 6}}
	reader := NewFileReader(nil, inline).(io.ReadSeeker)
	size, err = reader.Seek(0, io.SeekEnd)
	require.NoError(t, err)
	assert.Equal(t, int64(6), size)
	_, err = reader.Seek(0, io.SeekStart)
	require.NoError(t, err)
	data, err = io.ReadAll(reader)
	require.NoError(t, err)
	assert.Equal(t, "abc\x00\x00\x00", string(data), "inline content grown by a truncate reads its tail as zeros")

	inline.Attributes.FileSize = 2
	data, err = io.ReadAll(NewFileReader(nil, inline))
	require.NoError(t, err)
	assert.Equal(t, "abc", string(data), "content past the recorded size is data")
}

func TestChunkStreamReaderReadAtAcrossManyHoles(t *testing.T) {
	data := map[string]string{"/1,a": "ab", "/1,b": "cd", "/1,c": "e", "/1,d": "f"}
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, data[r.URL.Path])
	}))
	t.Cleanup(volume.Close)
	lookup := func(_ context.Context, fileId string) ([]string, error) {
		return []string{volume.URL + "/" + fileId}, nil
	}
	chunks := []*filer_pb.FileChunk{
		{FileId: "1,a", Offset: 0, Size: 2}, {FileId: "1,b", Offset: 2, Size: 2},
		{FileId: "1,c", Offset: 6, Size: 1}, {FileId: "1,d", Offset: 9, Size: 1},
	}
	want := "abcd\x00\x00e\x00\x00f\x00\x00"

	reader := NewChunkStreamReaderFromLookup(context.Background(), lookup, chunks)
	t.Cleanup(func() { _ = reader.Close() })
	reader.readHolesAsZeros(int64(len(want)))
	for _, off := range []int{11, 0, 7, 3, 9, 4, 1, 10, 6, 2, 8, 5} {
		for n := 1; off+n <= len(want); n++ {
			buf := make([]byte, n)
			got, err := reader.ReadAt(buf, int64(off))
			require.NoError(t, err, "ReadAt(%d, %d)", off, n)
			require.Equal(t, want[off:off+n], string(buf[:got]), "ReadAt(%d, %d)", off, n)
		}
	}
	_, err := reader.Seek(0, io.SeekStart)
	require.NoError(t, err)
	all, err := io.ReadAll(reader)
	require.NoError(t, err)
	assert.Equal(t, want, string(all))
}

func TestChunkStreamReaderShortChunkFailsSparseRead(t *testing.T) {
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "AB")
	}))
	t.Cleanup(volume.Close)
	lookup := func(_ context.Context, fileId string) ([]string, error) {
		return []string{volume.URL + "/" + fileId}, nil
	}
	reader := NewChunkStreamReaderFromLookup(context.Background(), lookup, []*filer_pb.FileChunk{{FileId: "1,aa", Offset: 0, Size: 4}})
	t.Cleanup(func() { _ = reader.Close() })
	reader.readHolesAsZeros(6)

	data, err := io.ReadAll(reader)
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Empty(t, data)

	_, err = reader.ReadAt(make([]byte, 1), 3)
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.ErrorIs(t, ReaderSourceError(reader), io.ErrUnexpectedEOF)

	// without a file size it used to take the chunk again and again
	plain := NewChunkStreamReaderFromLookup(context.Background(), lookup, []*filer_pb.FileChunk{{FileId: "1,aa", Offset: 0, Size: 4}})
	_, err = io.ReadAll(plain)
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestChunkStreamReaderSparseRejectsNegativeOffset(t *testing.T) {
	reader := NewFileReader(nil, &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: 9}}).(*ChunkStreamReader)
	for _, off := range []int64{-1, math.MinInt64} {
		n, err := reader.ReadAt(make([]byte, 4), off)
		assert.Error(t, err, "ReadAt %d", off)
		assert.Zero(t, n, "ReadAt %d", off)
	}
}
