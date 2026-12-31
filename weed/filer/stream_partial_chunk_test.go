package filer

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb"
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

// A log chunk that ends early is a failed read, not the end of the log file:
// taken for that, the records after it are skipped without an error.
func TestLogReadersFailOnAChunkThatEndsEarly(t *testing.T) {
	first, second := encodeLogRecords(t, logEntriesAt(10)), encodeLogRecords(t, logEntriesAt(20, 30))
	server := createMockVolumeServer(map[string][]byte{"3,01": first, "3,02": nil}, 0)
	defer server.Close()
	lookup := func(_ context.Context, fileId string) ([]string, error) {
		return []string{server.URL + "/" + fileId}, nil
	}
	chunks := []*filer_pb.FileChunk{
		{FileId: "3,01", Size: uint64(len(first)), ModifiedTsNs: 1},
		{FileId: "3,02", Offset: int64(len(first)), Size: uint64(len(second)), ModifiedTsNs: 1},
	}

	prev := newLogFileStreamReader
	newLogFileStreamReader = func(LogChunkLocator, []*filer_pb.FileChunk) io.Reader {
		return NewChunkStreamReaderFromLookup(context.Background(), lookup, chunks)
	}
	t.Cleanup(func() { newLogFileStreamReader = prev })
	tsNs, ok, complete := (&Filer{}).lastStreamedLogEntryTsNs(chunks)
	require.True(t, ok)
	require.EqualValues(t, 10, tsNs)
	assert.False(t, complete)

	_, err := pb.ReadLogFileRefs(context.Background(), []*filer_pb.LogFileChunkRef{{FilerId: "f", Chunks: chunks}},
		func(chunks []*filer_pb.FileChunk) (io.ReadCloser, error) {
			return NewChunkStreamReaderFromLookup(context.Background(), lookup, chunks), nil
		}, 0, 0, pb.PathFilter{PathPrefix: "/"}, func(*filer_pb.SubscribeMetadataResponse) error { return nil }, nil)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}
