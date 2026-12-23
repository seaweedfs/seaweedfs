package s3api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	stats_collect "github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stubReaderAt stands in for ChunkReadAt in probe unit tests.
type stubReaderAt struct {
	n   int
	err error
}

func (s stubReaderAt) ReadAtWithTime(ctx context.Context, p []byte, offset int64) (int, int64, error) {
	return s.n, 0, s.err
}

// blockingReaderAt never returns until the context is cancelled.
type blockingReaderAt struct{}

func (blockingReaderAt) ReadAtWithTime(ctx context.Context, p []byte, offset int64) (int, int64, error) {
	<-ctx.Done()
	return 0, 0, ctx.Err()
}

func TestProbeReadable(t *testing.T) {
	t.Run("readable local copy", func(t *testing.T) {
		assert.NoError(t, probeReadable(context.Background(), stubReaderAt{n: 1}, 0, time.Second))
	})

	t.Run("final byte with trailing EOF counts as readable", func(t *testing.T) {
		assert.NoError(t, probeReadable(context.Background(), stubReaderAt{n: 1, err: io.EOF}, 0, time.Second))
	})

	t.Run("zero-byte EOF is unreadable", func(t *testing.T) {
		assert.Error(t, probeReadable(context.Background(), stubReaderAt{n: 0, err: io.EOF}, 0, time.Second))
	})

	t.Run("zero-byte read without error is unreadable", func(t *testing.T) {
		assert.ErrorIs(t, probeReadable(context.Background(), stubReaderAt{n: 0, err: nil}, 0, time.Second), io.ErrUnexpectedEOF)
	})

	t.Run("read error surfaces", func(t *testing.T) {
		boom := errors.New("volume: connection refused")
		assert.ErrorIs(t, probeReadable(context.Background(), stubReaderAt{err: boom}, 0, time.Second), boom)
	})

	t.Run("stuck volume trips the timeout instead of blocking", func(t *testing.T) {
		start := time.Now()
		err := probeReadable(context.Background(), blockingReaderAt{}, 0, 50*time.Millisecond)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Less(t, time.Since(start), time.Second, "must not block past the probe timeout")
	})
}

func TestShouldFallBackToRemote(t *testing.T) {
	const size = int64(100)
	remoteEntry := func() *filer_pb.Entry {
		return &filer_pb.Entry{
			Attributes:  &filer_pb.FuseAttributes{FileSize: uint64(size)},
			RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: size},
		}
	}
	server := func() *S3ApiServer {
		return &S3ApiServer{option: &S3ApiServerOption{}}
	}

	t.Run("matching remote", func(t *testing.T) {
		assert.True(t, server().shouldFallBackToRemote(remoteEntry(), size, ""))
	})

	t.Run("null versionId is treated as unversioned", func(t *testing.T) {
		assert.True(t, server().shouldFallBackToRemote(remoteEntry(), size, "null"))
	})

	t.Run("versioned read cannot use the unversioned remote key", func(t *testing.T) {
		assert.False(t, server().shouldFallBackToRemote(remoteEntry(), size, "v123"))
	})

	t.Run("latest read that resolves to a version cannot use the unversioned key", func(t *testing.T) {
		versioned := remoteEntry()
		versioned.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v9")}
		assert.False(t, server().shouldFallBackToRemote(versioned, size, ""))
	})

	t.Run("no remote entry", func(t *testing.T) {
		local := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: uint64(size)}}
		assert.False(t, server().shouldFallBackToRemote(local, size, ""))
	})

	t.Run("size mismatch is not served as identical bytes", func(t *testing.T) {
		assert.False(t, server().shouldFallBackToRemote(remoteEntry(), size+1, ""))
	})

	t.Run("cut and grown back to the remote size", func(t *testing.T) {
		cut := remoteEntry()
		cut.MarkRemoteCut()
		assert.False(t, server().shouldFallBackToRemote(cut, size, ""))
	})
}

// The fake filer does not implement LookupVolume, so every chunk read through
// this ReaderCache fails, standing in for an unreachable volume server.
func newLocalReadFallbackServer(t *testing.T, filerAddr pb.ServerAddress) *S3ApiServer {
	t.Helper()
	s3a := newRemoteCacheTestServer(filerAddr)
	fc := wdclient.NewFilerClient(s3a.option.Filers, s3a.option.GrpcDialOption, s3a.option.DataCenter)
	s3a.filerClient = fc
	s3a.readerCache = filer.NewReaderCache(8, (*chunk_cache.TieredChunkCache)(nil), fc.GetLookupFileIdFunction(), fc)
	return s3a
}

// a remote-mounted object whose cached copy is in the metadata but unreadable
func cachedEntry(content []byte) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:        "obj.bin",
		Attributes:  &filer_pb.FuseAttributes{FileSize: uint64(len(content))},
		Chunks:      []*filer_pb.FileChunk{{FileId: "1,0123456789ab", Size: uint64(len(content)), Offset: 0}},
		RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: int64(len(content))},
	}
}

func TestS3CachedReadFallsBackToRemote(t *testing.T) {
	content := []byte("0123456789")

	t.Run("unreadable local copy is served from the mounted remote", func(t *testing.T) {
		client := &fakeStreamRemoteClient{data: content}
		remote_storage.RemoteStorageClientMakers["faketest"] = &fakeStreamRemoteMaker{client: client}
		s3a := newLocalReadFallbackServer(t, startStreamThroughFiler(t, "faketest-cachedfail", nil))
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil)

		err := s3a.streamFromVolumeServers(w, r, cachedEntry(content), "", "mybucket", "dir/obj.bin", "")

		require.NoError(t, err)
		assert.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, content, w.Body.Bytes())
		require.NotNil(t, client.gotLoc, "must read from the mounted remote")
		assert.Equal(t, "/data/dir/obj.bin", client.gotLoc.Path)
	})

	t.Run("range fallback serves the requested window from the remote", func(t *testing.T) {
		client := &fakeStreamRemoteClient{data: content}
		remote_storage.RemoteStorageClientMakers["faketest"] = &fakeStreamRemoteMaker{client: client}
		s3a := newLocalReadFallbackServer(t, startStreamThroughFiler(t, "faketest-cachedrange", nil))
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil)
		r.Header.Set("Range", "bytes=2-5")

		err := s3a.streamFromVolumeServers(w, r, cachedEntry(content), "", "mybucket", "dir/obj.bin", "")

		require.NoError(t, err)
		assert.Equal(t, http.StatusPartialContent, w.Code)
		assert.Equal(t, content[2:6], w.Body.Bytes())
		assert.Equal(t, int64(2), client.gotOffset)
		assert.Equal(t, int64(4), client.gotSize)
	})

	t.Run("a remote overwritten since caching is not served as the cached object", func(t *testing.T) {
		client := &fakeStreamRemoteClient{data: []byte("a new object, and longer"), stat: &filer_pb.RemoteEntry{RemoteETag: "v2"}}
		remote_storage.RemoteStorageClientMakers["faketest"] = &fakeStreamRemoteMaker{client: client}
		s3a := newLocalReadFallbackServer(t, startStreamThroughFiler(t, "faketest-cachedreplaced", nil))
		cached := cachedEntry(content)
		cached.RemoteEntry.RemoteETag = "v1"
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil)

		err := s3a.streamFromVolumeServers(w, r, cached, "", "mybucket", "dir/obj.bin", "")

		require.Error(t, err)
		assert.Equal(t, http.StatusInternalServerError, w.Code)
		assert.Contains(t, w.Body.String(), "InternalError")
	})

	t.Run("a local-only object gets a clean 500, not a broken 200 body", func(t *testing.T) {
		client := &fakeStreamRemoteClient{data: content}
		remote_storage.RemoteStorageClientMakers["faketest"] = &fakeStreamRemoteMaker{client: client}
		s3a := newLocalReadFallbackServer(t, startStreamThroughFiler(t, "faketest-nofallback", nil))
		local := cachedEntry(content)
		local.RemoteEntry = nil
		w := httptest.NewRecorder()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil).WithContext(ctx)

		err := s3a.streamFromVolumeServers(w, r, local, "", "mybucket", "dir/obj.bin", "")

		require.Error(t, err)
		assert.Equal(t, http.StatusInternalServerError, w.Code, "the status must not be committed before the first read succeeds")
		assert.Contains(t, w.Body.String(), "InternalError")
		assert.Nil(t, client.gotLoc, "an object that is not remote-mounted has no remote to fall back to")
	})

	t.Run("versioned read does not fall back to the unversioned remote key", func(t *testing.T) {
		client := &fakeStreamRemoteClient{data: content}
		remote_storage.RemoteStorageClientMakers["faketest"] = &fakeStreamRemoteMaker{client: client}
		s3a := newLocalReadFallbackServer(t, startStreamThroughFiler(t, "faketest-cachedversioned", nil))
		versioned := cachedEntry(content)
		versioned.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v456")}
		w := httptest.NewRecorder()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin?versionId=v456", nil).WithContext(ctx)

		err := s3a.streamFromVolumeServers(w, r, versioned, "", "mybucket", "dir/obj.bin", "v456")

		require.Error(t, err)
		assert.Nil(t, client.gotLoc, "a versioned read must not serve the unversioned remote object")
	})
}

// the deferred status commit must be invisible on the success path: a readable
// local object still streams with the same status and headers as before
func TestS3LocalReadCommitsStatusOnFirstWrite(t *testing.T) {
	content := []byte("0123456789")
	newLocalServer := func(t *testing.T, name string) *S3ApiServer {
		s3a := newLocalReadFallbackServer(t, startStreamThroughFiler(t, name, nil))
		cache := chunk_cache.NewChunkCacheInMemory(1 << 20)
		cache.SetChunk("1,0123456789ab", content)
		s3a.readerCache = filer.NewReaderCache(8, cache, s3a.filerClient.GetLookupFileIdFunction(), s3a.filerClient)
		return s3a
	}
	localEntry := func() *filer_pb.Entry {
		local := cachedEntry(content)
		local.RemoteEntry = nil
		return local
	}

	t.Run("readable local object streams a 200", func(t *testing.T) {
		s3a := newLocalServer(t, "faketest-localok")
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil)

		err := s3a.streamFromVolumeServers(w, r, localEntry(), "", "mybucket", "dir/obj.bin", "")

		require.NoError(t, err)
		assert.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, content, w.Body.Bytes())
		assert.Equal(t, "10", w.Header().Get("Content-Length"))
	})

	t.Run("readable range streams a 206 with range headers", func(t *testing.T) {
		s3a := newLocalServer(t, "faketest-localrange")
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil)
		r.Header.Set("Range", "bytes=2-5")

		err := s3a.streamFromVolumeServers(w, r, localEntry(), "", "mybucket", "dir/obj.bin", "")

		require.NoError(t, err)
		assert.Equal(t, http.StatusPartialContent, w.Code)
		assert.Equal(t, content[2:6], w.Body.Bytes())
		assert.Equal(t, "bytes 2-5/10", w.Header().Get("Content-Range"))
		assert.Equal(t, "4", w.Header().Get("Content-Length"))
	})
}

// a multi-chunk object whose later chunk's volume server is unreachable
type truncatedReaderAt struct {
	data    []byte
	breakAt int64
	err     error
}

func (t truncatedReaderAt) ReadAt(p []byte, offset int64) (int, error) {
	if offset >= t.breakAt {
		return 0, t.err
	}
	return copy(p, t.data[offset:t.breakAt]), nil
}

// a client that disconnected mid-response
type failingWriter struct{ err error }

func (f failingWriter) Write(p []byte) (int, error) { return 0, f.err }

// the window the probe cannot cover: the byte at offset reads fine, the response
// is committed, and only then does a later chunk turn out to be unreadable
func TestStreamRangeToClientFinishesFromRemote(t *testing.T) {
	content := []byte("0123456789")
	size := int64(len(content))
	newServer := func(t *testing.T, name string) (*S3ApiServer, *fakeStreamRemoteClient) {
		client := &fakeStreamRemoteClient{data: content}
		remote_storage.RemoteStorageClientMakers["faketest"] = &fakeStreamRemoteMaker{client: client}
		return newLocalReadFallbackServer(t, startStreamThroughFiler(t, name, nil)), client
	}

	t.Run("later chunk failure is finished from the remote", func(t *testing.T) {
		s3a, client := newServer(t, "faketest-midstream")
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil)
		local := truncatedReaderAt{data: content, breakAt: 4, err: errors.New("volume: connection refused")}

		written, err := s3a.streamRangeToClient(w, r, local, cachedEntry(content), "mybucket", "dir/obj.bin", 0, size, size, "")

		require.NoError(t, err)
		assert.Equal(t, size, written)
		assert.Equal(t, content, w.Body.Bytes())
		assert.Equal(t, int64(4), client.gotOffset, "the remote must resume where the local copy stopped")
		assert.Equal(t, int64(6), client.gotSize)
	})

	t.Run("a short local read reported as clean EOF is not served truncated", func(t *testing.T) {
		s3a, client := newServer(t, "faketest-shortread")
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil)
		local := truncatedReaderAt{data: content, breakAt: 7, err: io.EOF}

		written, err := s3a.streamRangeToClient(w, r, local, cachedEntry(content), "mybucket", "dir/obj.bin", 0, size, size, "")

		require.NoError(t, err)
		assert.Equal(t, size, written)
		assert.Equal(t, content, w.Body.Bytes())
		assert.Equal(t, int64(7), client.gotOffset)
	})

	t.Run("range read resumes at the absolute offset", func(t *testing.T) {
		s3a, client := newServer(t, "faketest-midstreamrange")
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil)
		local := truncatedReaderAt{data: content, breakAt: 5, err: errors.New("volume: connection refused")}

		written, err := s3a.streamRangeToClient(w, r, local, cachedEntry(content), "mybucket", "dir/obj.bin", 2, 6, size, "")

		require.NoError(t, err)
		assert.Equal(t, int64(6), written)
		assert.Equal(t, content[2:8], w.Body.Bytes())
		assert.Equal(t, int64(5), client.gotOffset)
		assert.Equal(t, int64(3), client.gotSize)
	})

	t.Run("a remote overwritten since caching is not spliced onto the local prefix", func(t *testing.T) {
		s3a, client := newServer(t, "faketest-midstreamchanged")
		client.stat = &filer_pb.RemoteEntry{RemoteSize: size, RemoteETag: "reuploaded"}
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil)
		boom := errors.New("volume: connection refused")

		written, err := s3a.streamRangeToClient(w, r, truncatedReaderAt{data: content, breakAt: 4, err: boom}, cachedEntry(content), "mybucket", "dir/obj.bin", 0, size, size, "")

		require.Error(t, err)
		assert.Equal(t, int64(4), written, "a truncated body beats one mixing two generations")
		assert.Nil(t, client.gotLoc, "must not read a remote that no longer matches what was cached")
	})

	t.Run("the ETag of a listing without quotes is that of the remote", func(t *testing.T) {
		s3a, client := newServer(t, "faketest-midstreamquotes")
		client.stat = &filer_pb.RemoteEntry{RemoteSize: size, RemoteETag: `"e1"`}
		cached := cachedEntry(content)
		cached.RemoteEntry.RemoteETag = "e1"
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil)
		local := truncatedReaderAt{data: content, breakAt: 4, err: errors.New("volume: connection refused")}

		_, err := s3a.streamRangeToClient(w, r, local, cached, "mybucket", "dir/obj.bin", 0, size, size, "")

		require.NoError(t, err)
		assert.Equal(t, content, w.Body.Bytes())
	})

	t.Run("a local-only object keeps the mid-stream error", func(t *testing.T) {
		s3a, client := newServer(t, "faketest-midstreamlocal")
		local := cachedEntry(content)
		local.RemoteEntry = nil
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil)
		boom := errors.New("volume: connection refused")

		written, err := s3a.streamRangeToClient(w, r, truncatedReaderAt{data: content, breakAt: 4, err: boom}, local, "mybucket", "dir/obj.bin", 0, size, size, "")

		assert.ErrorIs(t, err, boom)
		assert.Equal(t, int64(4), written)
		assert.Nil(t, client.gotLoc, "an object that is not remote-mounted has no remote to fall back to")
	})

	t.Run("a failed write to the client is not refetched from the remote", func(t *testing.T) {
		s3a, client := newServer(t, "faketest-midstreamwrite")
		r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil)
		broken := errors.New("write: broken pipe")

		written, err := s3a.streamRangeToClient(failingWriter{err: broken}, r, bytes.NewReader(content), cachedEntry(content), "mybucket", "dir/obj.bin", 0, size, size, "")

		assert.ErrorIs(t, err, broken)
		assert.Zero(t, written)
		assert.Nil(t, client.gotLoc, "the client is gone; refetching from the remote is wasted work")
	})
}

func TestS3ReadFailingAfterCommitCountsAbortedRead(t *testing.T) {
	const bucket = "abortedreadbkt"
	content := []byte("0123456789")
	s3a := newLocalReadFallbackServer(t, startStreamThroughFiler(t, "faketest-abortedread", nil))
	cache := chunk_cache.NewChunkCacheInMemory(1 << 20)
	cache.SetChunk("1,0123456789ab", content[:5])
	s3a.readerCache = filer.NewReaderCache(8, cache, s3a.filerClient.GetLookupFileIdFunction(), s3a.filerClient)
	entry := &filer_pb.Entry{
		Name:       "obj.bin",
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(content))},
		Chunks: []*filer_pb.FileChunk{
			{FileId: "1,0123456789ab", Size: 5, Offset: 0, ModifiedTsNs: 1},
			{FileId: "2,0123456789cd", Size: 5, Offset: 5, ModifiedTsNs: 1},
		},
	}
	aborted := func() float64 {
		return testutil.ToFloat64(stats_collect.S3ReadAbortedCounter.WithLabelValues(bucket, readAbortedReadError))
	}
	defer stats_collect.DeleteBucketMetrics(bucket)
	before := aborted()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	r := httptest.NewRequest(http.MethodGet, "/"+bucket+"/obj.bin", nil).WithContext(ctx)
	r = mux.SetURLVars(r, map[string]string{"bucket": bucket, "object": "obj.bin"})
	w := httptest.NewRecorder()

	err := s3a.streamFromVolumeServers(w, r, entry, "", bucket, "obj.bin", "")

	var streamErr *StreamError
	require.True(t, errors.As(err, &streamErr) && streamErr.ResponseWritten, "a failure after the first chunk must leave the 200 committed: %v", err)
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, content[:5], w.Body.Bytes())
	assert.Equal(t, before+1, aborted(), "a read that dies after the status line must be counted")
}

type failingResponseWriter struct {
	*httptest.ResponseRecorder
	err error
}

func (f failingResponseWriter) Write(p []byte) (int, error) { return 0, f.err }

func TestS3InlineReadFailingWriteCountsAbortedRead(t *testing.T) {
	const bucket = "abortedinlinebkt"
	content := []byte("0123456789")
	s3a := newLocalReadFallbackServer(t, startStreamThroughFiler(t, "faketest-abortedinline", nil))
	entry := &filer_pb.Entry{
		Name:       "obj.bin",
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(content))},
		Content:    content,
	}
	aborted := func() float64 {
		return testutil.ToFloat64(stats_collect.S3ReadAbortedCounter.WithLabelValues(bucket, readAbortedReadError))
	}
	defer stats_collect.DeleteBucketMetrics(bucket)

	for _, rangeHeader := range []string{"", "bytes=2-5"} {
		before := aborted()
		r := httptest.NewRequest(http.MethodGet, "/"+bucket+"/obj.bin", nil)
		if rangeHeader != "" {
			r.Header.Set("Range", rangeHeader)
		}
		r = mux.SetURLVars(r, map[string]string{"bucket": bucket, "object": "obj.bin"})
		w := failingResponseWriter{ResponseRecorder: httptest.NewRecorder(), err: errors.New("write: connection reset by peer")}

		err := s3a.streamFromVolumeServers(w, r, entry, "", bucket, "obj.bin", "")

		var streamErr *StreamError
		require.True(t, errors.As(err, &streamErr) && streamErr.ResponseWritten, "range %q: %v", rangeHeader, err)
		assert.Equal(t, before+1, aborted(), "range %q: a failed inline write must be counted", rangeHeader)
	}
}

func TestS3InlineReadServesItsSizeNotItsContentLength(t *testing.T) {
	s3a := newLocalReadFallbackServer(t, startStreamThroughFiler(t, "faketest-inlinesize", nil))
	cases := []struct {
		name      string
		fileSize  uint64
		rangeSpec string
		wantCode  int
		want      string
	}{
		{name: "grown", fileSize: 9, wantCode: http.StatusOK, want: "hello\x00\x00\x00\x00"},
		{name: "grown range across the content end", fileSize: 9, rangeSpec: "bytes=3-6", wantCode: http.StatusPartialContent, want: "lo\x00\x00"},
		{name: "grown range past the content", fileSize: 9, rangeSpec: "bytes=6-8", wantCode: http.StatusPartialContent, want: "\x00\x00\x00"},
		{name: "shrunk", fileSize: 4, wantCode: http.StatusOK, want: "hell"},
		{name: "shrunk range", fileSize: 4, rangeSpec: "bytes=1-", wantCode: http.StatusPartialContent, want: "ell"},
		{name: "exact range", fileSize: 5, rangeSpec: "bytes=1-3", wantCode: http.StatusPartialContent, want: "ell"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			entry := &filer_pb.Entry{
				Name:       "obj.bin",
				Attributes: &filer_pb.FuseAttributes{FileSize: tc.fileSize},
				Content:    []byte("hello"),
			}
			r := httptest.NewRequest(http.MethodGet, "/inlinesizebkt/obj.bin", nil)
			if tc.rangeSpec != "" {
				r.Header.Set("Range", tc.rangeSpec)
			}
			r = mux.SetURLVars(r, map[string]string{"bucket": "inlinesizebkt", "object": "obj.bin"})
			w := httptest.NewRecorder()

			require.NoError(t, s3a.streamFromVolumeServers(w, r, entry, "", "inlinesizebkt", "obj.bin", ""))
			require.Equal(t, tc.wantCode, w.Code)
			require.Equal(t, []byte(tc.want), w.Body.Bytes())
			require.Equal(t, fmt.Sprint(len(tc.want)), w.Header().Get("Content-Length"))
		})
	}
}
