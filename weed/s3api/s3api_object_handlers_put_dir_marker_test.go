package s3api

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

// The most content a "dir/" key keeps inline in its directory entry.
const testMarkerContentLimit = 1024

// byteCountingBody counts the bytes a handler reads of the request body.
type byteCountingBody struct {
	r    io.Reader
	read atomic.Int64
}

func (b *byteCountingBody) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.read.Add(int64(n))
	return n, err
}

func (b *byteCountingBody) Close() error { return nil }

// markerDrainProbe notes how many body bytes the handler had read when
// WriteErrorResponse starts draining the rest.
type markerDrainProbe struct {
	*httptest.ResponseRecorder
	body        *byteCountingBody
	readAtDrain int64
}

func (p *markerDrainProbe) SetReadDeadline(time.Time) error {
	if p.readAtDrain < 0 {
		p.readAtDrain = p.body.read.Load()
	}
	return nil
}

// The ways a client can send the body of a "dir/" PUT: with its length
// declared, or streamed without one, plainly or aws-chunked as an SDK sends it
// with a checksum trailer. An aws-chunked body declares its decoded length in
// X-Amz-Decoded-Content-Length; its Content-Length, when sent, is the encoded
// length, which is larger.
var dirKeyBodyRequests = []struct {
	name     string
	declared bool
	new      func(payload []byte) *http.Request
}{
	{"content-length", true, func(payload []byte) *http.Request {
		req := httptest.NewRequest(http.MethodPut, "/b/dir/", bytes.NewReader(payload))
		req.ContentLength = int64(len(payload))
		return req
	}},
	{"transfer-encoding chunked", false, func(payload []byte) *http.Request {
		req := httptest.NewRequest(http.MethodPut, "/b/dir/", bytes.NewReader(payload))
		req.ContentLength = -1
		req.TransferEncoding = []string{"chunked"}
		return req
	}},
	{"aws-chunked", true, func(payload []byte) *http.Request {
		req := unsignedChunkedRequest(string(payload), strconv.Itoa(len(payload)))
		req.URL.Path = "/b/dir/"
		return req
	}},
	{"aws-chunked with encoded content-length", true, func(payload []byte) *http.Request {
		req := unsignedChunkedRequest(string(payload), strconv.Itoa(len(payload)))
		req.URL.Path = "/b/dir/"
		encoded, _ := io.ReadAll(req.Body)
		req.Body = io.NopCloser(bytes.NewReader(encoded))
		req.ContentLength = int64(len(encoded))
		return req
	}},
	{"aws-chunked without decoded length", false, func(payload []byte) *http.Request {
		req := unsignedChunkedRequest(string(payload), "")
		req.URL.Path = "/b/dir/"
		encoded, _ := io.ReadAll(req.Body)
		req.Body = io.NopCloser(bytes.NewReader(encoded))
		req.ContentLength = int64(len(encoded))
		return req
	}},
}

func newDirKeyPut(new func([]byte) *http.Request, payload []byte) (*http.Request, *markerDrainProbe) {
	req := new(payload)
	body := &byteCountingBody{r: req.Body}
	req.Body = body
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "dir/"})
	return req, &markerDrainProbe{ResponseRecorder: httptest.NewRecorder(), body: body, readAtDrain: -1}
}

// A "dir/" key is stored as the directory itself, so a body larger than a
// marker holds is refused, however its length is sent: one of unknown length
// is not read whole into memory and stored inline in the directory entry, and
// none lands on the object "dir/dir" as the regular upload path would put it.
func TestPutObjectDirectoryKeyRefusesBodyLargerThanMarker(t *testing.T) {
	for _, tc := range dirKeyBodyRequests {
		for _, size := range []int{testMarkerContentLimit + 1, 8 << 20} {
			t.Run(fmt.Sprintf("%s/%d bytes", tc.name, size), func(t *testing.T) {
				s3a, filer, volume := newHeaderTestServer(t, "")
				child := httptest.NewRequest(http.MethodPut, "/b/dir/dir", strings.NewReader("child object"))
				child.ContentLength = int64(len("child object"))
				child = mux.SetURLVars(child, map[string]string{"bucket": "b", "object": "dir/dir"})
				s3a.PutObjectHandler(httptest.NewRecorder(), child)
				filer.mu.Lock()
				require.NotNil(t, filer.entries["/buckets/b/dir/dir"], "object dir/dir not created")
				childMd5 := filer.entries["/buckets/b/dir/dir"].Attributes.GetMd5()
				filer.mu.Unlock()
				storedBefore := volume.storedCount()

				req, probe := newDirKeyPut(tc.new, bytes.Repeat([]byte("m"), size))
				s3a.PutObjectHandler(probe, req)

				apiErr := s3err.GetAPIError(s3err.ErrEntityTooLarge)
				require.Equal(t, apiErr.HTTPStatusCode, probe.Code, probe.Body.String())
				require.Contains(t, probe.Body.String(), "<Code>"+apiErr.Code+"</Code>")
				if tc.declared {
					require.Zero(t, probe.readAtDrain, "body bytes read before refusing a declared length")
				} else {
					// The chunked reader buffers ahead; what matters is that the
					// body is not read whole.
					require.Less(t, probe.readAtDrain, int64(64<<10), "body bytes read before refusing it")
				}
				require.Equal(t, storedBefore, volume.storedCount(), "chunks stored on the volume server")
				filer.mu.Lock()
				defer filer.mu.Unlock()
				require.Nil(t, filer.entries["/buckets/b/dir"], "directory marker created")
				require.Equal(t, childMd5, filer.entries["/buckets/b/dir/dir"].Attributes.GetMd5(), "object dir/dir overwritten")
			})
		}
	}
}

// A "dir/" PUT declaring more than a marker holds used to take the regular
// upload path, which names the entry by its last path element: it answered 200,
// left "dir/" missing, and wrote the bytes to the object "dir/dir", replacing
// one already there. It is refused now, and neither key changes.
func TestPutObjectDirectoryKeyWithDeclaredLargeBodyLeavesDirDirAlone(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(fmt.Sprintf("dir/dir exists=%v", existing), func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			var childMd5 []byte
			if existing {
				child := httptest.NewRequest(http.MethodPut, "/b/dir/dir", strings.NewReader("child object"))
				child.ContentLength = int64(len("child object"))
				child = mux.SetURLVars(child, map[string]string{"bucket": "b", "object": "dir/dir"})
				s3a.PutObjectHandler(httptest.NewRecorder(), child)
				filer.mu.Lock()
				require.NotNil(t, filer.entries["/buckets/b/dir/dir"], "object dir/dir not created")
				childMd5 = filer.entries["/buckets/b/dir/dir"].Attributes.GetMd5()
				filer.mu.Unlock()
			}

			req, probe := newDirKeyPut(dirKeyBodyRequests[0].new, bytes.Repeat([]byte("m"), 2000))
			s3a.PutObjectHandler(probe, req)

			filer.mu.Lock()
			child := filer.entries["/buckets/b/dir/dir"]
			if existing {
				require.NotNil(t, child, "object dir/dir removed")
				require.Equal(t, childMd5, child.Attributes.GetMd5(), "PUT dir/ overwrote the object dir/dir")
			} else {
				require.Nil(t, child, "PUT dir/ created the object dir/dir")
			}
			require.Nil(t, filer.entries["/buckets/b/dir"], "directory marker created")
			filer.mu.Unlock()
			apiErr := s3err.GetAPIError(s3err.ErrEntityTooLarge)
			require.Equal(t, apiErr.HTTPStatusCode, probe.Code, probe.Body.String())
			require.Contains(t, probe.Body.String(), "<Code>"+apiErr.Code+"</Code>")
		})
	}
}

// A marker small enough to keep inline stays a marker however its length is
// sent; an aws-chunked one counts by its decoded length.
func TestPutObjectDirectoryKeyKeepsMarkerUpToLimit(t *testing.T) {
	for _, tc := range dirKeyBodyRequests {
		for _, size := range []int{0, 100, testMarkerContentLimit} {
			if size == 0 && tc.name != "content-length" && tc.name != "transfer-encoding chunked" {
				continue // an aws-chunked body carries at least one data chunk
			}
			t.Run(fmt.Sprintf("%s/%d bytes", tc.name, size), func(t *testing.T) {
				s3a, filer, volume := newHeaderTestServer(t, "")
				payload := bytes.Repeat([]byte("m"), size)
				req, probe := newDirKeyPut(tc.new, payload)

				s3a.PutObjectHandler(probe, req)

				require.Equal(t, http.StatusOK, probe.Code, probe.Body.String())
				require.Equal(t, []string{fmt.Sprintf("%q", fmt.Sprintf("%x", util.Md5(payload)))}, probe.Header()["ETag"])
				require.Zero(t, volume.storedCount(), "a marker uploads no chunks")
				filer.mu.Lock()
				defer filer.mu.Unlock()
				marker := filer.entries["/buckets/b/dir"]
				require.NotNil(t, marker, "directory marker not created")
				require.True(t, marker.IsDirectory)
				require.Equal(t, payload, append([]byte{}, marker.Content...))
				require.Nil(t, filer.entries["/buckets/b/dir/dir"], "the marker was written as the object dir/dir")
			})
		}
	}
}

// An aws-chunked body has an end of its own, so without one the body is missing, as
// for any other key, and the marker that is there stays.
func TestPutObjectDirectoryKeyMissingChunkedBodyKeepsMarker(t *testing.T) {
	for _, tc := range dirKeyBodyRequests {
		t.Run(tc.name, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			req, probe := newDirKeyPut(tc.new, []byte("content"))
			s3a.PutObjectHandler(probe, req)
			require.Equal(t, http.StatusOK, probe.Code, probe.Body.String())

			req, probe = newDirKeyPut(tc.new, []byte("content"))
			req.Body, req.ContentLength, req.TransferEncoding = http.NoBody, 0, nil
			s3a.PutObjectHandler(probe, req)

			want, kept := http.StatusOK, ""
			if req.Header.Get("Content-Encoding") == "aws-chunked" {
				want, kept = http.StatusBadRequest, "content"
				require.Contains(t, probe.Body.String(), "<Code>IncompleteBody</Code>")
			}
			require.Equal(t, want, probe.Code, probe.Body.String())
			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.Equal(t, kept, string(filer.entries["/buckets/b/dir"].Content))
		})
	}
}

// A suspended bucket writes the null version of "dir/" through the unversioned
// path, which would land on "dir/dir", so a body past what a marker holds is
// refused there too. Only a versioning-enabled bucket stores it, as a version.
func TestPutObjectDirectoryKeyLargerThanMarkerInSuspendedBucket(t *testing.T) {
	s3a, filer, volume := newHeaderTestServer(t, s3_constants.VersioningSuspended)
	req, probe := newDirKeyPut(dirKeyBodyRequests[0].new, bytes.Repeat([]byte("v"), 2000))

	s3a.PutObjectHandler(probe, req)

	apiErr := s3err.GetAPIError(s3err.ErrEntityTooLarge)
	require.Equal(t, apiErr.HTTPStatusCode, probe.Code, probe.Body.String())
	require.Zero(t, probe.readAtDrain, "body bytes read before refusing a declared length")
	require.Zero(t, volume.storedCount(), "chunks stored on the volume server")
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Nil(t, filer.entries["/buckets/b/dir"], "directory marker created")
	require.Nil(t, filer.entries["/buckets/b/dir/dir"], "PUT dir/ created the object dir/dir")
}

// A "dir/" body that fails to decode is answered as the regular upload path
// answers it, not with a 500 a client would retry.
func TestPutObjectDirectoryKeyOversizedTrailerIsInvalidRequest(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	req, probe := newDirKeyPut(func(payload []byte) *http.Request {
		req := unsignedChunkedRequest(string(payload), strconv.Itoa(len(payload)))
		req.URL.Path = "/b/dir/"
		encoded, _ := io.ReadAll(req.Body)
		padded := strings.Replace(string(encoded), "x-amz-checksum-crc32:", strings.Repeat("x-pad: a\r\n", 600)+"x-amz-checksum-crc32:", 1)
		req.Body = io.NopCloser(strings.NewReader(padded))
		return req
	}, []byte("marker"))
	s3a.PutObjectHandler(probe, req)

	apiErr := s3err.GetAPIError(s3err.ErrInvalidRequest)
	require.Equal(t, apiErr.HTTPStatusCode, probe.Code, probe.Body.String())
	require.Contains(t, probe.Body.String(), "<Code>"+apiErr.Code+"</Code>")
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Nil(t, filer.entries["/buckets/b/dir"], "directory marker created")
}

// putToFiler names the entry by the last element of the path, so it takes no path that
// ends in a slash.
func TestPutToFilerRefusesADirectoryPath(t *testing.T) {
	s3a, f, volume := newHeaderTestServer(t, "")
	for _, filePath := range []string{"/buckets/b/dir/", "/buckets/b/"} {
		r := httptest.NewRequest(http.MethodPut, filePath, strings.NewReader("body"))
		_, code, _ := s3a.putToFiler(r, filePath, r.Body, "b", "", 1, 0, nil, false, "")
		require.Equal(t, s3err.ErrEntityTooLarge, code, filePath)
	}
	require.Zero(t, volume.storedCount())
	require.Empty(t, f.entries)
}
