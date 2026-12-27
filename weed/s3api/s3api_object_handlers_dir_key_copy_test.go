package s3api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func copyInBucketB(s3a *S3ApiServer, src, dst string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPut, "/b/"+dst, nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": dst})
	req.Header.Set("X-Amz-Copy-Source", "/b/"+src)
	rr := httptest.NewRecorder()
	s3a.CopyObjectHandler(rr, req)
	return rr
}

func objectQ() *filer_pb.Entry {
	return &filer_pb.Entry{Name: "q", Content: []byte("object q"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 8, Mime: "text/plain"},
		Extended:   map[string][]byte{S3TAG_PREFIX + "k": []byte("v")}}
}

func requireS3Error(t *testing.T, rr *httptest.ResponseRecorder, code s3err.ErrorCode) {
	t.Helper()
	apiErr := s3err.GetAPIError(code)
	require.Equal(t, apiErr.HTTPStatusCode, rr.Code, rr.Body.String())
	require.Contains(t, rr.Body.String(), "<Code>"+apiErr.Code+"</Code>")
}

// The key "q/" names a directory. Its lookup joins an empty name onto "q", so
// with only the object q stored, a copy from "q/" read q and stored q's data
// under the destination. A versioned bucket already answered NoSuchKey; now the
// others do too.
func TestCopyFromDirectoryKeyOfAFileIsNoSuchKey(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningSuspended} {
		t.Run("versioning="+versioning, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, versioning)
			filer.mu.Lock()
			filer.entries["/buckets/b/q"] = objectQ()
			filer.mu.Unlock()

			rr := copyInBucketB(s3a, "q/", "r")

			requireS3Error(t, rr, s3err.ErrNoSuchKey)
			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.NotContains(t, filer.entries, "/buckets/b/r")
		})
	}
}

// The same lookup answered other reads of "q/" with the object q, such as its
// tags.
func TestGetTaggingOfDirectoryKeyOfAFileIsNoSuchKey(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/q"] = objectQ()
	filer.mu.Unlock()

	req := httptest.NewRequest(http.MethodGet, "/b/q/?tagging", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "q/"})
	rr := httptest.NewRecorder()
	s3a.GetObjectTaggingHandler(rr, req)

	requireS3Error(t, rr, s3err.ErrNoSuchKey)
}

// A copy onto a "dir/" key stores a marker with the source's bytes and metadata.
// A source larger than a marker holds is refused before anything is written.
func TestCopyOntoDirectoryKeyStoresAMarker(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningEnabled} {
		for name, size := range map[string]int{"fits": 8, "too large": maxDirectoryMarkerContentSize + 1} {
			t.Run(name+" versioning="+versioning, func(t *testing.T) {
				s3a, filer, _ := newHeaderTestServer(t, versioning)
				source := objectQ()
				source.Content = bytes.Repeat([]byte("q"), size)
				source.Attributes.FileSize = uint64(size)
				source.Extended["X-Amz-Meta-Color"] = []byte("blue")
				filer.mu.Lock()
				filer.entries["/buckets/b/q"] = source
				filer.mu.Unlock()

				rr := copyInBucketB(s3a, "q", "s/")

				filer.mu.Lock()
				defer filer.mu.Unlock()
				if size > maxDirectoryMarkerContentSize {
					requireS3Error(t, rr, s3err.ErrNotImplemented)
					for key := range filer.entries {
						require.False(t, strings.HasPrefix(key, "/buckets/b/s"), "the copy wrote %s", key)
					}
					return
				}
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
				marker := filer.entries["/buckets/b/s"]
				require.NotNil(t, marker)
				require.True(t, marker.IsDirectory)
				require.Equal(t, source.Content, marker.Content)
				require.Equal(t, "text/plain", marker.Attributes.Mime)
				require.Equal(t, "blue", string(marker.Extended["X-Amz-Meta-Color"]))
				require.Equal(t, "v", string(marker.Extended[S3TAG_PREFIX+"k"]))
				require.NotContains(t, filer.entries, "/buckets/b/s/")
			})
		}
	}
}

// A copy from a "dir/" marker stores its bytes and metadata, as an object or as
// another marker, and MetadataDirective REPLACE takes the request's instead.
func TestCopyFromDirectoryMarker(t *testing.T) {
	replace := map[string]string{s3_constants.AmzUserMetaDirective: DirectiveReplace, "X-Amz-Meta-Color": "red"}
	for name, tc := range map[string]struct {
		versioning  string
		source      string
		destination string
		headers     map[string]string
		wantColor   string
	}{
		"to an object":                      {destination: "r", wantColor: "blue"},
		"to a marker":                       {destination: "r/", wantColor: "blue"},
		"to a marker replacing metadata":    {destination: "r/", wantColor: "red", headers: replace},
		"to a marker in a versioned bucket": {versioning: s3_constants.VersioningEnabled, destination: "r/", wantColor: "blue"},
		"as the null version":               {versioning: s3_constants.VersioningEnabled, source: "?versionId=null", destination: "r/", wantColor: "blue"},
		"to itself replacing metadata":      {destination: "d/", wantColor: "red", headers: replace},
		"to itself as the null version":     {source: "?versionId=null", destination: "d/", wantColor: "red", headers: replace},
	} {
		t.Run(name, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, tc.versioning)
			filer.mu.Lock()
			filer.entries["/buckets/b/d"] = &filer_pb.Entry{Name: "d", IsDirectory: true, Content: []byte("marker d"),
				Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Mime: "application/x-directory"},
				Extended:   map[string][]byte{"X-Amz-Meta-Color": []byte("blue")}}
			filer.mu.Unlock()

			req := httptest.NewRequest(http.MethodPut, "/b/"+tc.destination, nil)
			req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": tc.destination})
			req.Header.Set("X-Amz-Copy-Source", "/b/d/"+tc.source)
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			rr := httptest.NewRecorder()
			s3a.CopyObjectHandler(rr, req)

			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			filer.mu.Lock()
			defer filer.mu.Unlock()
			copied := filer.entries["/buckets/b/"+strings.TrimSuffix(tc.destination, "/")]
			require.NotNil(t, copied)
			require.Equal(t, strings.HasSuffix(tc.destination, "/"), copied.IsDirectory)
			require.Equal(t, "marker d", string(copied.Content))
			require.Equal(t, tc.wantColor, string(copied.Extended["X-Amz-Meta-Color"]))
			require.True(t, filer.entries["/buckets/b/d"].IsDirectory, "the source stays a marker")
		})
	}
}

// A copy to a key without the slash still works, from the object and from a
// directory holding the object (a prefix object).
func TestCopyBesideDirectoryKeysStillWorks(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/q"] = objectQ()
	filer.entries["/buckets/b/p"] = &filer_pb.Entry{Name: "p", IsDirectory: true, Content: []byte("object p"),
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), FileSize: 8, Mime: "text/plain"},
		Extended:   map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")}}
	filer.mu.Unlock()

	for src, want := range map[string]string{"q": "object q", "p": "object p"} {
		rr := copyInBucketB(s3a, src, src+"-copy")
		require.Equal(t, http.StatusOK, rr.Code, "%s: %s", src, rr.Body.String())
		filer.mu.Lock()
		require.Equal(t, want, string(filer.entries["/buckets/b/"+src+"-copy"].GetContent()), src)
		filer.mu.Unlock()
	}
}

// UploadPartCopy reads such an object as CopyObject does; clients copy a large
// one in parts. The directory key next to it is still no source.
func TestCopyObjectPartFromAPrefixObject(t *testing.T) {
	for source, want := range map[string]s3err.ErrorCode{keepAliveObject: s3err.ErrNone, keepAliveObject + "/": s3err.ErrNoSuchKey} {
		t.Run(source, func(t *testing.T) {
			s3a, filer, copies := keepAliveCopyServer(t, time.Minute, "", func() error { return nil })
			object := filer.entries["/buckets/"+keepAliveSrc+"/"+keepAliveObject]
			object.IsDirectory = true
			object.Attributes.FileMode = uint32(os.ModeDir | 0755)
			object.MarkPrefixObject()

			req := partCopyRequest(s3a, filer, nil)
			req.Header.Set("X-Amz-Copy-Source", "/"+keepAliveSrc+"/"+source)
			rr := httptest.NewRecorder()
			s3a.CopyObjectPartHandler(rr, req)

			if want != s3err.ErrNone {
				requireS3Error(t, rr, want)
				return
			}
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.EqualValues(t, 1, copies.Load(), "the object's data was not copied")
		})
	}
}

// The directory p holds the object p once keys are nested under it. "p/" names
// the directory, not that object, so a copy from "p/" has no source to copy.
func TestCopyFromDirectoryKeyOfAPrefixObjectIsNoSuchKey(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/p"] = &filer_pb.Entry{Name: "p", IsDirectory: true, Content: []byte("object p"),
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), FileSize: 8, Mime: "text/plain"},
		Extended:   map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")}}
	filer.mu.Unlock()

	rr := copyInBucketB(s3a, "p/", "r")

	requireS3Error(t, rr, s3err.ErrNoSuchKey)
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.NotContains(t, filer.entries, "/buckets/b/r")
}

// A filer that fails the lookup of the marker does not make it a missing key.
func TestCopyFromDirectoryMarkerReportsAFailedLookup(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, s3_constants.VersioningEnabled)
	filer.mu.Lock()
	filer.lookupErr, filer.lookupFailKey = status.Error(codes.Unavailable, "filer unavailable"), "/buckets/b/d"
	filer.mu.Unlock()

	requireS3Error(t, copyInBucketB(s3a, "d/", "r/"), s3err.ErrServiceUnavailable)
}
