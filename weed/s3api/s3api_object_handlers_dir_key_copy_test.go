package s3api

import (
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

// A copy onto a "dir/" key wrote the object's entry under an empty name in the
// directory "dir": the destination came out an empty directory and the copied
// data was lost. It is refused before anything is written.
func TestCopyOntoDirectoryKeyIsRefused(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningEnabled} {
		t.Run("versioning="+versioning, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, versioning)
			filer.mu.Lock()
			filer.entries["/buckets/b/q"] = objectQ()
			filer.mu.Unlock()

			rr := copyInBucketB(s3a, "q", "s/")

			requireS3Error(t, rr, s3err.ErrNotImplemented)
			filer.mu.Lock()
			defer filer.mu.Unlock()
			for key := range filer.entries {
				require.False(t, strings.HasPrefix(key, "/buckets/b/s"), "the copy wrote %s", key)
			}
			require.Zero(t, filer.stores, "the copy stored an entry")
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
