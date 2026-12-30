package s3api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

var (
	targetTime     = time.Date(2026, 5, 4, 3, 2, 1, 0, time.UTC)
	versioningKept = []string{"", s3_constants.VersioningEnabled, s3_constants.VersioningSuspended}
)

func targetEntry(name, etag string) *filer_pb.Entry {
	return &filer_pb.Entry{Name: name,
		Attributes: &filer_pb.FuseAttributes{FileSize: 5, Mtime: targetTime.Unix()},
		Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte(etag), s3_constants.ExtVersionIdKey: []byte("null")}}
}

// newDeleteTargetServer has the object k of 5 bytes, which is stored at path, in
// a bucket with that versioning.
func newDeleteTargetServer(t *testing.T, versioning string) (f *ambiguousPutFiler, s3a *S3ApiServer, path string) {
	t.Helper()
	f, s3a = newVersionedPutFiler(t)
	s3a.iam = &IdentityAccessManagement{}
	filerAddr := s3a.option.Filers[0]
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)
	s3a.newObjectWriteLock = func(bucket, object string) (objectWriteLock, error) { return noopObjectWriteLock{}, nil }

	f.mu.Lock()
	defer f.mu.Unlock()
	pointer := f.entries["/buckets/b/k.versions"]
	path = "/buckets/b/k.versions/" + string(pointer.Extended[s3_constants.ExtLatestVersionFileNameKey])
	if versioning == s3_constants.VersioningEnabled {
		f.entries[path].Attributes = targetEntry("", "").Attributes
		return f, s3a, path
	}
	delete(f.entries, path)
	f.entries["/buckets/b/k"] = targetEntry("k", "abc123")
	if versioning == "" {
		delete(f.entries, "/buckets/b/k.versions")
		delete(f.entries["/buckets/b"].Extended, s3_constants.ExtVersioningKey)
	} else {
		f.entries["/buckets/b"].Extended[s3_constants.ExtVersioningKey] = []byte(versioning)
		pointer.Extended = map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")}
	}
	return f, s3a, "/buckets/b/k"
}

type deleteOf struct{ key, versionId, ifMatch, size, lastModified string }

// send deletes with DeleteObject, or with DeleteObjects, and returns the error
// code, or nothing.
func (d deleteOf) send(t *testing.T, s3a *S3ApiServer, batch bool) string {
	t.Helper()
	if batch {
		response := batchDeleteObjects(t, s3a, ObjectIdentifier{Key: d.key, VersionId: d.versionId, ETag: d.ifMatch, Size: d.size, LastModifiedTime: d.lastModified})
		if len(response.Errors) > 0 {
			return response.Errors[0].Code
		}
		require.Len(t, response.DeletedObjects, 1)
		return ""
	}
	r := httptest.NewRequest(http.MethodDelete, "/b/"+d.key+"?versionId="+d.versionId, nil)
	for name, value := range map[string]string{s3_constants.IfMatch: d.ifMatch, s3_constants.AmzIfMatchSize: d.size, s3_constants.AmzIfMatchLastModifiedTime: d.lastModified} {
		if value != "" {
			r.Header.Set(name, value)
		}
	}
	w := httptest.NewRecorder()
	s3a.DeleteObjectHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": d.key}))
	if w.Code == http.StatusNoContent {
		return ""
	}
	_, code, _ := strings.Cut(w.Body.String(), "<Code>")
	code, _, _ = strings.Cut(code, "</Code>")
	return code
}

// deleted tells whether a GET of k would find nothing.
func deletedK(f *ambiguousPutFiler, path string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if pointer := f.entries["/buckets/b/k.versions"]; pointer != nil {
		name := string(pointer.Extended[s3_constants.ExtLatestVersionFileNameKey])
		if latest := f.entries["/buckets/b/k.versions/"+name]; latest != nil && string(latest.Extended[s3_constants.ExtDeleteMarkerKey]) == "true" {
			return true
		}
	}
	return f.entries[path] == nil
}

// A delete that names the size or the time of its object must not delete another
// one.
func TestDeleteChecksSizeAndTimeOfItsObject(t *testing.T) {
	date, otherDate := targetTime.Format(http.TimeFormat), targetTime.Add(-time.Second).Format(http.TimeFormat)
	for _, tc := range []struct {
		deleteOf
		want string
	}{
		{deleteOf{size: "5"}, ""},
		{deleteOf{lastModified: date}, ""},
		{deleteOf{size: "5", lastModified: date, ifMatch: `"abc123"`}, ""},
		{deleteOf{size: "5", ifMatch: "*"}, ""},
		{deleteOf{size: "6"}, "PreconditionFailed"},
		{deleteOf{size: "0"}, "PreconditionFailed"},
		{deleteOf{lastModified: otherDate}, "PreconditionFailed"},
		{deleteOf{size: "5", lastModified: otherDate}, "PreconditionFailed"},
		{deleteOf{size: "6", lastModified: date}, "PreconditionFailed"},
		{deleteOf{size: "5", ifMatch: `"def456"`}, "PreconditionFailed"},
		{deleteOf{size: "five"}, "InvalidArgument"},
		{deleteOf{lastModified: "yesterday"}, "InvalidArgument"},
	} {
		for _, versioning := range versioningKept {
			for _, byVersion := range []bool{false, true} {
				for _, batch := range []bool{false, true} {
					if byVersion && versioning == "" {
						continue
					}
					t.Run(fmt.Sprintf("%+v/%s/version=%v/batch=%v", tc.deleteOf, versioning, byVersion, batch), func(t *testing.T) {
						f, s3a, path := newDeleteTargetServer(t, versioning)
						d := tc.deleteOf
						d.key = "k"
						if byVersion {
							d.versionId = "null"
							if _, id, found := strings.Cut(path, "/v_"); found {
								d.versionId = id
							}
						}
						require.Equal(t, tc.want, d.send(t, s3a, batch))
						require.Equal(t, tc.want == "", deletedK(f, path))
					})
				}
			}
		}
	}
}

// A missing object has no size to compare. As there is nothing to delete, the
// delete of an unversioned key is done then: what is stored under the key at the
// same time is not what the caller meant.
func TestDeleteOfAMissingTarget(t *testing.T) {
	for _, versioning := range versioningKept {
		for _, batch := range []bool{false, true} {
			f, s3a, _ := newDeleteTargetServer(t, versioning)
			writes := 0
			f.mu.Lock()
			f.txnCheck = func(*filer_pb.ObjectTransactionRequest) { writes++ }
			f.mu.Unlock()
			require.Empty(t, deleteOf{key: "none", size: "5"}.send(t, s3a, batch), "%s, batch %v", versioning, batch)
			if versioning == "" {
				require.Zero(t, writes)
			}
			want := "PreconditionFailed"
			if batch {
				want = "NoSuchKey"
			}
			require.Equal(t, want, deleteOf{key: "none2", size: "5", ifMatch: `"abc123"`}.send(t, s3a, batch))
		}
	}
}

// An object whose current version is a delete marker has neither the size nor the
// time that the caller expects.
func TestDeleteTargetIsNoDeleteMarker(t *testing.T) {
	_, s3a, _ := newDeleteTargetServer(t, s3_constants.VersioningEnabled)
	require.Empty(t, deleteOf{key: "k", size: "5"}.send(t, s3a, false))
	require.Equal(t, "PreconditionFailed", deleteOf{key: "k", size: "5"}.send(t, s3a, false))
}

// The object is overwritten between the check and the delete.
func TestDeleteKeepsWhatReplacedItsTarget(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningSuspended} {
		for _, batch := range []bool{false, true} {
			f, s3a, path := newDeleteTargetServer(t, versioning)
			f.mu.Lock()
			f.txnCheck = func(*filer_pb.ObjectTransactionRequest) { f.entries[path] = targetEntry("k", "def456") }
			f.mu.Unlock()
			require.Equal(t, "PreconditionFailed", deleteOf{key: "k", size: "5"}.send(t, s3a, batch), "%s, batch %v", versioning, batch)
			require.False(t, deletedK(f, path))
		}
	}
}
