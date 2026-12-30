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
		{deleteOf{lastModified: "2026-05-04T03:02:01.000Z"}, ""},
		{deleteOf{size: "5", lastModified: date, ifMatch: `"abc123"`}, ""},
		{deleteOf{size: "5", ifMatch: `"def456", "abc123"`}, ""},
		{deleteOf{size: "5", ifMatch: "*"}, ""},
		{deleteOf{size: "6"}, "PreconditionFailed"},
		{deleteOf{size: "0"}, "PreconditionFailed"},
		{deleteOf{lastModified: otherDate}, "PreconditionFailed"},
		{deleteOf{size: "5", lastModified: otherDate}, "PreconditionFailed"},
		{deleteOf{size: "6", lastModified: date}, "PreconditionFailed"},
		{deleteOf{size: "5", ifMatch: `"def456"`}, "PreconditionFailed"},
		{deleteOf{size: "five"}, "InvalidArgument"},
		{deleteOf{size: "-1"}, "InvalidArgument"},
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
// delete is done then, without a delete marker: what is stored under the key at
// the same time is not what the caller meant.
func TestDeleteOfAMissingTarget(t *testing.T) {
	for _, versioning := range versioningKept {
		for _, batch := range []bool{false, true} {
			f, s3a, _ := newDeleteTargetServer(t, versioning)
			writes := 0
			f.mu.Lock()
			f.txnCheck = func(*filer_pb.ObjectTransactionRequest) { writes++ }
			f.mu.Unlock()
			f.mu.Lock()
			f.entries["/buckets/b/dir"] = &filer_pb.Entry{Name: "dir", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
			f.entries["/buckets/b/dir/x"] = targetEntry("x", "abc123")
			// the key "marker/", and the key "o.versions/x" of a user
			f.entries["/buckets/b/marker"] = &filer_pb.Entry{Name: "marker", IsDirectory: true, Content: []byte("5byte"),
				Attributes: &filer_pb.FuseAttributes{Mtime: targetTime.Unix(), Mime: "application/x-directory"}}
			f.entries["/buckets/b/o.versions"] = &filer_pb.Entry{Name: "o.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
			f.mu.Unlock()
			missing := []deleteOf{{key: "none/", size: "5"}, {key: "dir/", size: "0"}, {key: "dir/x/", size: "5"},
				{key: "none", size: "5"}, {key: "dir", size: "5"}, {key: "dir", size: "0"}, {key: "marker", size: "5"}}
			if versioning != "" {
				missing = append(missing, deleteOf{key: "k", size: "5", versionId: generateVersionId(true)}, deleteOf{key: "dir", size: "0", versionId: "null"})
			}
			for _, d := range missing {
				require.Empty(t, d.send(t, s3a, batch), "%s, batch %v, %+v", versioning, batch, d)
				require.Zero(t, writes, "%s, batch %v, %+v", versioning, batch, d)
			}
			require.False(t, deletedK(f, "/buckets/b/marker"))
			// the lookup may tidy up "o.versions", but no delete marker is written there
			require.Empty(t, deleteOf{key: "o", size: "5"}.send(t, s3a, batch))
			f.mu.Lock()
			for path := range f.entries {
				require.NotContains(t, path, "/o.versions/v_")
			}
			f.mu.Unlock()
			want := "PreconditionFailed"
			if batch {
				want = "NoSuchKey"
			}
			require.Equal(t, want, deleteOf{key: "none2", size: "5", ifMatch: `"abc123"`}.send(t, s3a, batch))
		}
	}
}

// The filer that answers for an owner that is gone may not have the object yet, so
// the delete must not succeed as if there were none.
func TestDeleteOfATargetMissingBesideItsOwner(t *testing.T) {
	for _, versioning := range versioningKept {
		for _, batch := range []bool{false, true} {
			_, s3a, _ := newDeleteTargetServer(t, versioning)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{"127.0.0.1:1.1"}, 2)
			for _, key := range []string{"none", "none/"} {
				require.Equal(t, "ServiceUnavailable", deleteOf{key: key, size: "5"}.send(t, s3a, batch), "%s, batch %v, %s", versioning, batch, key)
			}
			s3a.objectWriteLockClient.SetRing(s3a.option.Filers, 3)
			require.Empty(t, deleteOf{key: "none", size: "5"}.send(t, s3a, batch), "%s, batch %v", versioning, batch)
		}
	}
}

// A delete marker has neither a size nor a time, as the current version and as
// the version that the request names.
func TestDeleteTargetIsNoDeleteMarker(t *testing.T) {
	for _, versioning := range versioningKept[1:] {
		for _, batch := range []bool{false, true} {
			f, s3a, _ := newDeleteTargetServer(t, versioning)
			require.Empty(t, deleteOf{key: "k"}.send(t, s3a, batch))
			f.mu.Lock()
			marker := strings.TrimPrefix(string(f.entries["/buckets/b/k.versions"].Extended[s3_constants.ExtLatestVersionFileNameKey]), "v_")
			f.mu.Unlock()
			for _, versionId := range []string{"", marker} {
				for _, size := range []string{"5", "0"} {
					require.Equal(t, "PreconditionFailed", deleteOf{key: "k", versionId: versionId, size: size}.send(t, s3a, batch), "%s, batch %v, version %q", versioning, batch, versionId)
				}
			}
			require.Empty(t, deleteOf{key: "k", versionId: marker}.send(t, s3a, batch))
			f.mu.Lock()
			require.Nil(t, f.entries["/buckets/b/k.versions/v_"+marker])
			f.mu.Unlock()
		}
	}
}

// The body of a "dir/" key is in the entry of the directory, without a size.
func TestDeleteChecksTheSizeOfADirectoryKey(t *testing.T) {
	for _, versioning := range versioningKept {
		for _, versionId := range []string{"", "null"} {
			for _, batch := range []bool{false, true} {
				f, s3a, _ := newDeleteTargetServer(t, versioning)
				f.mu.Lock()
				f.entries["/buckets/b/dir"] = &filer_pb.Entry{Name: "dir", IsDirectory: true, Content: []byte("5byte"),
					Attributes: &filer_pb.FuseAttributes{Mtime: targetTime.Unix(), Mime: "application/x-directory"},
					Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("abc123")}}
				f.mu.Unlock()
				if versionId != "" && versioning != "" {
					// "dir" has no null version, whatever "dir/" has
					require.Equal(t, "PreconditionFailed", deleteOf{key: "dir", versionId: versionId, ifMatch: `"abc123"`}.send(t, s3a, batch), "%s, batch %v", versioning, batch)
				}
				require.Equal(t, "PreconditionFailed", deleteOf{key: "dir/", versionId: versionId, size: "0"}.send(t, s3a, batch), "%s, batch %v, version %q", versioning, batch, versionId)
				require.False(t, deletedK(f, "/buckets/b/dir"))
				require.Empty(t, deleteOf{key: "dir/", versionId: versionId, size: "5", lastModified: targetTime.Format(http.TimeFormat)}.send(t, s3a, batch), "%s, batch %v, version %q", versioning, batch, versionId)
				require.True(t, deletedK(f, "/buckets/b/dir"), "%s, batch %v, version %q", versioning, batch, versionId)
			}
		}
	}
}

// A larger body of a "dir/" key is a version, and what the entry of the directory
// has is an older one then, or nothing. It stays so once versioning is suspended.
func TestDeleteChecksTheVersionThatADirectoryKeyHolds(t *testing.T) {
	large := largeBody(2200)
	for _, versioning := range versioningKept[1:] {
		for _, olderMarker := range []bool{false, true} {
			for _, batch := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/marker=%v/batch=%v", versioning, olderMarker, batch), func(t *testing.T) {
					s3a, _ := newVersionedDirKeyServer(t)
					if olderMarker {
						putDirKeyBody(t, s3a, "dir/", "small")
					}
					version := putDirKeyBody(t, s3a, "dir/", large)
					s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
					for _, size := range []string{"5", "0"} {
						require.Equal(t, "PreconditionFailed", deleteOf{key: "dir/", size: size}.send(t, s3a, batch))
					}
					requireDirKeyReads(t, s3a, "dir/", "", large, version)
					require.Empty(t, deleteOf{key: "dir/", size: "2200"}.send(t, s3a, batch))
					require.Equal(t, http.StatusNotFound, dirKeyRequest(t, s3a.GetObjectHandler, http.MethodGet, "dir/", "", "").Code)
				})
			}
		}
	}
}

// Another delete puts a delete marker in the place of the null version between the
// check and the delete. It is not what the condition was about.
func TestDeleteKeepsTheDeleteMarkerThatReplacedItsTarget(t *testing.T) {
	const marker = "/buckets/b/k.versions/v_null"
	for _, batch := range []bool{false, true} {
		f, s3a, path := newDeleteTargetServer(t, s3_constants.VersioningSuspended)
		lookups := 0
		f.mu.Lock()
		f.beforeLookup = func(key string) {
			if key != path {
				return
			}
			if lookups++; lookups == 2 {
				delete(f.entries, path)
				f.entries[marker] = &filer_pb.Entry{Name: "v_null", Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					s3_constants.ExtVersionIdKey: []byte("null"), s3_constants.ExtDeleteMarkerKey: []byte("true")}}
			}
		}
		f.mu.Unlock()
		require.Equal(t, "PreconditionFailed", deleteOf{key: "k", versionId: "null", size: "5"}.send(t, s3a, batch), "batch %v", batch)
		require.Greater(t, lookups, 1, "batch %v", batch)
		f.mu.Lock()
		require.NotNil(t, f.entries[marker], "batch %v", batch)
		f.mu.Unlock()
	}
}

// Something else is stored under the key between the check and the delete.
func TestDeleteKeepsWhatReplacedItsTarget(t *testing.T) {
	date := targetTime.Format(http.TimeFormat)
	for _, tc := range []struct {
		deleteOf
		etag string
		want string
	}{
		{deleteOf{size: "5"}, "def456", "PreconditionFailed"},
		{deleteOf{size: "5", ifMatch: `"abc123", "def456"`}, "def456", "PreconditionFailed"},
		{deleteOf{lastModified: date}, "abc123", "PreconditionFailed"}, // the same content, later
		{deleteOf{size: "5"}, "abc123", ""},
		{deleteOf{size: "5", versionId: "null"}, "def456", "PreconditionFailed"},
		{deleteOf{lastModified: date, versionId: "null"}, "abc123", "PreconditionFailed"},
		{deleteOf{ifMatch: `"abc123"`, versionId: "null"}, "def456", "PreconditionFailed"},
		{deleteOf{size: "5", versionId: "null"}, "abc123", ""},
	} {
		for _, versioning := range versioningKept {
			if tc.versionId != "" && versioning != s3_constants.VersioningSuspended {
				continue
			}
			for _, batch := range []bool{false, true} {
				f, s3a, path := newDeleteTargetServer(t, versioning)
				replaced := false
				f.mu.Lock()
				f.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
					if replaced {
						return
					}
					replaced = true
					entry := targetEntry("k", tc.etag)
					entry.Attributes.Mtime++
					if versioning == s3_constants.VersioningEnabled {
						id := generateVersionId(true)
						entry.Name, entry.Extended[s3_constants.ExtVersionIdKey] = "v_"+id, []byte(id)
						path = "/buckets/b/k.versions/v_" + id
						pointer := f.entries["/buckets/b/k.versions"].Extended
						pointer[s3_constants.ExtLatestVersionIdKey], pointer[s3_constants.ExtLatestVersionFileNameKey] = []byte(id), []byte("v_"+id)
					}
					f.entries[path] = entry
				}
				f.mu.Unlock()
				d := tc.deleteOf
				d.key = "k"
				require.Equal(t, tc.want, d.send(t, s3a, batch), "%+v by %s, %s, batch %v", d, tc.etag, versioning, batch)
				require.True(t, replaced)
				if tc.want == "" && versioning == s3_constants.VersioningEnabled {
					// the version is newer than the delete marker, and stays current
					require.False(t, deletedK(f, path), "%+v by %s, %s, batch %v", d, tc.etag, versioning, batch)
					f.mu.Lock()
					latest := string(f.entries["/buckets/b/k.versions"].Extended[s3_constants.ExtLatestVersionFileNameKey])
					f.mu.Unlock()
					require.Equal(t, path, "/buckets/b/k.versions/"+latest)
					continue
				}
				require.Equal(t, tc.want == "", deletedK(f, path), "%+v by %s, %s, batch %v", d, tc.etag, versioning, batch)
			}
		}
	}
}
