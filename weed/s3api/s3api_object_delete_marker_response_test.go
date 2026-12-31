package s3api

import (
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
)

func TestWriteDeleteMarkerResponse(t *testing.T) {
	s3a := &S3ApiServer{}
	entry := &filer_pb.Entry{
		Name:       "v_marker",
		Attributes: &filer_pb.FuseAttributes{Mtime: 784111777},
		Extended:   map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true")},
	}
	for _, tc := range []struct {
		name, requestedVersionId string
		status                   int
		lastModified             string
		allow                    string
	}{
		{"current version", "", http.StatusNotFound, "", ""},
		{"marker by versionId", "marker", http.StatusMethodNotAllowed, "Sun, 06 Nov 1994 08:49:37 GMT", "DELETE"},
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			w := httptest.NewRecorder()
			s3a.writeDeleteMarkerResponse(w, httptest.NewRequest(method, "/bucket/object", nil), "bucket", "object", "TestHandler", entry, "marker", tc.requestedVersionId)
			if w.Code != tc.status {
				t.Errorf("%s %s: status %d, want %d", tc.name, method, w.Code, tc.status)
			}
			if got := w.Header().Get(s3_constants.AmzDeleteMarker); got != "true" {
				t.Errorf("%s %s: %s = %q, want true", tc.name, method, s3_constants.AmzDeleteMarker, got)
			}
			if got := w.Header().Get("x-amz-version-id"); got != "marker" {
				t.Errorf("%s %s: x-amz-version-id = %q, want marker", tc.name, method, got)
			}
			if got := w.Header().Get("Last-Modified"); got != tc.lastModified {
				t.Errorf("%s %s: Last-Modified = %q, want %q", tc.name, method, got, tc.lastModified)
			}
			if got := w.Header().Get("Allow"); got != tc.allow {
				t.Errorf("%s %s: Allow = %q, want %q", tc.name, method, got, tc.allow)
			}
		}
	}
}

func TestWriteDeleteMarkerResponseAnonymous(t *testing.T) {
	s3a, _ := newAnonymousReadTestServer(t)
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:ListBucket","Resource":"arn:aws:s3:::b"}]}`))
	entry := anonymousReadEntry(anonymousReadGrant("READ"))
	entry.Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
	for _, query := range []string{"", "?versionId=m"} {
		r := mux.SetURLVars(httptest.NewRequest(http.MethodGet, "/b/o"+query, nil), map[string]string{"bucket": "b", "object": "o"})
		r, deferred := s3a.deferAnonymousObjectRead(r, s3_constants.ACTION_READ, "b", "o")
		require.True(t, deferred)
		w := httptest.NewRecorder()
		s3a.writeDeleteMarkerResponse(w, r, "b", "o", "TestHandler", entry, "m", r.URL.Query().Get("versionId"))
		require.Equal(t, http.StatusNotFound, w.Code, query)
		require.Empty(t, w.Header().Get(s3_constants.AmzDeleteMarker), query)
		require.Empty(t, w.Header().Get("x-amz-version-id"), query)
	}
}

func TestWriteConditionalCheckErrorDeleteMarker(t *testing.T) {
	s3a := &S3ApiServer{}
	marker := &filer_pb.Entry{
		Name:     "v_marker",
		Extended: map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true"), s3_constants.ExtVersionIdKey: []byte("marker")},
	}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		w := httptest.NewRecorder()
		s3a.writeConditionalCheckError(w, httptest.NewRequest(method, "/bucket/object", nil), "bucket", "object", "TestHandler", ConditionalHeaderResult{ErrorCode: s3err.ErrNoSuchKey, DeleteMarker: marker})
		require.Equal(t, http.StatusNotFound, w.Code, method)
		require.Equal(t, "true", w.Header().Get(s3_constants.AmzDeleteMarker), method)
		require.Equal(t, "marker", w.Header().Get("x-amz-version-id"), method)
	}

	w := httptest.NewRecorder()
	s3a.writeConditionalCheckError(w, httptest.NewRequest(http.MethodGet, "/bucket/object", nil), "bucket", "object", "TestHandler", ConditionalHeaderResult{ErrorCode: s3err.ErrNoSuchKey})
	require.Equal(t, http.StatusNotFound, w.Code)
	require.Empty(t, w.Header().Get(s3_constants.AmzDeleteMarker))
}

func TestWriteConditionalCheckErrorDeleteMarkerVersionFromName(t *testing.T) {
	s3a := &S3ApiServer{}
	id := generateVersionId(true)
	marker := &filer_pb.Entry{
		Name:     "v_" + id,
		Extended: map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true")},
	}
	w := httptest.NewRecorder()
	s3a.writeConditionalCheckError(w, httptest.NewRequest(http.MethodGet, "/bucket/object", nil), "bucket", "object", "TestHandler", ConditionalHeaderResult{ErrorCode: s3err.ErrNoSuchKey, DeleteMarker: marker})
	require.Equal(t, http.StatusNotFound, w.Code)
	require.Equal(t, id, w.Header().Get("x-amz-version-id"))
}

func newDeleteMarkerTestServer(t *testing.T) *S3ApiServer {
	t.Helper()
	f := &anonymousReadFiler{entries: map[string]*filer_pb.Entry{
		"/buckets/b/o.versions": {
			Name:        "o.versions",
			IsDirectory: true,
			Attributes:  &filer_pb.FuseAttributes{Mtime: 784111700},
			Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte("marker"),
				s3_constants.ExtLatestVersionFileNameKey: []byte("v_marker"),
			},
		},
		"/buckets/b/o.versions/v_marker": {
			Name:       "v_marker",
			Attributes: &filer_pb.FuseAttributes{Mtime: 784111777},
			Extended: map[string][]byte{
				s3_constants.ExtDeleteMarkerKey: []byte("true"),
				s3_constants.ExtVersionIdKey:    []byte("marker"),
			},
		},
	}}
	s3a := newPutTestServer(t, startFakeFiler(t, f))
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
	return s3a
}

func TestGetHeadDeleteMarker(t *testing.T) {
	for _, tc := range []struct {
		name, query         string
		status              int
		lastModified, allow string
	}{
		{"current marker", "", http.StatusNotFound, "", ""},
		{"marker by versionId", "?versionId=marker", http.StatusMethodNotAllowed, "Sun, 06 Nov 1994 08:49:37 GMT", "DELETE"},
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			t.Run(tc.name+"/"+method, func(t *testing.T) {
				s3a := newDeleteMarkerTestServer(t)
				r := mux.SetURLVars(httptest.NewRequest(method, "/b/o"+tc.query, nil), map[string]string{"bucket": "b", "object": "o"})
				w := httptest.NewRecorder()
				handler := s3a.GetObjectHandler
				if method == http.MethodHead {
					handler = s3a.HeadObjectHandler
				}
				handler(w, r)
				require.Equal(t, tc.status, w.Code)
				require.Equal(t, "true", w.Header().Get(s3_constants.AmzDeleteMarker))
				require.Equal(t, "marker", w.Header().Get("x-amz-version-id"))
				require.Equal(t, tc.lastModified, w.Header().Get("Last-Modified"))
				require.Equal(t, tc.allow, w.Header().Get("Allow"))
			})
		}
	}
}

func TestGetHeadNullDeleteMarker(t *testing.T) {
	f := &anonymousReadFiler{entries: map[string]*filer_pb.Entry{
		"/buckets/b/o.versions": {
			Name:        "o.versions",
			IsDirectory: true,
			Attributes:  &filer_pb.FuseAttributes{Mtime: 784111700},
			Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte("null"),
				s3_constants.ExtLatestVersionFileNameKey: []byte("v_null"),
			},
		},
		"/buckets/b/o.versions/v_null": {
			Name:       "v_null",
			Attributes: &filer_pb.FuseAttributes{Mtime: 784111777},
			Extended: map[string][]byte{
				s3_constants.ExtDeleteMarkerKey: []byte("true"),
				s3_constants.ExtVersionIdKey:    []byte("null"),
			},
		},
	}}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			s3a := newPutTestServer(t, startFakeFiler(t, f))
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})
			r := mux.SetURLVars(httptest.NewRequest(method, "/b/o?versionId=null", nil), map[string]string{"bucket": "b", "object": "o"})
			w := httptest.NewRecorder()
			handler := s3a.GetObjectHandler
			if method == http.MethodHead {
				handler = s3a.HeadObjectHandler
			}
			handler(w, r)
			require.Equal(t, http.StatusMethodNotAllowed, w.Code)
			require.Equal(t, "true", w.Header().Get(s3_constants.AmzDeleteMarker))
			require.Equal(t, "null", w.Header().Get("x-amz-version-id"))
			require.Equal(t, "DELETE", w.Header().Get("Allow"))
		})
	}
}

func TestGetHeadNullVersionAbsent(t *testing.T) {
	s3a := newDeleteMarkerTestServer(t)
	r := mux.SetURLVars(httptest.NewRequest(http.MethodGet, "/b/o?versionId=null", nil), map[string]string{"bucket": "b", "object": "o"})
	w := httptest.NewRecorder()
	s3a.GetObjectHandler(w, r)
	require.Equal(t, http.StatusNotFound, w.Code)
	require.Empty(t, w.Header().Get(s3_constants.AmzDeleteMarker))
}

func TestGetHeadDeleteMarkerConditionalMiss(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			s3a := newDeleteMarkerTestServer(t)
			r := httptest.NewRequest(method, "/b/o", nil)
			r.Header.Set("If-Match", `"no-match"`)
			r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "o"})
			w := httptest.NewRecorder()
			handler := s3a.GetObjectHandler
			if method == http.MethodHead {
				handler = s3a.HeadObjectHandler
			}
			handler(w, r)
			require.Equal(t, http.StatusNotFound, w.Code)
			require.Equal(t, "true", w.Header().Get(s3_constants.AmzDeleteMarker))
			require.Equal(t, "marker", w.Header().Get("x-amz-version-id"))
		})
	}
}

// The routed delete runs on the key's owner even when the gateway's own filer
// has not seen the marker yet, and repoints to the newest version left.
func TestDeleteNullDeleteMarker(t *testing.T) {
	const (
		newer        = "67127da8ee8502364d1a8a3dc0e500e4"
		older        = "67127db000000000000000000000000a"
		legacyNewest = "18f00000000000000000000000000001"
		legacyOlder  = "18e00000000000000000000000000001"
	)
	for _, tc := range []struct {
		name              string
		routed, batchPath bool
		versions          []string // besides the marker, the newest first
	}{
		{"lock path, prior versions", false, false, []string{newer, older}},
		{"lock path, marker only", false, false, nil},
		{"routed, prior versions", true, false, []string{newer, older}},
		{"routed, marker only", true, false, nil},
		{"routed, newest version legacy", true, false, []string{legacyNewest, newer, older}},
		{"routed batch path, prior versions", true, true, []string{newer, older}},
		{"routed batch path, marker only", true, true, nil},
		{"lock path, mixed formats", false, false, []string{legacyNewest, newer, legacyOlder}},
		{"routed, legacy versions", true, false, []string{legacyNewest, legacyOlder}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
			f.put("/buckets/b", &filer_pb.Entry{Name: "o.versions", IsDirectory: true, Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte("null"),
				s3_constants.ExtLatestVersionFileNameKey: []byte("v_null"),
			}})
			f.put("/buckets/b/o.versions", &filer_pb.Entry{Name: "v_null", Attributes: &filer_pb.FuseAttributes{Mtime: 784111777}, Extended: map[string][]byte{
				s3_constants.ExtDeleteMarkerKey: []byte("true"),
				s3_constants.ExtVersionIdKey:    []byte("null"),
			}})
			for _, id := range tc.versions {
				f.put("/buckets/b/o.versions", &filer_pb.Entry{Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{Mtime: 784111700}, Extended: map[string][]byte{
					s3_constants.ExtVersionIdKey: []byte(id),
				}})
			}
			addr := startFakeFiler(t, f)
			s3a := newPutTestServer(t, addr)
			if tc.routed {
				stale := startFakeFiler(t, &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}})
				s3a = newPutTestServer(t, stale)
				s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, stale)
				s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
			}
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})

			r := mux.SetURLVars(httptest.NewRequest(http.MethodDelete, "/b/o?versionId=null", nil), map[string]string{"bucket": "b", "object": "o"})
			if tc.batchPath {
				result, code := s3a.deleteVersionedObject(r, "b", "o", "null", s3_constants.VersioningSuspended, nil)
				require.Equal(t, s3err.ErrNone, code)
				require.True(t, result.deleteMarker)
				require.Equal(t, "null", result.versionId)
			} else {
				w := httptest.NewRecorder()
				s3a.DeleteObjectHandler(w, r)
				require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
				require.Equal(t, "true", w.Header().Get(s3_constants.AmzDeleteMarker))
				require.Equal(t, "null", w.Header().Get("x-amz-version-id"))
			}
			require.Nil(t, f.entries["/buckets/b/o.versions"]["v_null"])
			versions := f.entries["/buckets/b"]["o.versions"]
			if len(tc.versions) == 0 {
				require.Nil(t, versions)
				return
			}
			require.NotNil(t, versions)
			require.Equal(t, tc.versions[0], string(versions.Extended[s3_constants.ExtLatestVersionIdKey]))
			require.Equal(t, "v_"+tc.versions[0], string(versions.Extended[s3_constants.ExtLatestVersionFileNameKey]))
		})
	}
}

// With mixed id formats whose newest sorts in the middle, no name order reaches
// it, so the routed delete is left to the lock path.
func TestRoutedDeleteNullMarkerMixedFormats(t *testing.T) {
	f := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	for _, id := range []string{"18e00000000000000000000000000001", "18f00000000000000000000000000001", "67127da8ee8502364d1a8a3dc0e500e4", "null"} {
		f.put("/buckets/b/o.versions", &filer_pb.Entry{Name: "v_" + id, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)}})
	}
	addr := startFakeFiler(t, f)
	s3a := newPutTestServer(t, addr)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)

	_, code, settled := s3a.routedDeleteNullMarker(addr, "b", "o", false, nil)
	require.Equal(t, s3err.ErrNone, code)
	require.False(t, settled)
	require.NotNil(t, f.entries["/buckets/b/o.versions"]["v_null"])
}

// A filer other than the owner may lag it, so its listing must not choose the
// repoint: with the owner unreachable the delete is left to the lock path.
func TestRoutedDeleteNullMarkerOwnerUnreachable(t *testing.T) {
	replica := &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}
	replica.put("/buckets/b", &filer_pb.Entry{Name: "o.versions", IsDirectory: true, Extended: map[string][]byte{
		s3_constants.ExtLatestVersionIdKey:       []byte("null"),
		s3_constants.ExtLatestVersionFileNameKey: []byte("v_null"),
	}})
	for _, id := range []string{"67127db000000000000000000000000a", "null"} {
		replica.put("/buckets/b/o.versions", &filer_pb.Entry{Name: "v_" + id, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)}})
	}
	replicaAddr := startFakeFiler(t, replica)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	owner := fakeFilerAddress(lis)
	require.NoError(t, lis.Close())

	s3a := newPutTestServer(t, replicaAddr)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, replicaAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{owner}, 1)

	_, code, settled := s3a.routedDeleteNullMarker(owner, "b", "o", false, nil)
	require.Equal(t, s3err.ErrNone, code)
	require.False(t, settled)
	require.NotNil(t, replica.entries["/buckets/b/o.versions"]["v_null"])
	require.Equal(t, "v_null", string(replica.entries["/buckets/b"]["o.versions"].Extended[s3_constants.ExtLatestVersionFileNameKey]))
}
