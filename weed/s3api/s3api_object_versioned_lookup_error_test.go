package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

type failingPathFiler struct {
	*anonymousReadFiler
	failPath string
}

func (f *failingPathFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if path.Join(req.Directory, req.Name) == f.failPath {
		return nil, status.Error(codes.DeadlineExceeded, "get "+f.failPath+" : region unavailable")
	}
	return f.anonymousReadFiler.LookupDirectoryEntry(ctx, req)
}

// A versioned read whose lookup fails must not answer NoSuchKey: clients
// treat that as the object being gone instead of retrying.
func TestVersionedReadLookupFailureIsNotNoSuchKey(t *testing.T) {
	versionsDir := &filer_pb.Entry{
		Name:        "o.versions",
		IsDirectory: true,
		Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte("v1"),
			s3_constants.ExtLatestVersionFileNameKey: []byte("v_v1"),
		},
	}
	for _, tc := range []struct {
		name     string
		entries  map[string]*filer_pb.Entry
		failPath string
		status   int
	}{
		{"versions lookup fails", map[string]*filer_pb.Entry{}, "/buckets/b/o.versions", http.StatusServiceUnavailable},
		{"pointed version lookup fails", map[string]*filer_pb.Entry{"/buckets/b/o.versions": versionsDir}, "/buckets/b/o.versions/v_v1", http.StatusServiceUnavailable},
		{"null version lookup fails", map[string]*filer_pb.Entry{}, "/buckets/b/o", http.StatusServiceUnavailable},
		{"object missing", map[string]*filer_pb.Entry{}, "", http.StatusNotFound},
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead, "attributes"} {
			t.Run(tc.name+"/"+method, func(t *testing.T) {
				f := &failingPathFiler{anonymousReadFiler: &anonymousReadFiler{entries: tc.entries}, failPath: tc.failPath}
				s3a := newPutTestServer(t, startFakeFiler(t, f))
				w := readVersionedObject(s3a, method, "")
				require.Equal(t, tc.status, w.Code, w.Body.String())
			})
		}
	}
}

// overwrittenFiler has a newer latest version from the second lookup of its pointer on.
type overwrittenFiler struct {
	*anonymousReadFiler
	pointerLookups atomic.Int32
}

func (f *overwrittenFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	id := "v1"
	if req.Name == "o.versions" {
		if f.pointerLookups.Add(1) > 1 {
			id = "v2"
		}
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{
			Name:        req.Name,
			IsDirectory: true,
			Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte(id),
				s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + id),
			},
		}}, nil
	}
	return f.anonymousReadFiler.LookupDirectoryEntry(ctx, req)
}

// A read looks up the pointer to the latest version once, and answers with the
// version its conditional headers were checked against.
func TestVersionedReadLooksUpThePointerOnce(t *testing.T) {
	entries := make(map[string]*filer_pb.Entry)
	for _, id := range []string{"v1", "v2"} {
		entries["/buckets/b/o.versions/v_"+id] = &filer_pb.Entry{
			Name:       "v_" + id,
			Attributes: &filer_pb.FuseAttributes{FileSize: 2},
			Content:    []byte(id),
			Extended: map[string][]byte{
				s3_constants.ExtVersionIdKey: []byte(id),
				s3_constants.ExtETagKey:      []byte("etag-" + id),
			},
		}
	}
	for _, ifMatch := range []string{"", `"etag-v1"`} {
		for _, method := range []string{http.MethodGet, http.MethodHead, "attributes"} {
			t.Run(method+ifMatch, func(t *testing.T) {
				f := &overwrittenFiler{anonymousReadFiler: &anonymousReadFiler{entries: entries}}
				s3a := newPutTestServer(t, startFakeFiler(t, f))
				w := readVersionedObject(s3a, method, ifMatch)
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				require.Equal(t, "v1", w.Header().Get("x-amz-version-id"))
				require.EqualValues(t, 1, f.pointerLookups.Load())
			})
		}
	}
}

// readVersionedObject sends a GET, HEAD or GetObjectAttributes ("attributes") for the
// object "o" of the versioned bucket "b".
func readVersionedObject(s3a *S3ApiServer, method, ifMatch string) *httptest.ResponseRecorder {
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
	httpMethod, handler := method, s3a.GetObjectHandler
	switch method {
	case http.MethodHead:
		handler = s3a.HeadObjectHandler
	case "attributes":
		httpMethod, handler = http.MethodGet, s3a.GetObjectAttributesHandler
	}
	r := httptest.NewRequest(httpMethod, "/b/o", nil)
	if method == "attributes" {
		r.Header.Set(s3_constants.AmzObjectAttributes, "ETag")
	}
	if ifMatch != "" {
		r.Header.Set(s3_constants.IfMatch, ifMatch)
	}
	w := httptest.NewRecorder()
	handler(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "o"}))
	return w
}

// The same for every operation that reads a version, whether or not the request
// names one.
func TestVersionLookupFailureIsNotAMiss(t *testing.T) {
	f := &failingPathFiler{anonymousReadFiler: &anonymousReadFiler{}}
	s3a := newVersionedReadServer(t, s3_constants.VersioningEnabled, f)
	for _, tc := range []struct {
		name, method, body string
		handler            http.HandlerFunc
	}{
		{"GetObject", http.MethodGet, "", s3a.GetObjectHandler},
		{"HeadObject", http.MethodHead, "", s3a.HeadObjectHandler},
		{"GetObjectTagging", http.MethodGet, "", s3a.GetObjectTaggingHandler},
		{"PutObjectTagging", http.MethodPut, `<Tagging><TagSet><Tag><Key>k</Key><Value>v</Value></Tag></TagSet></Tagging>`, s3a.PutObjectTaggingHandler},
		{"DeleteObjectTagging", http.MethodDelete, "", s3a.DeleteObjectTaggingHandler},
		{"GetObjectAcl", http.MethodGet, "", s3a.GetObjectAclHandler},
		{"PutObjectAcl", http.MethodPut, "", s3a.PutObjectAclHandler},
		{"GetObjectAttributes", http.MethodGet, "", s3a.GetObjectAttributesHandler},
	} {
		for _, lookup := range []struct{ versionId, failPath string }{
			{"", "/buckets/b/o"},
			{"null", "/buckets/b/o"},
			{"null", readVersionsDir + "/v_null"},
			{readOldVersion, readVersionsDir + "/v_" + readOldVersion},
		} {
			for _, ifMatch := range []string{"", "*"} {
				t.Run(tc.name+"/versionId="+lookup.versionId+"/"+path.Base(lookup.failPath)+"/if-match="+ifMatch, func(t *testing.T) {
					f.failPath = lookup.failPath
					r := objectRequest(tc.method, "o", "versionId="+lookup.versionId, tc.body)
					r.Header.Set(s3_constants.AmzObjectAttributes, "ETag")
					if ifMatch != "" {
						r.Header.Set(s3_constants.IfMatch, ifMatch)
					}
					w := httptest.NewRecorder()
					tc.handler(w, r)
					require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
				})
			}
		}
	}
}
