package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path"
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
		{"object missing", map[string]*filer_pb.Entry{}, "", http.StatusNotFound},
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead, "attributes"} {
			t.Run(tc.name+"/"+method, func(t *testing.T) {
				f := &failingPathFiler{anonymousReadFiler: &anonymousReadFiler{entries: tc.entries}, failPath: tc.failPath}
				s3a := newPutTestServer(t, startFakeFiler(t, f))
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
				r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "o"})
				w := httptest.NewRecorder()
				handler(w, r)
				require.Equal(t, tc.status, w.Code, w.Body.String())
			})
		}
	}
}
