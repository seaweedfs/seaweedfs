package s3api

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// A versioned read whose lookup fails must not answer NoSuchKey: clients
// treat that as the object being gone instead of retrying.
func TestVersionedReadLookupFailureIsNotNoSuchKey(t *testing.T) {
	for _, tc := range []struct {
		name      string
		lookupErr error
		status    int
	}{
		{"lookup fails", status.Error(codes.DeadlineExceeded, "get /buckets/b/o.versions : region unavailable"), http.StatusServiceUnavailable},
		{"object missing", nil, http.StatusNotFound},
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead, "attributes"} {
			t.Run(tc.name+"/"+method, func(t *testing.T) {
				f := &anonymousReadFiler{entries: map[string]*filer_pb.Entry{}, lookupErr: tc.lookupErr}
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
