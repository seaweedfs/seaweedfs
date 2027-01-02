package s3api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

// serveWithFullBucket routes r while the bucket has no write left.
func serveWithFullBucket(s3a *S3ApiServer, bucket string, r *http.Request) *httptest.ResponseRecorder {
	s3a.cb = &CircuitBreaker{
		Enabled:     true,
		counters:    make(map[string]*int64),
		limitations: map[string]int64{s3_constants.Concat(bucket, s3_constants.ACTION_WRITE, s3_constants.LimitTypeCount): 0},
		s3a:         s3a,
	}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket})
	router := mux.NewRouter()
	s3a.registerRouter(router)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, r)
	return rec
}

func TestDeleteObjectsCountsForTheBucketOnceRead(t *testing.T) {
	for list, want := range map[string]int{
		`<Delete><Object>`: http.StatusBadRequest,
		`<Delete><Object><Key>object</Key></Object></Delete>`: http.StatusServiceUnavailable,
	} {
		s3a := setupRoutingTestServer(t)
		s3a.iam.isAuthEnabled = false
		r := httptest.NewRequest(http.MethodPost, "/bucket?delete=", strings.NewReader(list))
		require.Equal(t, want, serveWithFullBucket(s3a, "bucket", r).Code)
	}
}

// An anonymous read of an object is decided on its entry, under the limits.
func TestAnonymousObjectReadDoesNotWaitForABody(t *testing.T) {
	s3a, _ := newAnonymousReadTestServer(t)
	s3a.cb = &CircuitBreaker{s3a: s3a}
	for _, tc := range []struct {
		method string
		f      http.HandlerFunc
	}{{http.MethodGet, s3a.GetObjectHandler}, {http.MethodHead, s3a.HeadObjectHandler}} {
		body := &readRecorder{r: strings.NewReader("x")}
		r := httptest.NewRequest(tc.method, "/b/missing", body)
		r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "missing"})
		limited, _ := s3a.cb.Limit(tc.f, s3_constants.ACTION_READ)
		rec := httptest.NewRecorder()
		s3a.AuthWithPublicRead(limited, s3_constants.ACTION_READ)(rec, r)
		require.Equal(t, http.StatusForbidden, rec.Code)
		require.False(t, body.read, tc.method)
		require.Equal(t, "close", rec.Header().Get("Connection"))
	}
}
