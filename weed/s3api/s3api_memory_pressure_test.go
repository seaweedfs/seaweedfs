package s3api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util/mempressure"
	"github.com/stretchr/testify/require"
)

// underMemoryPressure makes the process-wide monitor refuse until the test
// ends.
func underMemoryPressure(t *testing.T) {
	t.Helper()
	m, err := mempressure.NewMonitor(80, func() (mempressure.Usage, error) {
		return mempressure.Usage{Used: 95, Limit: 100}, nil
	})
	require.NoError(t, err)
	m.Sample()
	t.Cleanup(mempressure.Override(m))
}

func TestRefuseForMemoryPressureAnswersWithoutReadingTheBody(t *testing.T) {
	tests := []struct {
		name       string
		kind       string
		method     string
		protoMajor int
		body       string
		wantClose  bool
	}{
		{name: "HTTP/1 write", kind: memoryPressureWrite, method: http.MethodPut, protoMajor: 1, body: "data", wantClose: true},
		// HTTP/2 has no connection to close for one stream, but the body is
		// not drained either: a refused upload stops transferring at once.
		{name: "HTTP/2 write", kind: memoryPressureWrite, method: http.MethodPut, protoMajor: 2, body: "data"},
		{name: "HTTP/1 read", kind: memoryPressureRead, method: http.MethodGet, protoMajor: 1},
		{name: "HTTP/1 read with a body", kind: memoryPressureRead, method: http.MethodGet, protoMajor: 1, body: "data", wantClose: true},
		// Nothing to drain, so the connection can serve the retry.
		{name: "HTTP/1 copy", kind: memoryPressureWrite, method: http.MethodPut, protoMajor: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			newRequest := func() (*http.Request, *strings.Reader) {
				body := strings.NewReader(tt.body)
				r := httptest.NewRequest(tt.method, "/b/k", body)
				r.ProtoMajor = tt.protoMajor
				return r, body
			}
			r, _ := newRequest()
			require.False(t, refuseForMemoryPressure(httptest.NewRecorder(), r, tt.kind), "refused without memory pressure")

			underMemoryPressure(t)
			r, _ = newRequest()
			require.False(t, refuseForMemoryPressure(httptest.NewRecorder(), r, ""), "an operation that moves no object data was refused")

			r, body := newRequest()
			w := httptest.NewRecorder()
			require.True(t, refuseForMemoryPressure(w, r, tt.kind))
			require.Equal(t, http.StatusServiceUnavailable, w.Code)
			require.NotEmpty(t, w.Header().Get("Retry-After"))
			require.Contains(t, w.Body.String(), "<Code>SlowDown</Code>")
			require.Equal(t, len(tt.body), body.Len(), "the body of a refused request was read")
			if tt.wantClose {
				require.Equal(t, "close", w.Header().Get("Connection"))
			} else {
				require.Empty(t, w.Header().Get("Connection"))
			}
		})
	}
}

// Through the limiter: LimitObjectData refuses before the handler runs, and
// Limit, which every other route is wrapped with, never refuses.
func TestLimitObjectDataRefusesUnderMemoryPressureBeforeTheHandler(t *testing.T) {
	cb := &CircuitBreaker{}
	called := 0
	handler := func(w http.ResponseWriter, r *http.Request) { called++ }
	data, _ := cb.LimitObjectData(handler, s3_constants.ACTION_WRITE, memoryPressureWrite)
	other, _ := cb.Limit(handler, s3_constants.ACTION_WRITE)

	data(httptest.NewRecorder(), httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("data")))
	require.Equal(t, 1, called)

	underMemoryPressure(t)
	w := httptest.NewRecorder()
	data(w, httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("data")))
	require.Equal(t, 1, called, "the handler ran under memory pressure")
	require.Equal(t, http.StatusServiceUnavailable, w.Code)

	other(httptest.NewRecorder(), httptest.NewRequest(http.MethodPut, "/b/k?renameObject", nil))
	require.Equal(t, 2, called, "a route without object data was refused")
}

// Every route the gateway registers: only the operations that move object
// data are refused under memory pressure. Listings, tagging, attributes and
// bucket configuration are read under ACTION_READ and RenameObject is written
// under ACTION_WRITE like the data operations, so the choice cannot rest on
// the action.
//
// Authentication is off, and the circuit breaker answers every request that
// gets past the memory check with its own 503, so no handler runs; the
// refused counter tells the two 503s apart.
func TestGatewayRoutesRefuseOnlyObjectDataUnderMemoryPressure(t *testing.T) {
	s3a := setupRoutingTestServer(t)
	s3a.iam.isAuthEnabled = false
	// The CORS middleware looks the bucket up before any route runs.
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("bucket", &BucketConfig{Name: "bucket"})
	s3a.cb = &CircuitBreaker{
		Enabled:  true,
		counters: map[string]*int64{},
		limitations: map[string]int64{
			s3_constants.Concat(s3_constants.ACTION_READ, s3_constants.LimitTypeCount):  0,
			s3_constants.Concat(s3_constants.ACTION_WRITE, s3_constants.LimitTypeCount): 0,
		},
	}
	router := mux.NewRouter()
	s3a.registerRouter(router)
	underMemoryPressure(t)

	copySource := map[string]string{"X-Amz-Copy-Source": "/bucket/src"}
	tests := []struct {
		name    string
		method  string
		target  string
		headers map[string]string
		body    string
		refused string // the refused kind, or "" when the route goes on
	}{
		{name: "PutObject", method: http.MethodPut, target: "/bucket/key", body: "data", refused: memoryPressureWrite},
		{name: "UploadPart", method: http.MethodPut, target: "/bucket/key?partNumber=1&uploadId=u", body: "data", refused: memoryPressureWrite},
		{name: "CopyObject", method: http.MethodPut, target: "/bucket/key", headers: copySource, refused: memoryPressureWrite},
		{name: "UploadPartCopy", method: http.MethodPut, target: "/bucket/key?partNumber=1&uploadId=u", headers: copySource, refused: memoryPressureWrite},
		{name: "PostPolicy upload", method: http.MethodPost, target: "/bucket", headers: map[string]string{"Content-Type": "multipart/form-data; boundary=x"}, body: "--x--", refused: memoryPressureWrite},
		{name: "GetObject", method: http.MethodGet, target: "/bucket/key", refused: memoryPressureRead},
		{name: "GetPart", method: http.MethodGet, target: "/bucket/key?part&uploadId=u", refused: memoryPressureRead},
		{name: "HeadObject", method: http.MethodHead, target: "/bucket/key"},
		{name: "ListParts", method: http.MethodGet, target: "/bucket/key?uploadId=u"},
		{name: "ListMultipartUploads", method: http.MethodGet, target: "/bucket?uploads"},
		{name: "GetObjectAttributes", method: http.MethodGet, target: "/bucket/key?attributes"},
		{name: "GetObjectTagging", method: http.MethodGet, target: "/bucket/key?tagging"},
		{name: "GetBucketPolicy", method: http.MethodGet, target: "/bucket?policy"},
		{name: "RenameObject", method: http.MethodPut, target: "/bucket/key?renameObject", headers: map[string]string{s3_constants.AmzRenameSource: "/bucket/src"}},
		{name: "CompleteMultipartUpload", method: http.MethodPost, target: "/bucket/key?uploadId=u", body: "<xml/>"},
		{name: "DeleteObject", method: http.MethodDelete, target: "/bucket/key"},
		// Sent once by the mount, which never replays it.
		{name: "mount SSE-S3 publication", method: http.MethodPost, target: "/bucket/dir/key?" + s3_constants.MountSSES3CollectionQuery + "=c", body: "data"},
	}
	refusedCount := func(kind string) float64 {
		return testutil.ToFloat64(stats.MemoryPressureRefusedCounter.WithLabelValues("s3", kind))
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := httptest.NewRequest(tt.method, tt.target, strings.NewReader(tt.body))
			// Signed, so a read is not taken for an anonymous one, which would
			// look up the bucket's public-read settings first.
			r.Header.Set("Authorization", "AWS "+routingTestAccessKey+":signature")
			for k, v := range tt.headers {
				r.Header.Set(k, v)
			}
			writes, reads := refusedCount(memoryPressureWrite), refusedCount(memoryPressureRead)
			w := httptest.NewRecorder()
			router.ServeHTTP(w, r)
			require.Equal(t, http.StatusServiceUnavailable, w.Code, "the request did not reach the limiter: %s", w.Body.String())
			wantWrites, wantReads := writes, reads
			switch tt.refused {
			case memoryPressureWrite:
				wantWrites++
			case memoryPressureRead:
				wantReads++
			}
			require.Equal(t, wantWrites, refusedCount(memoryPressureWrite), "writes refused")
			require.Equal(t, wantReads, refusedCount(memoryPressureRead), "reads refused")
		})
	}
}
