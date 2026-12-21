package s3api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util/mempressure"
	"github.com/stretchr/testify/require"
)

func TestGatewayRefusesOnlyObjectDataRequestsUnderMemoryPressure(t *testing.T) {
	tests := []struct {
		name        string
		action      string
		method      string
		target      string
		body        string
		wantRefused bool
	}{
		{name: "PutObject", action: s3_constants.ACTION_WRITE, method: http.MethodPut, target: "/b/k", body: "data", wantRefused: true},
		{name: "UploadPart", action: s3_constants.ACTION_WRITE, method: http.MethodPut, target: "/b/k?partNumber=1&uploadId=u", body: "data", wantRefused: true},
		{name: "CopyObject has no body and still moves data", action: s3_constants.ACTION_WRITE, method: http.MethodPut, target: "/b/k", wantRefused: true},
		{name: "GetObject", action: s3_constants.ACTION_READ, method: http.MethodGet, target: "/b/k", wantRefused: true},
		{name: "HeadObject", action: s3_constants.ACTION_READ, method: http.MethodHead, target: "/b/k"},
		{name: "DeleteObject", action: s3_constants.ACTION_WRITE, method: http.MethodDelete, target: "/b/k"},
		{name: "CompleteMultipartUpload", action: s3_constants.ACTION_WRITE, method: http.MethodPost, target: "/b/k?uploadId=u", body: "<xml/>"},
		{name: "AbortMultipartUpload", action: s3_constants.ACTION_WRITE, method: http.MethodDelete, target: "/b/k?uploadId=u"},
		{name: "ListObjects", action: s3_constants.ACTION_LIST, method: http.MethodGet, target: "/b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			newRequest := func() (*http.Request, *strings.Reader) {
				body := strings.NewReader(tt.body)
				return httptest.NewRequest(tt.method, tt.target, body), body
			}
			r, _ := newRequest()
			require.False(t, refuseForMemoryPressure(httptest.NewRecorder(), r, tt.action), "refused without memory pressure")

			m, err := mempressure.NewMonitor(80, func() (mempressure.Usage, error) {
				return mempressure.Usage{Used: 95, Limit: 100}, nil
			})
			require.NoError(t, err)
			m.Sample()
			t.Cleanup(mempressure.Override(m))

			r, body := newRequest()
			w := httptest.NewRecorder()
			require.Equal(t, tt.wantRefused, refuseForMemoryPressure(w, r, tt.action))
			if !tt.wantRefused {
				return
			}
			require.Equal(t, http.StatusServiceUnavailable, w.Code)
			require.NotEmpty(t, w.Header().Get("Retry-After"))
			require.Contains(t, w.Body.String(), "<Code>SlowDown</Code>")
			require.Equal(t, len(tt.body), body.Len(), "the body of a refused request was read")
			if tt.method == http.MethodPut {
				require.Equal(t, "close", w.Header().Get("Connection"))
			}
		})
	}
}

// Through the limiter every route is wrapped with: a refused request never
// reaches its handler, and one let through does.
func TestLimitRefusesUnderMemoryPressureBeforeTheHandler(t *testing.T) {
	cb := &CircuitBreaker{}
	called := 0
	handler, _ := cb.Limit(func(w http.ResponseWriter, r *http.Request) { called++ }, s3_constants.ACTION_WRITE)

	handler(httptest.NewRecorder(), httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("data")))
	require.Equal(t, 1, called)

	m, err := mempressure.NewMonitor(80, func() (mempressure.Usage, error) {
		return mempressure.Usage{Used: 95, Limit: 100}, nil
	})
	require.NoError(t, err)
	m.Sample()
	t.Cleanup(mempressure.Override(m))

	w := httptest.NewRecorder()
	handler(w, httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("data")))
	require.Equal(t, 1, called, "the handler ran under memory pressure")
	require.Equal(t, http.StatusServiceUnavailable, w.Code)

	handler(httptest.NewRecorder(), httptest.NewRequest(http.MethodDelete, "/b/k", nil))
	require.Equal(t, 2, called, "a delete was refused")
}
