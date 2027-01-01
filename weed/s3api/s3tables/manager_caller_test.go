package s3tables

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/require"
)

// What one request of a catalog takes is judged as of the time when it arrived.
func TestCallerRequestsHaveOneTime(t *testing.T) {
	signedAt := time.Now().UTC().Format("20060102T150405Z")
	r := httptest.NewRequest(http.MethodGet, "/v1/bucket/namespaces?versionId=1&X-Amz-Credential=key&X-Amz-Date="+signedAt, nil)
	ctx := WithCaller(context.Background(), r)
	conditions := func() map[string][]string {
		req, err := newManagerRequest(ctx, "GetTable", nil, "alice")
		require.NoError(t, err)
		return policy_engine.RequestConditionValues(req)
	}
	first := conditions()
	require.NotEmpty(t, first["s3:signatureAge"])
	require.NotContains(t, first, "s3:VersionId")
	for start := time.Now().UnixMilli(); time.Now().UnixMilli() == start; {
	}
	require.Equal(t, first, conditions())
}
