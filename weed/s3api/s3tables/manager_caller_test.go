package s3tables

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/require"
)

// What one request of a catalog takes is judged as of the time when it arrived.
func TestCallerRequestsHaveOneTime(t *testing.T) {
	signedAt := time.Now().UTC().Format("20060102T150405Z")
	r := httptest.NewRequest(http.MethodGet, "/v1/bucket/namespaces?versionId=1&X-Amz-Credential=key&X-Amz-Date="+signedAt, nil)
	ctx := WithCallerSession(WithCaller(context.Background(), r), r)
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

// The operations that a catalog runs have the values for conditions, and the session,
// that the request would have in the S3 Tables API.
func TestCallerRequestsKeepTheSignature(t *testing.T) {
	now := time.Now()
	signedAt := now.Add(-time.Minute).UTC().Format("20060102T150405Z")
	const v4 = "AWS4-HMAC-SHA256 Credential=key/20260101/us-east-1/s3tables/aws4_request, SignedHeaders=host, Signature=00"
	for name, tt := range map[string]struct {
		query             string
		headers           map[string]string
		form              time.Time
		authType, version string
	}{
		"not signed":   {},
		"bearer token": {headers: map[string]string{"Authorization": "Bearer token"}},
		"V4 header": {headers: map[string]string{"Authorization": v4, "X-Amz-Date": signedAt, "X-Amz-Security-Token": "session", "X-Amz-Content-Sha256": "UNSIGNED-PAYLOAD"},
			authType: "REST-HEADER", version: "AWS4-HMAC-SHA256"},
		"V4 streaming": {headers: map[string]string{"Authorization": v4, "X-Amz-Security-Token": "session", "X-Amz-Content-Sha256": "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"},
			authType: "REST-HEADER", version: "AWS4-HMAC-SHA256"},
		"V4 streaming, not signed": {headers: map[string]string{"Authorization": v4, "X-Amz-Security-Token": "session", "X-Amz-Content-Sha256": "STREAMING-UNSIGNED-PAYLOAD-TRAILER"},
			authType: "REST-HEADER", version: "AWS4-HMAC-SHA256"},
		"V4 query": {query: "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=key&X-Amz-Date=" + signedAt + "&X-Amz-Signature=00&X-Amz-Security-Token=session",
			authType: "REST-QUERY-STRING", version: "AWS4-HMAC-SHA256"},
		"V4 query and header": {query: "X-Amz-Credential=key&X-Amz-Date=" + signedAt, headers: map[string]string{"Authorization": v4},
			authType: "REST-QUERY-STRING", version: "AWS4-HMAC-SHA256"},
		"V2 header": {headers: map[string]string{"Authorization": "AWS key:00", "X-Amz-Security-Token": "session"},
			authType: "REST-HEADER", version: "AWS"},
		"V2 query": {query: "AWSAccessKeyId=key&Signature=00&Expires=1&X-Amz-Security-Token=session",
			authType: "REST-QUERY-STRING", version: "AWS"},
		"form": {form: now.Add(-time.Minute), authType: "POST", version: "AWS4-HMAC-SHA256"},
	} {
		t.Run(name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/?"+tt.query, nil)
			for key, value := range tt.headers {
				r.Header.Set(key, value)
			}
			if !tt.form.IsZero() {
				r = r.WithContext(policy_engine.WithFormUpload(r.Context(), tt.form))
			}
			ctx := WithCallerSession(WithCaller(r.Context(), r), r)
			req, err := newManagerRequest(ctx, "GetTable", nil, "alice")
			require.NoError(t, err)

			want := policy_engine.RequestConditionValues(r)
			got := policy_engine.RequestConditionValues(req)
			for _, key := range []string{"s3:authType", "s3:signatureversion", "s3:x-amz-content-sha256",
				"s3:TlsVersion", "s3:RequestMethod", "aws:SecureTransport"} {
				require.Equal(t, want[key], got[key], key)
			}
			var authType, version []string
			if tt.authType != "" {
				authType, version = []string{tt.authType}, []string{tt.version}
			}
			require.Equal(t, authType, got["s3:authType"])
			require.Equal(t, version, got["s3:signatureversion"])
			require.Len(t, got["s3:signatureAge"], len(want["s3:signatureAge"]))
			for _, value := range got["s3:signatureAge"] {
				age, err := strconv.Atoi(value)
				require.NoError(t, err)
				require.Equal(t, tt.version != "AWS", age >= 60_000, value) // version 2 has no time
			}
			require.Equal(t, extractSessionToken(r), extractSessionToken(req))
		})
	}
}
