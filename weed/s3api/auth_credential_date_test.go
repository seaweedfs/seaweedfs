package s3api

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A credential whose date does not parse is refused before any key lookup, so
// anyone can send one. The answer is a 400, not a dropped connection.
func TestMalformedCredentialDateIsABadRequest(t *testing.T) {
	const credential = "AKIA/notadate/us-east-1/s3/aws4_request"
	requests := map[string]struct {
		sign func(r *http.Request)
		code string
	}{
		"authorization header": {func(r *http.Request) {
			r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+credential+", SignedHeaders=host, Signature=00")
		}, "AuthorizationHeaderMalformed"},
		"presigned URL": {func(r *http.Request) {
			r.URL.RawQuery = url.Values{
				"X-Amz-Algorithm": {"AWS4-HMAC-SHA256"}, "X-Amz-Credential": {credential}, "X-Amz-Date": {"20260101T000000Z"},
				"X-Amz-Expires": {"60"}, "X-Amz-SignedHeaders": {"host"}, "X-Amz-Signature": {"00"},
			}.Encode()
		}, "AuthorizationQueryParametersError"},
	}
	for name, tc := range requests {
		t.Run(name, func(t *testing.T) {
			iam := setupTestIAMForV2Auth()
			iam.isAuthEnabled = true
			handler := iam.Auth(func(http.ResponseWriter, *http.Request) { t.Error("the request was let in") }, s3_constants.ACTION_READ)
			r := httptest.NewRequest(http.MethodGet, "/bucket/object", nil)
			tc.sign(r)
			rec := httptest.NewRecorder()
			require.NotPanics(t, func() { handler(rec, r) })
			assert.Equal(t, http.StatusBadRequest, rec.Code)
			assert.True(t, strings.Contains(rec.Body.String(), "<Code>"+tc.code+"</Code>"), rec.Body.String())
		})
	}
}
