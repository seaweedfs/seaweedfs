package s3api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
)

// An IAM action goes by the body that was signed, in the S3 server and in weed iam.
func TestIamUsesTheBodyThatWasSigned(t *testing.T) {
	const (
		listUsers = "Action=ListUsers&Version=2010-05-08"
		listRoles = "Action=ListRoles&Version=2010-05-08"
	)
	type signer func(t *testing.T, req *http.Request, body string)
	v4 := func(t *testing.T, req *http.Request, body string) { signRoutingTestRequest(t, req, body, "iam") }
	v4Unsigned := func(t *testing.T, req *http.Request, body string) {
		req.Header.Set("X-Amz-Content-Sha256", unsignedPayload)
		v4(t, req, body)
	}
	v2 := func(headers ...string) signer {
		return func(t *testing.T, req *http.Request, body string) {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
			for _, header := range headers {
				req.Header.Set(header, map[string]string{
					"X-Amz-Content-Sha256": getSHA256Hash([]byte(body)),
					"Content-Md5":          getMD5HashBase64([]byte(body)),
				}[header])
			}
			cred := &Credential{AccessKey: routingTestAccessKey, SecretKey: routingTestSecretKey}
			req.Header.Set("Authorization", signatureV2(cred, req.Method, "/", "", req.Header))
		}
	}

	for _, tc := range []struct {
		name                 string
		signedBody, sentBody string
		sign                 signer
		wantStatus           int
	}{
		{"v4", listUsers, listUsers, v4, http.StatusOK},
		{"v2 with a hash", listUsers, listUsers, v2("X-Amz-Content-Sha256"), http.StatusOK},
		{"v2 with an MD5", listUsers, listUsers, v2("Content-Md5"), http.StatusOK},

		{"v4, another body", listUsers, listRoles, v4, http.StatusForbidden},
		{"v4, unsigned payload", listUsers, listUsers, v4Unsigned, http.StatusForbidden},
		{"v2 with a hash, another body", listUsers, listRoles, v2("X-Amz-Content-Sha256"), http.StatusBadRequest},
		{"v2 with an MD5, another body", listUsers, listRoles, v2("Content-Md5"), http.StatusBadRequest},
		{"v2 without a hash", listUsers, listUsers, v2(), http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a := setupAuditRoutingTestServer(t)
			s3a.cb = &CircuitBreaker{}
			router := mux.NewRouter()
			s3a.registerRouter(router)
			for server, handler := range map[string]http.Handler{
				"s3":  router,
				"iam": s3a.iam.AuthIamManagement(s3a.embeddedIam.DoActions),
			} {
				req := httptest.NewRequest(http.MethodPost, "http://localhost/", nil)
				tc.sign(t, req, tc.signedBody)
				req.Body = io.NopCloser(strings.NewReader(tc.sentBody))
				req.ContentLength = int64(len(tc.sentBody))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				assert.Equal(t, tc.wantStatus, rec.Code, "%s: %s", server, rec.Body.String())
			}
		})
	}
}
