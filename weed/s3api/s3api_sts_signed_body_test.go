package s3api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/credentials"
	v4 "github.com/aws/aws-sdk-go/aws/signer/v4"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A signed STS action goes by the body that was signed.
func TestSTSUsesTheBodyThatWasSigned(t *testing.T) {
	const (
		callerIdentity = "Action=GetCallerIdentity&Version=2011-06-15"
		assumeRole     = "Action=AssumeRole&Version=2011-06-15&RoleSessionName=session"
		federation     = "Action=GetFederationToken&Version=2011-06-15&Name=session"
		duration       = "DurationSeconds=900"
	)
	// As curl does, these leave Content-Type and Content-Length out of the signature.
	sts := func(t *testing.T, req *http.Request, body string) { signRoutingTestRequest(t, req, body, "sts") }
	s3 := func(t *testing.T, req *http.Request, body string) { signRoutingTestRequest(t, req, body, "s3") }
	unsigned := func(t *testing.T, req *http.Request, body string) {
		req.Header.Set("X-Amz-Content-Sha256", unsignedPayload)
		sts(t, req, body)
	}
	presigned := func(t *testing.T, req *http.Request, body string) {
		signer := v4.NewSigner(credentials.NewStaticCredentials(routingTestAccessKey, routingTestSecretKey, ""))
		req.Header.Set("X-Amz-Content-Sha256", unsignedPayload)
		_, err := signer.Presign(req, strings.NewReader(body), "sts", "us-east-1", 15*time.Minute, time.Now())
		require.NoError(t, err)
	}

	for _, tc := range []struct {
		name        string
		query       string
		signedBody  string
		sentBody    string
		sign        func(t *testing.T, req *http.Request, body string)
		declareHash bool // send the hash of signedBody in a header that is not signed
		contentType string
		noIam       bool // without the IAM route, signed requests reach the fallback route
		wantStatus  int
		wantAnswer  string
	}{
		{name: "query", query: callerIdentity, sign: sts, wantStatus: http.StatusOK, wantAnswer: "GetCallerIdentityResponse"},
		{name: "query, s3 scope", query: callerIdentity, sign: s3, wantStatus: http.StatusOK, wantAnswer: "GetCallerIdentityResponse"},
		{name: "query, unsigned payload", query: callerIdentity, sign: unsigned, wantStatus: http.StatusOK, wantAnswer: "GetCallerIdentityResponse"},
		{name: "query, presigned", query: callerIdentity, sign: presigned, wantStatus: http.StatusOK, wantAnswer: "GetCallerIdentityResponse"},
		{name: "query and body", query: assumeRole, signedBody: duration, sentBody: duration, sign: sts, wantStatus: http.StatusOK, wantAnswer: "AssumeRoleResponse"},
		{name: "query and body, declared hash", query: assumeRole, signedBody: duration, sentBody: duration, sign: sts, declareHash: true, wantStatus: http.StatusOK, wantAnswer: "AssumeRoleResponse"},
		{name: "query and body, s3 scope", query: assumeRole, signedBody: duration, sentBody: duration, sign: s3, wantStatus: http.StatusOK, wantAnswer: "AssumeRoleResponse"},
		{name: "body", signedBody: assumeRole, sentBody: assumeRole, sign: sts, wantStatus: http.StatusOK, wantAnswer: "AssumeRoleResponse"},
		{name: "body, fallback route", signedBody: assumeRole, sentBody: assumeRole, sign: sts, noIam: true, wantStatus: http.StatusOK, wantAnswer: "AssumeRoleResponse"},

		{name: "another action", query: callerIdentity, sentBody: assumeRole, sign: sts, wantStatus: http.StatusForbidden},
		{name: "another action, declared hash", query: callerIdentity, sentBody: assumeRole, sign: sts, declareHash: true, wantStatus: http.StatusForbidden},
		{name: "another action, s3 scope", query: callerIdentity, sentBody: assumeRole, sign: s3, wantStatus: http.StatusForbidden},
		{name: "another action, unsigned payload", query: callerIdentity, sentBody: assumeRole, sign: unsigned, wantStatus: http.StatusForbidden},
		{name: "another action, presigned", query: callerIdentity, sentBody: assumeRole, sign: presigned, wantStatus: http.StatusForbidden},
		{name: "another action, presigned for IAM", query: "Action=ListUsers", sentBody: assumeRole, sign: presigned, wantStatus: http.StatusForbidden},
		{name: "another action, fallback route", signedBody: callerIdentity, sentBody: assumeRole, sign: sts, declareHash: true, noIam: true, wantStatus: http.StatusForbidden},
		{name: "federation token", query: callerIdentity, sentBody: federation, sign: sts, wantStatus: http.StatusForbidden},
		{name: "caller identity", query: assumeRole, sentBody: callerIdentity, sign: sts, wantStatus: http.StatusForbidden},
		{name: "no body", query: assumeRole, signedBody: duration, sign: sts, declareHash: true, wantStatus: http.StatusForbidden},
		{name: "not a form", query: assumeRole, signedBody: duration, sentBody: duration, sign: sts, contentType: "text/plain", wantStatus: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a := setupAuditRoutingTestServer(t)
			if tc.noIam {
				s3a.embeddedIam = nil
			}
			router := mux.NewRouter()
			s3a.registerRouter(router)

			req := httptest.NewRequest(http.MethodPost, "http://localhost/?"+tc.query, nil)
			tc.sign(t, req, tc.signedBody)

			req.Body = io.NopCloser(strings.NewReader(tc.sentBody))
			req.ContentLength = int64(len(tc.sentBody))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}
			if tc.declareHash {
				req.Header.Set("X-Amz-Content-Sha256", getSHA256Hash([]byte(tc.signedBody)))
			}

			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			assert.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())
			if tc.wantAnswer == "" {
				tc.wantAnswer = "ErrorResponse"
			}
			assert.Contains(t, rec.Body.String(), "<"+tc.wantAnswer+" xmlns=\""+stsXMLNamespace)
		})
	}
}
