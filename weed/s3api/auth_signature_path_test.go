package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// S3 clients escape the path once to sign it, clients of other services escape
// the escaped path again.
func TestSignatureV4BindsPath(t *testing.T) {
	const ok, mismatch = s3err.ErrNone, s3err.ErrSignatureDoesNotMatch
	const denied = s3err.ErrAccessDenied // S3 presigns for buckets only
	s3a := setupDomainTestServer(t, "s3.test")
	s3a.iam.SetTrustedProxies(policy_engine.NewTrustedProxies([]string{"192.0.2.1"}))
	authenticate := func(r *http.Request) s3err.ErrorCode {
		r.RemoteAddr = "192.0.2.1:1234"
		_, _, errCode := s3a.AuthenticateRequest(r)
		return errCode
	}
	catalog := func(router *mux.Router) []*mux.Router {
		router.PathPrefix("/").HandlerFunc(func(http.ResponseWriter, *http.Request) {})
		return nil
	}

	for _, tt := range []struct {
		name, service string
		twice         bool
		signed, sent  string // sent defaults to signed
		host, prefix  string
		catalog       bool
		header, query s3err.ErrorCode
	}{
		{name: "percent sign in a key", service: "s3", signed: "/alpha/%2541.txt", header: ok, query: ok},
		{name: "space, letter and percent sign", service: "s3", signed: "/alpha/a%20b%C3%A9%2541.txt", header: ok, query: ok},
		{name: "the same key with an escape more", service: "s3", signed: "/alpha/A%281%29.txt", sent: "/alpha/%41%281%29.txt", header: ok, query: ok},
		{name: "the same key with escapes in lower case", service: "s3", signed: "/alpha/%C3%A9", sent: "/alpha/%c3%a9", header: ok, query: ok},
		{name: "virtual host", service: "s3", host: "alpha.s3.test", signed: "/%2541.txt", header: ok, query: ok},
		{name: "behind a prefix", service: "s3", prefix: "/gw", signed: "/gw/alpha/%2541.txt", sent: "/alpha/%2541.txt", header: ok, query: ok},

		{name: "other key", service: "s3", signed: "/alpha/%2541.txt", sent: "/alpha/%41.txt", header: mismatch, query: mismatch},
		{name: "other key with a slash", service: "s3", signed: "/alpha/a%252Fb", sent: "/alpha/a%2Fb", header: mismatch, query: mismatch},
		{name: "other key with a space", service: "s3", signed: "/alpha/a%2520b", sent: "/alpha/a%20b", header: mismatch, query: mismatch},
		{name: "other bucket", service: "s3", signed: "/%2561lpha/a", sent: "/%61lpha/a", header: mismatch, query: mismatch},
		{name: "other key in a virtual host", service: "s3", host: "alpha.s3.test", signed: "/v1/a%251Fb", sent: "/v1/a%1Fb", header: mismatch, query: mismatch},
		{name: "other key behind a prefix", service: "s3", prefix: "/gw", signed: "/gw/alpha/%2541.txt", sent: "/alpha/%41.txt", header: mismatch, query: mismatch},
		{name: "other key and service", service: "execute-api", signed: "/alpha/%2541.txt", sent: "/alpha/%41.txt", header: s3err.ErrAuthorizationHeaderWrongService, query: s3err.ErrAuthorizationQueryWrongService},
		{name: "key escaped twice", service: "s3", twice: true, signed: "/alpha/a%20b", header: mismatch, query: mismatch},

		{name: "s3 tables", service: "s3tables", twice: true, signed: "/buckets/arn%3Aaws%3As3tables%3Aus-east-1%3A000000000000%3Abucket%2Flake", header: ok, query: ok},

		{name: "catalog", catalog: true, service: "s3tables", twice: true, signed: "/v1/arn%3Aaws%2Flake/namespaces/a%1Fb", header: ok, query: ok},
		{name: "catalog escaped once", catalog: true, service: "s3tables", signed: "/v1/lake/namespaces/a%1Fb", header: ok, query: ok},
		{name: "catalog as s3", catalog: true, service: "s3", twice: true, signed: "/v1/lake/namespaces/a%1Fb/views/t%24files", header: ok, query: mismatch},
		{name: "catalog as s3 with a dot", catalog: true, service: "s3", twice: true, signed: "/v1/lake/namespaces/a%2Eb", header: ok, query: mismatch},
		{name: "catalog as s3 escaped once", catalog: true, service: "s3", signed: "/v1/lake/namespaces/a%1Fb", header: ok, query: denied},
		{name: "catalog as s3 behind a prefix", catalog: true, prefix: "/gw", service: "s3", twice: true, signed: "/gw/v1/namespaces/a%1Fb", sent: "/v1/namespaces/a%1Fb", header: ok, query: mismatch},
		{name: "key as a catalog path", catalog: true, service: "s3", signed: "/v1%252Flake%252Fnamespaces", sent: "/v1%2Flake%2Fnamespaces", header: mismatch, query: mismatch},
		{name: "key as a catalog name", catalog: true, service: "s3", signed: "/v1/lake/namespaces/%2561b", sent: "/v1/lake/namespaces/%61b", header: mismatch, query: mismatch},
		{name: "key as catalog segments", catalog: true, service: "s3", signed: "/v1/lake%252fnamespaces", sent: "/v1/lake%2fnamespaces", header: mismatch, query: mismatch},
	} {
		host, sent := tt.host, tt.sent
		if host == "" {
			host = "gateway.test:8333"
		}
		if sent == "" {
			sent = tt.signed
		}
		register := s3a.registerRouter
		if tt.catalog {
			register = catalog
		}
		creds := aws.Credentials{AccessKeyID: routingTestAccessKey, SecretAccessKey: routingTestSecretKey}
		signer := v4.NewSigner(func(o *v4.SignerOptions) { o.DisableURIPathEscaping = !tt.twice })
		for _, presigned := range []bool{false, true} {
			r := httptest.NewRequest(http.MethodGet, "http://"+host+tt.signed, nil)
			want := tt.header
			if presigned {
				want = tt.query
				r.URL.RawQuery = "X-Amz-Expires=600"
				signed, _, err := signer.PresignHTTP(context.Background(), creds, r, unsignedPayload, tt.service, "us-east-1", time.Now())
				require.NoError(t, err)
				r.URL, err = url.Parse(signed)
				require.NoError(t, err)
				sent += "?" + r.URL.RawQuery
			} else {
				r.Header.Set("X-Amz-Content-Sha256", emptySHA256)
				require.NoError(t, signer.SignHTTP(context.Background(), creds, r, emptySHA256, tt.service, "us-east-1", time.Now()))
			}
			if tt.prefix != "" {
				r.Header.Set("X-Forwarded-Prefix", tt.prefix)
			}
			assert.Equal(t, want, verifyOnRoute(t, register, authenticate, http.MethodGet, sent, host, r.Header), "%s, presigned %v", tt.name, presigned)
		}
	}
}
