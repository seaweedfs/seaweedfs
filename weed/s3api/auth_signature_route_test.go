package s3api

import (
	"bufio"
	"cmp"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/credentials"
	v4 "github.com/aws/aws-sdk-go/aws/signer/v4"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

func setupDomainTestServer(t *testing.T, domain string) *S3ApiServer {
	s3a := setupRoutingTestServer(t)
	s3a.option.DomainName = domain
	s3a.iam.domain = domain
	// The CORS middleware looks the bucket up, and no filer answers.
	s3a.bucketConfigCache = NewBucketConfigCache(time.Hour)
	for _, bucket := range []string{"alpha", "beta", "buckets"} {
		s3a.bucketConfigCache.SetNegativeCache(bucket)
	}
	return s3a
}

// verifyOnRoute routes a request parsed from its wire form, and returns what
// authenticate says about it in place of the handler.
func verifyOnRoute(t *testing.T, register func(*mux.Router) []*mux.Router, authenticate func(*http.Request) s3err.ErrorCode, method, target, host string, header http.Header) s3err.ErrorCode {
	t.Helper()
	r, err := http.ReadRequest(bufio.NewReader(strings.NewReader(method + " " + target + " HTTP/1.1\r\nHost: " + host + "\r\n\r\n")))
	require.NoError(t, err)
	for name, values := range header {
		r.Header[name] = values
	}

	routed := false
	var errCode s3err.ErrorCode
	router := mux.NewRouter().SkipClean(true)
	for _, routes := range append(register(router), router) {
		require.NoError(t, routes.Walk(func(route *mux.Route, _ *mux.Router, _ []*mux.Route) error {
			if route.GetHandler() != nil {
				route.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
					routed = true
					errCode = authenticate(r)
				})
			}
			return nil
		}))
	}
	router.ServeHTTP(httptest.NewRecorder(), r)
	require.True(t, routed, "%s %s with host %q matched no route", method, target, host)
	return errCode
}

func signatureOnly(s3a *S3ApiServer) func(*http.Request) s3err.ErrorCode {
	return func(r *http.Request) s3err.ErrorCode {
		_, errCode := s3a.iam.AuthSignatureOnly(r)
		return errCode
	}
}

func signForRoute(t *testing.T, method, rawURL, service string, presigned bool) *http.Request {
	t.Helper()
	r, err := http.NewRequest(method, rawURL, nil)
	require.NoError(t, err)
	signer := v4.NewSigner(credentials.NewStaticCredentials(routingTestAccessKey, routingTestSecretKey, ""))
	if presigned {
		r.Header.Set("X-Amz-Content-Sha256", unsignedPayload)
		_, err = signer.Presign(r, nil, service, "us-east-1", time.Hour, time.Now())
	} else {
		_, err = signer.Sign(r, nil, service, "us-east-1", time.Now())
	}
	require.NoError(t, err)
	return r
}

func presignV2ForRoute(method, resource string) url.Values {
	expires := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
	return url.Values{
		"AWSAccessKeyId": {routingTestAccessKey},
		"Expires":        {expires},
		"Signature":      {calculateSignatureV2(method+"\n\n\n"+expires+"\n"+resource, routingTestSecretKey)},
	}
}

func TestSignatureV4BindsRoute(t *testing.T) {
	const ok, denied, notSigned = s3err.ErrNone, s3err.ErrAccessDenied, s3err.ErrSignatureDoesNotMatch
	tests := []struct {
		name      string
		want      s3err.ErrorCode
		method    string
		signed    string // host, path and query
		host      string // as it reaches the gateway
		forwarded string
		port      string
		domain    string // defaults to s3.test
		service   string // defaults to s3
	}{
		{name: "path style", want: ok, method: "PUT", signed: "s3.test:8333/alpha/key", host: "s3.test:8333"},
		{name: "path style behind a proxy", want: ok, method: "PUT", signed: "s3.test/alpha/key", host: "10.0.0.5:8333", forwarded: "s3.test"},
		{name: "path style domain", want: ok, method: "PUT", signed: "api.s3.test/alpha/key", host: "api.s3.test", domain: "s3.test,api.s3.test"},
		{name: "list buckets", want: ok, method: "GET", signed: "s3.test:8333/", host: "s3.test:8333"},
		{name: "virtual host", want: ok, method: "PUT", signed: "alpha.s3.test:8333/alpha/key", host: "alpha.s3.test:8333"},
		{name: "virtual host bucket root", want: ok, method: "POST", signed: "alpha.s3.test:8333/?delete", host: "alpha.s3.test:8333"},
		{name: "virtual host behind a proxy", want: ok, method: "PUT", signed: "alpha.s3.test/key", host: "alpha.s3.test:8333", forwarded: "alpha.s3.test"},
		{name: "virtual host on a default port domain", want: ok, method: "PUT", signed: "alpha.s3.test/key", host: "alpha.s3.test:80", forwarded: "alpha.s3.test", domain: "s3.test:80"},
		{name: "virtual host of a domain after a blank", want: ok, method: "PUT", signed: "alpha.s3.test/dir/key", host: "alpha.s3.test", domain: "s3.other, s3.test"},
		{name: "sts below the domain", want: ok, method: "POST", signed: "sts.s3.test/", host: "10.0.0.5:8333", forwarded: "sts.s3.test", service: "sts"},
		{name: "s3 tables below the domain", want: ok, method: "GET", signed: "tables.s3.test/buckets", host: "tables.s3.test", service: "s3tables"},

		{name: "path style to another virtual host", want: denied, method: "PUT", signed: "s3.test:8333/alpha/key", host: "beta.s3.test:8333", forwarded: "s3.test:8333"},
		{name: "path style to its own virtual host", want: denied, method: "PUT", signed: "s3.test:8333/alpha/key", host: "alpha.s3.test:8333", forwarded: "s3.test:8333"},
		{name: "path style to a host with two ports", want: denied, method: "PUT", signed: "s3.test:8333/alpha/key", host: "beta.s3.test:1:2", forwarded: "s3.test:8333"},
		{name: "path style delete objects to virtual host", want: denied, method: "POST", signed: "s3.test/alpha?delete", host: "beta.s3.test", forwarded: "s3.test"},
		{name: "list buckets to virtual host", want: denied, method: "GET", signed: "s3.test/", host: "beta.s3.test", forwarded: "s3.test"},
		{name: "virtual host to another bucket", want: denied, method: "PUT", signed: "alpha.s3.test/key", host: "beta.s3.test", forwarded: "alpha.s3.test"},
		{name: "virtual host to path style", want: denied, method: "PUT", signed: "alpha.s3.test/alpha/key", host: "s3.test", forwarded: "alpha.s3.test"},
		{name: "virtual host to path style by case", want: denied, method: "PUT", signed: "alpha.s3.test/alpha/key", host: "alpha.S3.test", forwarded: "alpha.s3.test"},
		{name: "virtual host with a space before the port", want: denied, method: "PUT", signed: "alpha.s3.test/beta/key", host: "s3.test", forwarded: "alpha.s3.test :80"},
		{name: "virtual host with a tab before the port", want: notSigned, method: "PUT", signed: "alpha.s3.test/beta/key", host: "s3.test", forwarded: "alpha.s3.test\t:80"},
		{name: "virtual host with a space in brackets", want: denied, method: "PUT", signed: "alpha.s3.test:8333/beta/key", host: "s3.test:8333", forwarded: "[ alpha.s3.test:8333 ]:80", domain: "s3.test:8333"},
		{name: "virtual host with a space after the port", want: notSigned, method: "PUT", signed: "alpha.s3.test:8333/beta/key", host: "s3.test:8333", forwarded: "alpha.s3.test", port: "8333\u00a0", domain: "s3.test:8333"},
		{name: "virtual host to list buckets", want: denied, method: "GET", signed: "alpha.s3.test/", host: "s3.test", forwarded: "alpha.s3.test"},
		{name: "virtual host to iam", want: denied, method: "POST", signed: "alpha.s3.test/?delete", host: "s3.test", forwarded: "alpha.s3.test"},
	}
	for _, tt := range tests {
		for _, presigned := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s presigned=%v", tt.name, presigned), func(t *testing.T) {
				s3a := setupDomainTestServer(t, cmp.Or(tt.domain, "s3.test"))
				signed := signForRoute(t, tt.method, "http://"+tt.signed, cmp.Or(tt.service, "s3"), presigned)
				if tt.forwarded != "" {
					signed.Header.Set("X-Forwarded-Host", tt.forwarded)
				}
				if tt.port != "" {
					signed.Header.Set("X-Forwarded-Port", tt.port)
				}
				require.Equal(t, tt.want, verifyOnRoute(t, s3a.registerRouter, signatureOnly(s3a), tt.method, signed.URL.RequestURI(), tt.host, signed.Header))
			})
		}
	}
}

// A gateway or IAM server without a domain cannot tell a virtual host, but a
// presigned S3 request other than ListBuckets always means a bucket.
func TestPresignedS3RequestOnServiceRoute(t *testing.T) {
	for _, domain := range []string{"", "s3.test"} {
		s3a := setupDomainTestServer(t, domain)
		for _, tt := range []struct {
			service   string
			presigned bool
			want      s3err.ErrorCode
		}{
			{"s3", true, s3err.ErrAccessDenied},
			{"s3", false, s3err.ErrNone},
			{"iam", true, s3err.ErrNone},
			{"sts", true, s3err.ErrNone},
		} {
			signed := signForRoute(t, http.MethodPost, "http://gateway.test:8333/", tt.service, tt.presigned)
			require.Equal(t, tt.want,
				verifyOnRoute(t, s3a.registerRouter, signatureOnly(s3a), http.MethodPost, signed.URL.RequestURI(), signed.URL.Host, signed.Header),
				"domain %q service %s presigned %v", domain, tt.service, tt.presigned)
		}
	}
}

// signWithoutHost is signForRoute with a host that is not in SignedHeaders.
func signWithoutHost(t *testing.T, method, path, service string, presigned bool) *http.Request {
	t.Helper()
	now := time.Now().UTC()
	scope := getScope(now, "us-east-1", service)
	r := httptest.NewRequest(method, "http://s3.test:8333"+path, nil)
	r.Header.Set("X-Amz-Date", now.Format(iso8601Format))
	signed, payload := http.Header{"x-amz-date": r.Header["X-Amz-Date"]}, emptySHA256
	if presigned {
		payload = unsignedPayload
		r.URL.RawQuery = url.Values{
			"X-Amz-Algorithm":     {signV4Algorithm},
			"X-Amz-Credential":    {routingTestAccessKey + "/" + scope},
			"X-Amz-Date":          r.Header["X-Amz-Date"],
			"X-Amz-Expires":       {"600"},
			"X-Amz-SignedHeaders": {"x-amz-date"},
		}.Encode()
	}
	canonical := getCanonicalRequest(signed, payload, r.URL.RawQuery, path, method, strings.TrimSpace)
	signature := getSignature(getSigningKey(routingTestSecretKey, now.Format(yyyymmdd), "us-east-1", service), getStringToSign(canonical, now, scope))
	if presigned {
		r.URL.RawQuery += "&X-Amz-Signature=" + signature
	} else {
		r.Header.Set("X-Amz-Content-Sha256", payload)
		r.Header.Set("Authorization", signV4Algorithm+" Credential="+routingTestAccessKey+"/"+scope+", SignedHeaders=x-amz-date, Signature="+signature)
	}
	return r
}

func TestSignatureV4NeedsSignedHost(t *testing.T) {
	s3a := setupDomainTestServer(t, "s3.test")
	for _, tt := range []struct{ method, path, host, service string }{
		{http.MethodGet, "/alpha/key", "s3.test:8333", "s3"},
		{http.MethodGet, "/key", "alpha.s3.test:8333", "s3"},
		{http.MethodGet, "/", "s3.test:8333", "s3"},
		{http.MethodPost, "/", "s3.test:8333", "iam"},
		{http.MethodGet, "/buckets", "s3.test:8333", "s3tables"},
	} {
		for _, presigned := range []bool{true, false} {
			signed := signWithoutHost(t, tt.method, tt.path, tt.service, presigned)
			require.Equal(t, s3err.ErrUnsignedHeaders,
				verifyOnRoute(t, s3a.registerRouter, signatureOnly(s3a), tt.method, signed.URL.RequestURI(), tt.host, signed.Header),
				"%s %s on %s for %s, presigned %v", tt.method, tt.path, tt.host, tt.service, presigned)
		}
	}
}

func TestBucketRouteTakesS3SignatureOnly(t *testing.T) {
	s3a := setupDomainTestServer(t, "s3.test")
	s3a.iam.region = "eu-west-1" // the region is checked for s3 only
	for _, target := range []string{"s3.test:8333/alpha", "s3.test:8333/alpha/key", "alpha.s3.test:8333/key"} {
		for _, service := range []string{"ec2", "iam", "sts", "S3"} {
			for presigned, want := range map[bool]s3err.ErrorCode{true: s3err.ErrAuthorizationQueryWrongService, false: s3err.ErrAuthorizationHeaderWrongService} {
				signed := signForRoute(t, http.MethodGet, "http://"+target, service, presigned)
				require.Equal(t, want,
					verifyOnRoute(t, s3a.registerRouter, signatureOnly(s3a), http.MethodGet, signed.URL.RequestURI(), signed.URL.Host, signed.Header),
					"%s for %s, presigned %v", target, service, presigned)
			}
		}
	}
}

func TestS3ObjectSignatureOnCatalogRoute(t *testing.T) {
	const path = "/v1/lake/namespaces/hr"
	catalog := func(router *mux.Router) []*mux.Router {
		router.HandleFunc("/v1/{prefix}/namespaces/{namespace}", func(http.ResponseWriter, *http.Request) {})
		return nil
	}
	for _, domain := range []string{"", "s3.test"} {
		s3a := setupDomainTestServer(t, domain)
		authenticate := func(r *http.Request) s3err.ErrorCode {
			_, _, errCode := s3a.AuthenticateRequest(r)
			return errCode
		}
		for _, tt := range []struct {
			service   string
			presigned bool
			want      s3err.ErrorCode
		}{
			{"s3", true, s3err.ErrAccessDenied},
			{"s3", false, s3err.ErrNone},
			{"s3tables", true, s3err.ErrNone},
			{"s3tables", false, s3err.ErrNone},
		} {
			signed := signForRoute(t, http.MethodGet, "http://alpha.s3.test:8181"+path, tt.service, tt.presigned)
			require.Equal(t, tt.want,
				verifyOnRoute(t, catalog, authenticate, http.MethodGet, signed.URL.RequestURI(), signed.URL.Host, signed.Header),
				"domain %q service %s presigned %v", domain, tt.service, tt.presigned)
		}
		for _, resource := range []string{path, "/alpha" + path} {
			require.Equal(t, s3err.ErrSignatureVersionNotSupported,
				verifyOnRoute(t, catalog, authenticate, http.MethodGet, path+"?"+presignV2ForRoute(http.MethodGet, resource).Encode(), "alpha.s3.test:8181", nil))
		}
	}
}

func TestSignatureV2BindsRoute(t *testing.T) {
	tests := []struct {
		name, method, resource, target, host string
		want                                 s3err.ErrorCode
	}{
		{"path style", "GET", "/alpha/key", "/alpha/key?", "s3.test:8333", s3err.ErrNone},
		{"list buckets", "GET", "/", "/?", "s3.test:8333", s3err.ErrNone},
		{"virtual host", "GET", "/alpha/key", "/key?", "alpha.s3.test:8333", s3err.ErrNone},
		{"virtual host bucket root", "POST", "/alpha/?delete", "/?delete&", "alpha.s3.test:8333", s3err.ErrNone},
		{"path style to a host with two ports", "GET", "/alpha/key", "/alpha/key?", "beta.s3.test:1:2", s3err.ErrAccessDenied},
		{"virtual host to path style by case", "GET", "/alpha/alpha/key", "/alpha/key?", "alpha.S3.test:8333", s3err.ErrAccessDenied},
		{"virtual host to path style by a target without host", "GET", "/alpha/alpha/key", "http:/alpha/key?", "alpha.s3.test:8333", s3err.ErrAccessDenied},
		{"virtual host to iam by case", "POST", "/alpha/?delete", "/?delete&", "alpha.S3.test:8333", s3err.ErrAccessDenied},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s3a := setupDomainTestServer(t, "s3.test")
			require.Equal(t, tt.want,
				verifyOnRoute(t, s3a.registerRouter, signatureOnly(s3a), tt.method, tt.target+presignV2ForRoute(tt.method, tt.resource).Encode(), tt.host, nil))
		})
	}
}
