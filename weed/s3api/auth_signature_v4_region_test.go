package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	regionTestAccessKey = "AKIAIOSFODNN7EXAMPLE"
	regionTestSecretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
)

func headerSignedForRegion(t *testing.T, region string) *http.Request {
	req := httptest.NewRequest(http.MethodPut, "http://s3.example.com/pgbackup/wals/000000010000000000000001", nil)
	require.NoError(t, signRawHTTPRequest(context.Background(), req, regionTestAccessKey, regionTestSecretKey, region))
	return req
}

func presignedForRegion(t *testing.T, region string) *http.Request {
	req := httptest.NewRequest(http.MethodGet, "http://s3.example.com/pgbackup/wals/000000010000000000000001", nil)
	q := req.URL.Query()
	q.Set("X-Amz-Expires", "600")
	req.URL.RawQuery = q.Encode()
	signed, _, err := v4.NewSigner().PresignHTTP(context.Background(),
		aws.Credentials{AccessKeyID: regionTestAccessKey, SecretAccessKey: regionTestSecretKey},
		req, unsignedPayload, "s3", region, time.Now())
	require.NoError(t, err)
	u, err := url.Parse(signed)
	require.NoError(t, err)
	out := httptest.NewRequest(http.MethodGet, u.String(), nil)
	out.Host = u.Host
	return out
}

func TestSigningRegionIsEnforcedWhenConfigured(t *testing.T) {
	cases := []struct {
		name       string
		configured string
		req        func(*testing.T) *http.Request
		want       s3err.ErrorCode
	}{
		{"unset accepts any region", "", func(t *testing.T) *http.Request { return headerSignedForRegion(t, "mars-north-9") }, s3err.ErrNone},
		{"header matching region", "eu-west-1", func(t *testing.T) *http.Request { return headerSignedForRegion(t, "eu-west-1") }, s3err.ErrNone},
		{"header default region", "eu-west-1", func(t *testing.T) *http.Request { return headerSignedForRegion(t, "us-east-1") }, s3err.ErrAuthorizationHeaderWrongRegion},
		{"presigned matching region", "eu-west-1", func(t *testing.T) *http.Request { return presignedForRegion(t, "eu-west-1") }, s3err.ErrNone},
		{"presigned default region", "eu-west-1", func(t *testing.T) *http.Request { return presignedForRegion(t, "us-east-1") }, s3err.ErrAuthorizationQueryWrongRegion},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			iam := newTestIAM()
			iam.region = tc.configured
			_, _, _, _, errCode := iam.verifyV4Signature(tc.req(t), false)
			assert.Equal(t, tc.want, errCode)
		})
	}
}

func TestSigningRegionLeavesOtherServicesAlone(t *testing.T) {
	iam := &IdentityAccessManagement{region: "eu-west-1"}
	assert.Equal(t, s3err.ErrNone, iam.checkSigningRegion("us-east-1", "iam", false))
	assert.Equal(t, s3err.ErrNone, iam.checkSigningRegion("us-east-1", "sts", false))
	assert.Equal(t, s3err.ErrAuthorizationHeaderWrongRegion, iam.checkSigningRegion("us-east-1", "s3", false))
}

func TestPostPolicyWrongRegion(t *testing.T) {
	iam := newTestIAM()
	iam.region = "eu-west-1"
	form := http.Header{}
	form.Set("X-Amz-Credential", regionTestAccessKey+"/"+time.Now().UTC().Format(yyyymmdd)+"/us-east-1/s3/aws4_request")
	_, errCode := iam.doesPolicySignatureV4Match(context.Background(), form)
	assert.Equal(t, s3err.ErrAuthorizationQueryWrongRegion, errCode)
}

func TestPostPolicyWrongService(t *testing.T) {
	form := http.Header{}
	form.Set("X-Amz-Credential", regionTestAccessKey+"/"+time.Now().UTC().Format(yyyymmdd)+"/us-east-1/ec2/aws4_request")
	_, errCode := newTestIAM().doesPolicySignatureV4Match(context.Background(), form)
	assert.Equal(t, s3err.ErrAuthorizationQueryWrongService, errCode)
}

func TestCredentialScopeNameLength(t *testing.T) {
	iam := newTestIAM()
	for length, want := range map[int]s3err.ErrorCode{
		maxCredentialScopeName:     s3err.ErrNone,
		maxCredentialScopeName + 1: s3err.ErrCredMalformed,
	} {
		name := strings.Repeat("r", length)
		for kind, req := range map[string]*http.Request{"header": headerSignedForRegion(t, name), "presigned": presignedForRegion(t, name)} {
			_, _, _, _, errCode := iam.verifyV4Signature(req, false)
			assert.Equal(t, want, errCode, "%s, region of %d bytes", kind, length)
		}
		for _, scope := range []string{name + "/s3", "us-east-1/" + name} {
			_, errCode := parseCredentialHeader("Credential=" + regionTestAccessKey + "/20270101/" + scope + "/aws4_request")
			assert.Equal(t, want, errCode, "%d bytes", length)
		}
	}
}

func TestOpenModeStillChecksSigningRegion(t *testing.T) {
	iam := &IdentityAccessManagement{region: "eu-west-1"}
	reached := 0
	handler := iam.Auth(func(w http.ResponseWriter, r *http.Request) { reached++ }, "Read")

	for _, tc := range []struct {
		name   string
		req    *http.Request
		status int
	}{
		{"unsigned", httptest.NewRequest(http.MethodGet, "http://s3.example.com/pgbackup?location=", nil), http.StatusOK},
		{"matching region", headerSignedForRegion(t, "eu-west-1"), http.StatusOK},
		{"wrong region", headerSignedForRegion(t, "us-east-1"), http.StatusBadRequest},
		{"presigned wrong region", presignedForRegion(t, "us-east-1"), http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := reached
			rec := httptest.NewRecorder()
			handler(rec, tc.req)
			assert.Equal(t, tc.status, rec.Code)
			assert.Equal(t, tc.status == http.StatusOK, reached > before)
		})
	}
}
