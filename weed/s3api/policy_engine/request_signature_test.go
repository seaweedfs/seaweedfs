package policy_engine

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestSignatureConditionKeys(t *testing.T) {
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	const (
		urlV4    = "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=key%2F20261231%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20261231T115000Z"
		urlV2    = "AWSAccessKeyId=key&Expires=1&Signature=sig"
		headerV4 = "AWS4-HMAC-SHA256 Credential=key/20261231/us-east-1/s3/aws4_request"
		headerV2 = "AWS key:sig"
	)
	for _, tc := range []struct {
		name, query, header    string
		authType, version, age string
	}{
		{"header, V4", "", headerV4, "REST-HEADER", "AWS4-HMAC-SHA256", ""},
		{"header, V2", "", headerV2, "REST-HEADER", "AWS", ""},
		{"URL, V4", urlV4, "", "REST-QUERY-STRING", "AWS4-HMAC-SHA256", "600000"},
		{"URL, V2", urlV2, "", "REST-QUERY-STRING", "AWS", "0"},
		{"not signed", "", "", "", "", ""},
		{"a token", "", "Bearer token", "", "", ""},
		// Authentication checks one signature and ignores the rest.
		{"URL, V4, and a header that is ignored", urlV4, "AWS4-HMAC-SHA256 x", "REST-QUERY-STRING", "AWS4-HMAC-SHA256", "600000"},
		{"URL, V4, and a header of no kind", urlV4, "x", "REST-QUERY-STRING", "AWS4-HMAC-SHA256", "600000"},
		{"URL, V4, and a token", urlV4, "Bearer token", "REST-QUERY-STRING", "AWS4-HMAC-SHA256", "600000"},
		{"URL, V2, and a header that is ignored", urlV2, headerV4, "REST-QUERY-STRING", "AWS", "0"},
		{"header, V2, and a URL that is ignored", urlV4, headerV2, "REST-HEADER", "AWS", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/bucket/key?"+tc.query, nil)
			if tc.header != "" {
				r.Header.Set("Authorization", tc.header)
			}
			values := RequestConditionValues(r.WithContext(WithRequestTime(r.Context(), now)))
			for key, want := range map[string]string{"s3:authType": tc.authType, "s3:signatureversion": tc.version, "s3:signatureAge": tc.age} {
				got := values[key]
				if want == "" && got != nil || want != "" && (len(got) != 1 || got[0] != want) {
					t.Errorf("%s = %v, want %q", key, got, want)
				}
			}
		})
	}
}

// The policy of the AWS page on a minimum TLS version.
func TestTlsVersionConditionKey(t *testing.T) {
	engine := NewPolicyEngine()
	if err := engine.SetBucketPolicy("bucket", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:PutObject",
		"Resource":["arn:aws:s3:::bucket","arn:aws:s3:::bucket/*"],"Condition":{"NumericLessThan":{"s3:TlsVersion":1.2}}}]}`); err != nil {
		t.Fatal(err)
	}
	for version, want := range map[uint16]PolicyEvaluationResult{
		0:                PolicyResultIndeterminate, // no TLS here: aws:SecureTransport tells
		tls.VersionTLS11: PolicyResultDeny,
		tls.VersionTLS12: PolicyResultIndeterminate,
		tls.VersionTLS13: PolicyResultIndeterminate,
	} {
		r := httptest.NewRequest(http.MethodPut, "/bucket/key", nil)
		if version != 0 {
			r.TLS = &tls.ConnectionState{Version: version}
		}
		got := engine.EvaluatePolicy("bucket", &PolicyEvaluationArgs{
			Action: "s3:PutObject", Resource: "arn:aws:s3:::bucket/key", Principal: "*", Conditions: engine.ExtractConditionValuesFromRequest(r),
		})
		if got != want {
			t.Errorf("TLS version %x: %v, want %v", version, got, want)
		}
	}
}
