package s3api

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

func TestSeaweedFSHeadersRequireSignatureCoverage(t *testing.T) {
	for header, request := range map[string]struct{ method, path, value string }{
		s3_constants.SeaweedFSVectorSearchMode: {http.MethodPost, "/QueryVectors", "indexed-only"},
		s3_constants.SeaweedFSExtract:          {http.MethodPut, "/bucket/dir/a.zip", "zip"},
	} {
		t.Run(header, func(t *testing.T) {
			testHeaderRequiresSignatureCoverage(t, header, request.value, request.method, "http://127.0.0.1:9000"+request.path)
		})
	}
}

func testHeaderRequiresSignatureCoverage(t *testing.T, header, value, method, url string) {
	const accessKey = "AKIAIOSFODNN7EXAMPLE"
	const secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
	for _, tc := range []struct {
		name              string
		presigned, signed bool
	}{
		{name: "unsigned header"},
		{name: "signed header", signed: true},
		{name: "unsigned presigned header", presigned: true},
		{name: "signed presigned header", presigned: true, signed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			iam := newTestIAM()
			req, err := newTestRequest(method, url, 0, nil)
			if err != nil {
				t.Fatal(err)
			}
			signedHeaders := []string{"host"}
			if tc.signed {
				req.Header.Set(header, value)
				signedHeaders = append(signedHeaders, header)
			}
			if tc.presigned {
				err = preSignV4WithHeaders(iam, req, accessKey, secretKey, 600, signedHeaders)
			} else {
				err = signRequestV4(req, accessKey, secretKey)
				req.Header.Set("Authorization", strings.Replace(req.Header.Get("Authorization"), signV4Algorithm+" ", signV4Algorithm, 1))
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, got := iam.reqSignatureV4Verify(req); got != s3err.ErrNone {
				t.Fatalf("expected valid signature, got %v", got)
			}
			if !tc.signed {
				req.Header.Set(header, value)
				if _, got := iam.reqSignatureV4Verify(req); got != s3err.ErrSignatureDoesNotMatch {
					t.Fatalf("expected the unsigned header to be rejected, got %v", got)
				}
			}
		})
	}
}

// TestVerifySignedHeadersCoverage_Unit exercises the helper directly.
func TestVerifySignedHeadersCoverage_Unit(t *testing.T) {
	tests := []struct {
		name          string
		headers       map[string]string
		signedHeaders []string
		isPresigned   bool
		want          s3err.ErrorCode
	}{
		{
			name:          "no x-amz headers is fine",
			headers:       map[string]string{"Content-Type": "text/plain"},
			signedHeaders: []string{"host"},
			want:          s3err.ErrNone,
		},
		{
			name: "signed x-amz header is accepted",
			headers: map[string]string{
				"X-Amz-Date":    "20250101T000000Z",
				"X-Amz-Tagging": "a=b",
			},
			signedHeaders: []string{"host", "x-amz-date", "x-amz-tagging"},
			want:          s3err.ErrNone,
		},
		{
			name: "unsigned x-amz-tagging is rejected (header-based)",
			headers: map[string]string{
				"X-Amz-Date":    "20250101T000000Z",
				"X-Amz-Tagging": "secret=pwn",
			},
			signedHeaders: []string{"host", "x-amz-date"},
			want:          s3err.ErrSignatureDoesNotMatch,
		},
		{
			name: "unsigned x-amz-meta-* is rejected",
			headers: map[string]string{
				"X-Amz-Meta-Owner": "attacker",
			},
			signedHeaders: []string{"host"},
			want:          s3err.ErrSignatureDoesNotMatch,
		},
		{
			name: "unsigned x-amz-acl is rejected",
			headers: map[string]string{
				"X-Amz-Acl": "public-read",
			},
			signedHeaders: []string{"host"},
			want:          s3err.ErrSignatureDoesNotMatch,
		},
		{
			name: "unsigned x-amz-storage-class is rejected",
			headers: map[string]string{
				"X-Amz-Storage-Class": "GLACIER",
			},
			signedHeaders: []string{"host"},
			want:          s3err.ErrSignatureDoesNotMatch,
		},
		{
			name: "unsigned x-amz-server-side-encryption is rejected",
			headers: map[string]string{
				"X-Amz-Server-Side-Encryption": "AES256",
			},
			signedHeaders: []string{"host"},
			want:          s3err.ErrSignatureDoesNotMatch,
		},
		{
			name: "unsigned x-amz-object-lock-retain-until-date is rejected",
			headers: map[string]string{
				"X-Amz-Object-Lock-Retain-Until-Date": "2099-01-01T00:00:00Z",
			},
			signedHeaders: []string{"host"},
			want:          s3err.ErrSignatureDoesNotMatch,
		},
		{
			name: "unsigned x-amz-security-token is rejected (even presigned)",
			headers: map[string]string{
				"X-Amz-Security-Token": "attacker-token",
			},
			signedHeaders: []string{"host"},
			isPresigned:   true,
			want:          s3err.ErrSignatureDoesNotMatch,
		},
		{
			name: "x-amz-content-sha256 is always exempt (presigned)",
			headers: map[string]string{
				"X-Amz-Content-Sha256": "UNSIGNED-PAYLOAD",
			},
			signedHeaders: []string{"host"},
			isPresigned:   true,
			want:          s3err.ErrNone,
		},
		{
			name: "x-amz-content-sha256 is always exempt (header-based)",
			headers: map[string]string{
				"X-Amz-Content-Sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
			},
			signedHeaders: []string{"host"},
			isPresigned:   false,
			want:          s3err.ErrNone,
		},
		{
			name: "presigned exempts sigv4 query params echoed as headers",
			headers: map[string]string{
				"X-Amz-Algorithm":     "AWS4-HMAC-SHA256",
				"X-Amz-Credential":    "AKIA/20250101/us-east-1/s3/aws4_request",
				"X-Amz-Date":          "20250101T000000Z",
				"X-Amz-Expires":       "3600",
				"X-Amz-SignedHeaders": "host",
				"X-Amz-Signature":     "deadbeef",
			},
			signedHeaders: []string{"host"},
			isPresigned:   true,
			want:          s3err.ErrNone,
		},
		{
			name: "header-based does NOT exempt x-amz-date when unsigned",
			headers: map[string]string{
				"X-Amz-Date": "20250101T000000Z",
			},
			signedHeaders: []string{"host"},
			isPresigned:   false,
			want:          s3err.ErrSignatureDoesNotMatch,
		},
		{
			name: "signed headers match is case-insensitive",
			headers: map[string]string{
				"X-Amz-Tagging": "a=b",
			},
			signedHeaders: []string{"HOST", "X-Amz-Tagging"},
			want:          s3err.ErrNone,
		},
		{
			name: "presigned exempts unsigned SSE-C key headers",
			headers: map[string]string{
				"X-Amz-Server-Side-Encryption-Customer-Algorithm": "AES256",
				"X-Amz-Server-Side-Encryption-Customer-Key":       "key",
				"X-Amz-Server-Side-Encryption-Customer-Key-MD5":   "md5",
			},
			signedHeaders: []string{"host", "x-amz-server-side-encryption-customer-algorithm"},
			isPresigned:   true,
			want:          s3err.ErrNone,
		},
		{
			name: "presigned exempts unsigned SSE-C copy-source key headers",
			headers: map[string]string{
				"X-Amz-Copy-Source-Server-Side-Encryption-Customer-Algorithm": "AES256",
				"X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key":       "key",
				"X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key-MD5":   "md5",
			},
			signedHeaders: []string{"host", "x-amz-copy-source-server-side-encryption-customer-algorithm"},
			isPresigned:   true,
			want:          s3err.ErrNone,
		},
		{
			name: "presigned still requires SSE-C algorithm to be signed",
			headers: map[string]string{
				"X-Amz-Server-Side-Encryption-Customer-Algorithm": "AES256",
				"X-Amz-Server-Side-Encryption-Customer-Key":       "key",
				"X-Amz-Server-Side-Encryption-Customer-Key-MD5":   "md5",
			},
			signedHeaders: []string{"host"},
			isPresigned:   true,
			want:          s3err.ErrSignatureDoesNotMatch,
		},
		{
			name: "header-based does NOT exempt unsigned SSE-C key headers",
			headers: map[string]string{
				"X-Amz-Server-Side-Encryption-Customer-Algorithm": "AES256",
				"X-Amz-Server-Side-Encryption-Customer-Key":       "key",
				"X-Amz-Server-Side-Encryption-Customer-Key-MD5":   "md5",
			},
			signedHeaders: []string{"host", "x-amz-server-side-encryption-customer-algorithm"},
			isPresigned:   false,
			want:          s3err.ErrSignatureDoesNotMatch,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPut, "http://example.com/bucket/key", nil)
			if err != nil {
				t.Fatalf("NewRequest: %v", err)
			}
			for k, v := range tt.headers {
				req.Header.Set(k, v)
			}
			got := verifySignedHeadersCoverage(req, tt.signedHeaders, tt.isPresigned)
			if got != tt.want {
				t.Fatalf("verifySignedHeadersCoverage = %v, want %v", got, tt.want)
			}
		})
	}
}

// A name in SignedHeaders covers only the header that it names. U+0130 and U+212A
// are letters of their own, although they lowercase to i and k.
func TestSignedHeaderNamesAreASCII(t *testing.T) {
	for _, tc := range []struct{ header, listed string }{
		{s3_constants.AmzObjectTagging, "x-amz-tagg\u0130ng"},
		{s3_constants.AmzServerSideEncryptionCustomerAlgorithm, "x-amz-server-s\u0130de-encryption-customer-algorithm"},
		{s3_constants.AmzObjectLockMode, "x-amz-object-loc\u212a-mode"},
	} {
		iam := newTestIAM()
		req, err := newTestRequest(http.MethodPut, "http://127.0.0.1:9000/bucket/key", 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := signRequestV4(req, "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"); err != nil {
			t.Fatal(err)
		}
		// A listed header that the request does not have is not in the signature.
		req.Header.Set("Authorization", strings.Replace(req.Header.Get("Authorization"), "SignedHeaders=", "SignedHeaders="+tc.listed+";", 1))
		if _, got := iam.reqSignatureV4Verify(req); got != s3err.ErrNone {
			t.Fatalf("%q without its header: %v, want none", tc.listed, got)
		}
		req.Header.Set(tc.header, "value")
		if _, got := iam.reqSignatureV4Verify(req); got != s3err.ErrSignatureDoesNotMatch {
			t.Errorf("%s with %q in SignedHeaders: %v, want ErrSignatureDoesNotMatch", tc.header, tc.listed, got)
		}
		for _, presigned := range []bool{false, true} {
			if got := verifySignedHeadersCoverage(req, []string{"host", "x-amz-date", tc.listed}, presigned); got != s3err.ErrSignatureDoesNotMatch {
				t.Errorf("presigned %v, %s covered by %q: %v", presigned, tc.header, tc.listed, got)
			}
			if got := verifySignedHeadersCoverage(req, []string{"host", "X-AMZ-Date", strings.ToUpper(tc.header)}, presigned); got != s3err.ErrNone {
				t.Errorf("presigned %v, %s not covered by its name in upper case: %v", presigned, tc.header, got)
			}
		}
	}
}

// TestPresignedPutRejectsUnsignedTagging exercises the full verification path
// through reqSignatureV4Verify for a presigned URL that signs only `host` but
// whose caller attached an x-amz-tagging header after-the-fact.
func TestPresignedPutRejectsUnsignedTagging(t *testing.T) {
	iam := newTestIAM()

	req, err := newTestRequest(http.MethodPut, "http://127.0.0.1:9000/bucket/key", 0, nil)
	if err != nil {
		t.Fatalf("newTestRequest: %v", err)
	}
	if err := preSignV4(iam, req, "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", 600); err != nil {
		t.Fatalf("preSignV4: %v", err)
	}
	// Attacker appends an unsigned header after the URL was signed.
	req.Header.Set("X-Amz-Tagging", "classification=public")

	_, errCode := iam.reqSignatureV4Verify(req)
	if errCode != s3err.ErrSignatureDoesNotMatch {
		t.Fatalf("expected ErrSignatureDoesNotMatch for unsigned x-amz-tagging, got %v", errCode)
	}
}

// TestPresignedPutAcceptsSignedTagging confirms that a presigned URL whose
// SignedHeaders list covers x-amz-tagging still validates successfully.
func TestPresignedPutAcceptsSignedTagging(t *testing.T) {
	iam := newTestIAM()

	req, err := newTestRequest(http.MethodPut, "http://127.0.0.1:9000/bucket/key", 0, nil)
	if err != nil {
		t.Fatalf("newTestRequest: %v", err)
	}
	req.Header.Set("X-Amz-Tagging", "classification=public")
	if err := preSignV4WithHeaders(iam, req, "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", 600, []string{"host", "x-amz-tagging"}); err != nil {
		t.Fatalf("preSignV4WithHeaders: %v", err)
	}

	_, errCode := iam.reqSignatureV4Verify(req)
	if errCode != s3err.ErrNone {
		t.Fatalf("expected ErrNone for signed x-amz-tagging, got %v", errCode)
	}
}

// TestPresignedGetAcceptsUnsignedSSECKeyHeaders mirrors the AWS SDK presign
// flow for SSE-C objects: only the algorithm header is signed while the key
// and key-MD5 headers are attached to the request unsigned.
func TestPresignedGetAcceptsUnsignedSSECKeyHeaders(t *testing.T) {
	iam := newTestIAM()

	req, err := newTestRequest(http.MethodGet, "http://127.0.0.1:9000/bucket/key", 0, nil)
	if err != nil {
		t.Fatalf("newTestRequest: %v", err)
	}
	req.Header.Set("X-Amz-Server-Side-Encryption-Customer-Algorithm", "AES256")
	if err := preSignV4WithHeaders(iam, req, "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", 600, []string{"host", "x-amz-server-side-encryption-customer-algorithm"}); err != nil {
		t.Fatalf("preSignV4WithHeaders: %v", err)
	}
	req.Header.Set("X-Amz-Server-Side-Encryption-Customer-Key", "MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=")
	req.Header.Set("X-Amz-Server-Side-Encryption-Customer-Key-MD5", "md5")

	_, errCode := iam.reqSignatureV4Verify(req)
	if errCode != s3err.ErrNone {
		t.Fatalf("expected ErrNone for presigned SSE-C with unsigned key headers, got %v", errCode)
	}
}

// preSignV4WithHeaders is a test helper that builds a presigned URL whose
// SignedHeaders list covers the specified headers (which must already be set
// on the request), then computes the signature over those headers and
// attaches X-Amz-Signature.
func preSignV4WithHeaders(_ *IdentityAccessManagement, req *http.Request, accessKey, secretKey string, expires int64, signedHeaders []string) error {
	now := time.Now().UTC()
	dateStr := now.Format(iso8601Format)

	scope := fmt.Sprintf("%s/%s/%s/%s", now.Format(yyyymmdd), "us-east-1", "s3", "aws4_request")
	credential := fmt.Sprintf("%s/%s", accessKey, scope)

	normalized := make([]string, 0, len(signedHeaders))
	for _, h := range signedHeaders {
		normalized = append(normalized, strings.ToLower(h))
	}
	sort.Strings(normalized)

	query := req.URL.Query()
	query.Set("X-Amz-Algorithm", signV4Algorithm)
	query.Set("X-Amz-Credential", credential)
	query.Set("X-Amz-Date", dateStr)
	query.Set("X-Amz-Expires", fmt.Sprintf("%d", expires))
	query.Set("X-Amz-SignedHeaders", strings.Join(normalized, ";"))
	req.URL.RawQuery = query.Encode()

	hashedPayload := query.Get("X-Amz-Content-Sha256")
	if hashedPayload == "" {
		hashedPayload = unsignedPayload
	}

	extracted := make(http.Header)
	for _, h := range normalized {
		if h == "host" {
			extracted[h] = []string{req.Host}
			continue
		}
		if values, ok := req.Header[http.CanonicalHeaderKey(h)]; ok {
			extracted[h] = values
		}
	}

	canonicalRequest := getCanonicalRequest(extracted, hashedPayload, req.URL.RawQuery, req.URL.Path, req.Method, signV4TrimAll)
	stringToSign := getStringToSign(canonicalRequest, now, scope)
	signingKey := getSigningKey(secretKey, now.Format(yyyymmdd), "us-east-1", "s3")
	signature := getSignature(signingKey, stringToSign)

	query.Set("X-Amz-Signature", signature)
	req.URL.RawQuery = query.Encode()
	return nil
}

// TestPresignedPutRejectsUnsignedMetadataHeaders checks a spread of
// security-relevant headers that the PUT handler persists.
func TestPresignedPutRejectsUnsignedMetadataHeaders(t *testing.T) {
	dangerous := []struct {
		name   string
		header string
		value  string
	}{
		{"acl", "X-Amz-Acl", "public-read"},
		{"user-metadata", "X-Amz-Meta-Owner", "attacker"},
		{"storage-class", "X-Amz-Storage-Class", "GLACIER"},
		{"server-side-encryption", "X-Amz-Server-Side-Encryption", "AES256"},
		{"sse-kms-key-id", "X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id", "kms-key"},
		{"object-lock-mode", "X-Amz-Object-Lock-Mode", "GOVERNANCE"},
		{"object-lock-retain-until", "X-Amz-Object-Lock-Retain-Until-Date", "2099-01-01T00:00:00Z"},
		{"website-redirect-location", "X-Amz-Website-Redirect-Location", "https://attacker.example/"},
		{"grant-full-control", "X-Amz-Grant-Full-Control", "id=attacker"},
	}

	for _, c := range dangerous {
		t.Run(c.name, func(t *testing.T) {
			iam := newTestIAM()

			req, err := newTestRequest(http.MethodPut, "http://127.0.0.1:9000/bucket/key", 0, nil)
			if err != nil {
				t.Fatalf("newTestRequest: %v", err)
			}
			if err := preSignV4(iam, req, "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", 600); err != nil {
				t.Fatalf("preSignV4: %v", err)
			}
			req.Header.Set(c.header, c.value)

			_, errCode := iam.reqSignatureV4Verify(req)
			if errCode != s3err.ErrSignatureDoesNotMatch {
				t.Fatalf("expected rejection for unsigned %s, got %v", c.header, errCode)
			}
		})
	}
}

// TestParseSignV4MissingFields exercises how a truncated Authorization header
// maps to the AWS error code for the absent field.
func TestParseSignV4MissingFields(t *testing.T) {
	valid := "AWS4-HMAC-SHA256 Credential=AKIA/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=0123456789abcdef"

	tests := []struct {
		name string
		auth string
		want s3err.ErrorCode
	}{
		{"valid", valid, s3err.ErrNone},
		{"no signature field", "AWS4-HMAC-SHA256 Credential=AKIA/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date", s3err.ErrAuthorizationHeaderMalformed},
		{"empty signature field", "AWS4-HMAC-SHA256 Credential=AKIA/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, ", s3err.ErrAuthorizationHeaderMalformed},
		{"no credential field", "AWS4-HMAC-SHA256 SignedHeaders=host;x-amz-date, Signature=0123456789abcdef", s3err.ErrInvalidArgument},
		{"leading comma after dropping credential", "AWS4-HMAC-SHA256 , SignedHeaders=host;x-amz-date, Signature=0123456789abcdef", s3err.ErrInvalidArgument},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, got := parseSignV4(tt.auth)
			if got != tt.want {
				t.Fatalf("parseSignV4() = %v, want %v", got, tt.want)
			}
		})
	}
}
