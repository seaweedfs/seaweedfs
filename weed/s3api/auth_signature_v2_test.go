package s3api

import (
	"context"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

func setupTestIAMForV2Auth() *IdentityAccessManagement {
	iam := &IdentityAccessManagement{
		identities:     []*Identity{},
		accessKeyIdent: make(map[string]*Identity),
	}

	testCred := &Credential{
		AccessKey: "AKIAIOSFODNN7EXAMPLE",
		SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}

	testIdentity := &Identity{
		Name:        "testUser",
		Account:     &AccountAdmin,
		Credentials: []*Credential{testCred},
		Actions: []Action{
			s3_constants.ACTION_ADMIN,
		},
	}

	iam.identities = append(iam.identities, testIdentity)
	iam.accessKeyIdent[testCred.AccessKey] = testIdentity

	return iam
}

func TestValidateV2AuthHeader(t *testing.T) {
	tests := []struct {
		name              string
		authHeader        string
		expectedAccessKey string
		expectedError     s3err.ErrorCode
	}{
		{
			name:              "valid auth header with space",
			authHeader:        "AWS AKIAIOSFODNN7EXAMPLE:frJIUN8DYpKDtOLCwo//yllqDzg=",
			expectedAccessKey: "AKIAIOSFODNN7EXAMPLE",
			expectedError:     s3err.ErrNone,
		},
		{
			name:          "empty auth header",
			authHeader:    "",
			expectedError: s3err.ErrAuthHeaderEmpty,
		},
		{
			name:          "wrong algorithm prefix",
			authHeader:    "HMAC AKIAIOSFODNN7EXAMPLE:signature",
			expectedError: s3err.ErrSignatureVersionNotSupported,
		},
		{
			name:          "algorithm prefix without space",
			authHeader:    "AWSXAKIAIOSFODNN7EXAMPLE:signature",
			expectedError: s3err.ErrSignatureVersionNotSupported,
		},
		{
			name:          "missing colon separator",
			authHeader:    "AWS AKIAIOSFODNN7EXAMPLE",
			expectedError: s3err.ErrMissingFields,
		},
		{
			name:          "empty access key",
			authHeader:    "AWS :signature",
			expectedError: s3err.ErrInvalidAccessKeyID,
		},
		{
			name:          "empty signature",
			authHeader:    "AWS AKIAIOSFODNN7EXAMPLE:",
			expectedError: s3err.ErrMissingFields,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			accessKey, errCode := validateV2AuthHeader(tt.authHeader)

			if errCode != tt.expectedError {
				t.Errorf("validateV2AuthHeader() error = %v, want %v", errCode, tt.expectedError)
			}

			if errCode == s3err.ErrNone && accessKey != tt.expectedAccessKey {
				t.Errorf("validateV2AuthHeader() accessKey = %q, want %q", accessKey, tt.expectedAccessKey)
			}
		})
	}
}

func TestSignatureV2Format(t *testing.T) {
	cred := &Credential{
		AccessKey: "AKIAIOSFODNN7EXAMPLE",
		SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}

	headers := http.Header{}
	headers.Set("Date", "Mon, 09 Sep 2011 23:36:00 GMT")

	signature := signatureV2(cred, "GET", "/bucket/object", "", headers)

	// Verify format: "AWS <AccessKey>:<Signature>" with space after AWS
	expectedPrefix := "AWS " + cred.AccessKey + ":"
	if len(signature) < len(expectedPrefix) {
		t.Fatalf("Signature too short: %s", signature)
	}

	actualPrefix := signature[:len(expectedPrefix)]
	if actualPrefix != expectedPrefix {
		t.Errorf("Signature prefix = %q, want %q", actualPrefix, expectedPrefix)
	}
}

func TestDoesSignV2Match(t *testing.T) {
	date := time.Now().UTC().Format(http.TimeFormat)
	iam := setupTestIAMForV2Auth()
	cred := &Credential{
		AccessKey: "AKIAIOSFODNN7EXAMPLE",
		SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}

	tests := []struct {
		name          string
		method        string
		path          string
		query         string
		headers       map[string]string
		authOverride  string
		expectedError s3err.ErrorCode
		expectIdent   bool
	}{
		{
			name:          "valid GET request",
			method:        "GET",
			path:          "/bucket/object",
			query:         "",
			headers:       map[string]string{"Date": date},
			expectedError: s3err.ErrNone,
			expectIdent:   true,
		},
		{
			name:   "valid PUT request with content headers",
			method: "PUT",
			path:   "/bucket/object",
			query:  "",
			headers: map[string]string{
				"Date":         date,
				"Content-Type": "text/plain",
				"Content-Md5":  "c8fdb181845a4ca6b8fec737b3581d76",
			},
			expectedError: s3err.ErrNone,
			expectIdent:   true,
		},
		{
			name:   "request with query parameters",
			method: "GET",
			path:   "/bucket/object",
			query:  "acl&versionId=123",
			headers: map[string]string{
				"Date": date,
			},
			expectedError: s3err.ErrNone,
			expectIdent:   true,
		},
		{
			name:   "request with x-amz headers",
			method: "PUT",
			path:   "/bucket/object",
			query:  "",
			headers: map[string]string{
				"Date":                date,
				"x-amz-storage-class": "REDUCED_REDUNDANCY",
				"x-amz-meta-custom":   "value",
			},
			expectedError: s3err.ErrNone,
			expectIdent:   true,
		},
		{
			name:          "invalid signature",
			method:        "GET",
			path:          "/bucket/object",
			query:         "",
			headers:       map[string]string{"Date": date},
			authOverride:  "AWS AKIAIOSFODNN7EXAMPLE:invalidSignature123456==",
			expectedError: s3err.ErrSignatureDoesNotMatch,
			expectIdent:   false,
		},
		{
			name:          "non-existent access key",
			method:        "GET",
			path:          "/bucket/object",
			query:         "",
			headers:       map[string]string{"Date": date},
			authOverride:  "AWS NONEXISTENTKEY:signature==",
			expectedError: s3err.ErrInvalidAccessKeyID,
			expectIdent:   false,
		},
		{
			name:          "empty authorization header",
			method:        "GET",
			path:          "/bucket/object",
			query:         "",
			headers:       map[string]string{"Date": date},
			authOverride:  "",
			expectedError: s3err.ErrAuthHeaderEmpty,
			expectIdent:   false,
		},
		{
			name:          "malformed auth - missing signature",
			method:        "GET",
			path:          "/bucket/object",
			query:         "",
			headers:       map[string]string{"Date": date},
			authOverride:  "AWS AKIAIOSFODNN7EXAMPLE",
			expectedError: s3err.ErrMissingFields,
			expectIdent:   false,
		},
		{
			name:          "malformed auth - wrong prefix",
			method:        "GET",
			path:          "/bucket/object",
			query:         "",
			headers:       map[string]string{"Date": date},
			authOverride:  "HMAC AKIAIOSFODNN7EXAMPLE:sig",
			expectedError: s3err.ErrSignatureVersionNotSupported,
			expectIdent:   false,
		},
		{
			name:          "malformed auth - no space after AWS",
			method:        "GET",
			path:          "/bucket/object",
			query:         "",
			headers:       map[string]string{"Date": date},
			authOverride:  "AWSAKIAIOSFODNN7EXAMPLE:signature==",
			expectedError: s3err.ErrSignatureVersionNotSupported,
			expectIdent:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := "http://example.com" + tt.path
			if tt.query != "" {
				url += "?" + tt.query
			}
			req, err := http.NewRequest(tt.method, url, nil)
			if err != nil {
				t.Fatalf("Failed to create request: %v", err)
			}

			for key, value := range tt.headers {
				req.Header.Set(key, value)
			}

			var authHeader string
			if tt.authOverride != "" {
				authHeader = tt.authOverride
			} else {
				authHeader = signatureV2(cred, req.Method, req.URL.Path, req.URL.Query().Encode(), req.Header)
			}
			if tt.name != "empty authorization header" {
				req.Header.Set("Authorization", authHeader)
			}

			identity, errCode := iam.doesSignV2Match(req)

			if errCode != tt.expectedError {
				t.Errorf("doesSignV2Match() error = %v, want %v", errCode, tt.expectedError)
			}

			if tt.expectIdent && identity == nil {
				t.Error("Expected non-nil identity")
			}

			if !tt.expectIdent && identity != nil {
				t.Error("Expected nil identity")
			}

			if identity != nil && identity.Name != "testUser" {
				t.Errorf("Identity name = %q, want %q", identity.Name, "testUser")
			}
		})
	}
}

// The Date line is empty when x-amz-date is set, and Date is not signed then: its
// value must not change the other lines.
func TestSignV2IgnoresDateNextToAmzDate(t *testing.T) {
	iam := setupTestIAMForV2Auth()
	cred := iam.identities[0].Credentials[0]
	amzDate := time.Now().UTC().Format(http.TimeFormat)
	const md5, plain = "1B2M2Y8AsgTpgAmY7PhCfg==", "text/plain"
	const ok, refused = s3err.ErrNone, s3err.ErrSignatureDoesNotMatch

	for _, tc := range []struct {
		name, signedType               string
		method, md5, contentType, date string
		want                           s3err.ErrorCode
	}{
		{"as signed", plain, "PUT", md5, plain, "", ok},
		{"with Date", plain, "PUT", md5, plain, amzDate, ok},
		{"Date equals the end of a signed line", plain, "PUT", md5, plain, "plain", ok},
		{"longer Content-Type", plain, "PUT", md5, "text/plain, text/html", ", text/html", refused},
		{"Content-Type where none is signed", "", "PUT", md5, "text/html", "text/html", refused},
		{"longer Content-MD5", plain, "PUT", md5 + "x", plain, "x", refused},
		{"longer method", plain, "PUTX", md5, plain, "X", refused},
	} {
		// As a client signs it, with an empty Date line.
		signature := calculateSignatureV2("PUT\n"+md5+"\n"+tc.signedType+"\n\nx-amz-date:"+amzDate+"\n/bucket/object", cred.SecretKey)
		req := httptest.NewRequest(tc.method, "http://example.com/bucket/object", nil)
		req.Header.Set("Content-Md5", tc.md5)
		req.Header.Set("Content-Type", tc.contentType)
		req.Header.Set("Date", tc.date)
		req.Header.Set("X-Amz-Date", amzDate)
		req.Header.Set("Authorization", signV2Algorithm+" "+cred.AccessKey+":"+signature)
		if _, errCode := iam.doesSignV2Match(req); errCode != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, errCode, tc.want)
		}
	}
}

func TestDoesSignV2MatchUnicodePath(t *testing.T) {
	iam := setupTestIAMForV2Auth()
	cred := &Credential{
		AccessKey: "AKIAIOSFODNN7EXAMPLE",
		SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}

	tests := []struct {
		name string
		path string
	}{
		{
			name: "CJK conversation key from ai-dial-core",
			path: "/dialcore/core/Users/test-user/conversations/qwen3.5-35b-a3b__%E5%A4%9A%E7%9D%87%E3%80%82",
		},
		{
			name: "Japanese filename from issue 8598",
			path: "/voyage-dev1/public/1773200112088-998898991/%E3%81%9F%E3%81%82%E3%81%84%E3%81%BEd%C2%B7.jpg",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, "http://example.com"+tt.path, nil)
			if err != nil {
				t.Fatalf("Failed to create request: %v", err)
			}
			req.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))

			// Clients (jclouds, AWS SDK) sign percent-encoded paths, not decoded Path.
			authHeader := signatureV2(cred, req.Method, tt.path, req.URL.Query().Encode(), req.Header)
			req.Header.Set("Authorization", authHeader)

			identity, errCode := iam.doesSignV2Match(req)
			if errCode != s3err.ErrNone {
				t.Fatalf("doesSignV2Match() error = %v, want %v; path=%q escaped=%q",
					errCode, s3err.ErrNone, req.URL.Path, req.URL.EscapedPath())
			}
			if identity == nil {
				t.Fatal("Expected non-nil identity")
			}
		})
	}
}

// A correctly signed request is good for 15 minutes around its time stamp, which
// is x-amz-date when both headers are there. Without that a captured request can
// be replayed for as long as the key lives.
func TestDoesSignV2MatchChecksTheDate(t *testing.T) {
	iam := setupTestIAMForV2Auth()
	cred := iam.identities[0].Credentials[0]
	at := func(offset time.Duration, layout string) string { return time.Now().UTC().Add(offset).Format(layout) }
	const rfc2822 = "Mon, 2 Jan 2006 15:04:05 -0700"

	for _, tt := range []struct {
		name, date, amzDate string
		want                s3err.ErrorCode
	}{
		{"now", at(0, http.TimeFormat), "", s3err.ErrNone},
		{"14 minutes ago", at(-14*time.Minute, http.TimeFormat), "", s3err.ErrNone},
		{"14 minutes ahead", at(14*time.Minute, http.TimeFormat), "", s3err.ErrNone},
		{"16 minutes ago", at(-16*time.Minute, http.TimeFormat), "", s3err.ErrRequestTimeTooSkewed},
		{"16 minutes ahead", at(16*time.Minute, http.TimeFormat), "", s3err.ErrRequestTimeTooSkewed},
		{"before 1970", "Tue, 07 Jul 1950 21:53:04 GMT", "", s3err.ErrMissingDateHeader},
		{"x-amz-date alone", "", at(0, http.TimeFormat), s3err.ErrNone},
		{"stale x-amz-date alone", "", at(-time.Hour, http.TimeFormat), s3err.ErrRequestTimeTooSkewed},
		{"fresh x-amz-date over a stale Date", at(-time.Hour, http.TimeFormat), at(0, http.TimeFormat), s3err.ErrNone},
		{"stale x-amz-date over a fresh Date", at(0, http.TimeFormat), at(-time.Hour, http.TimeFormat), s3err.ErrRequestTimeTooSkewed},
		{"numeric zone", time.Now().In(time.FixedZone("", 7*3600)).Format(rfc2822), "", s3err.ErrNone},
		{"stale, numeric zone", time.Now().Add(-time.Hour).In(time.FixedZone("", 7*3600)).Format(rfc2822), "", s3err.ErrRequestTimeTooSkewed},
		{"numeric zone and a comment", time.Now().In(time.FixedZone("", -8*3600)).Format(rfc2822) + " (PST)", "", s3err.ErrNone},
		{"UTC", at(0, "Mon, 02 Jan 2006 15:04:05 UTC"), "", s3err.ErrNone},
		{"UT", at(0, "Mon, 02 Jan 2006 15:04:05 UT"), "", s3err.ErrNone},
		{"asctime", at(0, time.ANSIC), "", s3err.ErrNone},
		{"RFC 850", at(0, "Monday, 02-Jan-06 15:04:05 GMT"), "", s3err.ErrNone},
		// Read as UTC, a request signed 9 hours ago in Tokyo is a fresh one.
		{"stale, named zone", at(0, "Mon, 02 Jan 2006 15:04:05 JST"), "", s3err.ErrMissingDateHeader},
		{"stale, named zone and a comment", at(0, "Mon, 02 Jan 2006 15:04:05 JST (Tokyo)"), "", s3err.ErrMissingDateHeader},
		{"stale, named zone in RFC 850", at(0, "Monday, 02-Jan-06 15:04:05 JST"), "", s3err.ErrMissingDateHeader},
		{"stale, named zone in x-amz-date", "", at(0, "Mon, 02 Jan 2006 15:04:05 JST"), s3err.ErrMissingDateHeader},
		{"now, named zone", at(-8*time.Hour, "Mon, 02 Jan 2006 15:04:05 PST"), "", s3err.ErrMissingDateHeader},
		{"ISO 8601", "", at(0, iso8601Format), s3err.ErrNone},
		{"no date", "", "", s3err.ErrMissingDateHeader},
		{"unreadable", "yesterday", "", s3err.ErrMissingDateHeader},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "http://example.com/bucket/object", nil)
			for name, value := range map[string]string{"Date": tt.date, "X-Amz-Date": tt.amzDate} {
				if value != "" {
					req.Header.Set(name, value)
				}
			}
			req.Header.Set("Authorization", signatureV2(cred, req.Method, req.URL.Path, "", req.Header))

			if _, errCode := iam.doesSignV2Match(req); errCode != tt.want {
				t.Errorf("doesSignV2Match() error = %v, want %v", errCode, tt.want)
			}
		})
	}
}

func TestDoesSignV2MatchRefusesAnEmptyAmzDate(t *testing.T) {
	iam := setupTestIAMForV2Auth()
	cred := iam.identities[0].Credentials[0]
	req := httptest.NewRequest(http.MethodGet, "http://example.com/bucket/object", nil)
	req.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
	req.Header.Set("X-Amz-Date", "")
	req.Header.Set("Authorization", signatureV2(cred, req.Method, req.URL.Path, "", req.Header))

	if _, errCode := iam.doesSignV2Match(req); errCode != s3err.ErrMissingDateHeader {
		t.Errorf("doesSignV2Match() error = %v, want %v", errCode, s3err.ErrMissingDateHeader)
	}
}

func TestDoesPresignV2MatchUnicodePath(t *testing.T) {
	iam := setupTestIAMForV2Auth()
	cred := &Credential{
		AccessKey: "AKIAIOSFODNN7EXAMPLE",
		SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}

	path := "/dialcore/core/Users/test-user/conversations/qwen3.5-35b-a3b__%E5%A4%9A%E7%9D%87%E3%80%82"
	expires := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)

	req, err := http.NewRequest(http.MethodGet, "http://example.com"+path, nil)
	if err != nil {
		t.Fatalf("Failed to create request: %v", err)
	}

	query := req.URL.Query()
	query.Set("AWSAccessKeyId", cred.AccessKey)
	query.Set("Expires", expires)
	query.Set("Signature", preSignatureV2(cred, req.Method, path, query.Encode(), req.Header, expires))
	req.URL.RawQuery = query.Encode()

	identity, errCode := iam.doesPresignV2SignatureMatch(req)
	if errCode != s3err.ErrNone {
		t.Fatalf("doesPresignV2SignatureMatch() error = %v, want %v; path=%q escaped=%q",
			errCode, s3err.ErrNone, req.URL.Path, req.URL.EscapedPath())
	}
	if identity == nil {
		t.Fatal("Expected non-nil identity")
	}
}

func presignV2ForTest(t *testing.T, cred *Credential, method, path, signedQuery string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(method, "http://example.com"+path, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.URL.RawQuery = signedQuery
	expires := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
	query := req.URL.Query()
	query.Set("AWSAccessKeyId", cred.AccessKey)
	query.Set("Expires", expires)
	query.Set("Signature", preSignatureV2(cred, method, req.URL.EscapedPath(), req.URL.Query().Encode(), req.Header, expires))
	req.URL.RawQuery = query.Encode()
	return req
}

func TestSignatureV2CoversOperationSubresources(t *testing.T) {
	if !sort.StringsAreSorted(resourceList) {
		t.Fatal("resourceList must stay in byte order")
	}
	signed := make(map[string]bool, len(resourceList))
	for _, key := range resourceList {
		signed[key] = true
	}
	// list-type picks ListObjectsV2 over V1, the same action, and V2 clients never sign it.
	for key := range operationSubresources {
		if key != "list-type" && !signed[key] {
			t.Errorf("operation subresource %q is not covered by signature V2", key)
		}
	}
	for key := range bucketQueryActions {
		if !signed[key] {
			t.Errorf("bucket subresource %q is not covered by signature V2", key)
		}
	}
}

func TestSignatureV2RejectsAppendedSubresource(t *testing.T) {
	iam := setupTestIAMForV2Auth()
	cred := &Credential{
		AccessKey: "AKIAIOSFODNN7EXAMPLE",
		SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}

	if _, errCode := iam.doesPresignV2SignatureMatch(presignV2ForTest(t, cred, http.MethodPut, "/bucket/key", "")); errCode != s3err.ErrNone {
		t.Fatalf("presigned PUT as issued: %v", errCode)
	}

	for key := range operationSubresources {
		if key == "list-type" {
			continue
		}
		t.Run("presigned_"+key, func(t *testing.T) {
			req := presignV2ForTest(t, cred, http.MethodPut, "/bucket/key", "")
			req.URL.RawQuery += "&" + key
			if _, errCode := iam.doesPresignV2SignatureMatch(req); errCode != s3err.ErrSignatureDoesNotMatch {
				t.Fatalf("presigned PUT with unsigned %q: got %v, want %v", key, errCode, s3err.ErrSignatureDoesNotMatch)
			}
		})
		t.Run("header_"+key, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPut, "http://example.com/bucket/key", nil)
			if err != nil {
				t.Fatalf("new request: %v", err)
			}
			req.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
			req.Header.Set("Authorization", signatureV2(cred, req.Method, req.URL.EscapedPath(), req.URL.Query().Encode(), req.Header))
			req.URL.RawQuery = key
			if _, errCode := iam.doesSignV2Match(req); errCode != s3err.ErrSignatureDoesNotMatch {
				t.Fatalf("signed PUT with unsigned %q: got %v, want %v", key, errCode, s3err.ErrSignatureDoesNotMatch)
			}
		})
	}
}

// "part" makes GetPart, which returns data, of a request for the list of parts.
func TestSignatureV2CoversPart(t *testing.T) {
	iam := setupTestIAMForV2Auth()
	cred := &Credential{
		AccessKey: "AKIAIOSFODNN7EXAMPLE",
		SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}
	const query = "part&partNumber=1&uploadId=u"
	if _, errCode := iam.doesPresignV2SignatureMatch(presignV2ForTest(t, cred, http.MethodGet, "/bucket/key", query)); errCode != s3err.ErrNone {
		t.Fatalf("presigned GetPart: %v", errCode)
	}
	req := presignV2ForTest(t, cred, http.MethodGet, "/bucket/key", strings.TrimPrefix(query, "part&"))
	req.URL.RawQuery += "&part"
	if _, errCode := iam.doesPresignV2SignatureMatch(req); errCode != s3err.ErrSignatureDoesNotMatch {
		t.Fatalf("presigned ListParts with unsigned part: got %v, want %v", errCode, s3err.ErrSignatureDoesNotMatch)
	}
}

// A PUT is unpacked into the archive's members only when its signer asked for it.
func TestSignatureV2CoversTheRequestToExtract(t *testing.T) {
	iam := setupTestIAMForV2Auth()
	cred := &Credential{
		AccessKey: "AKIAIOSFODNN7EXAMPLE",
		SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}
	signed := func(query string) *http.Request {
		req, err := http.NewRequest(http.MethodPut, "http://example.com/bucket/dir/a.zip?"+query, nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
		req.Header.Set("Authorization", signatureV2(cred, req.Method, req.URL.EscapedPath(), query, req.Header))
		return req
	}
	presigned := func(query string) *http.Request {
		return presignV2ForTest(t, cred, http.MethodPut, "/bucket/dir/a.zip", query)
	}
	for name, sign := range map[string]func(query string) *http.Request{"header": signed, "presigned": presigned} {
		for query, edit := range map[string]func(*http.Request){"": nil, "extract=zip": nil,
			"&added":  func(r *http.Request) { r.URL.RawQuery += "&extract=zip" },
			"&header": func(r *http.Request) { r.Header.Set(s3_constants.SeaweedFSExtract, "zip") },
		} {
			t.Run(name+" "+query, func(t *testing.T) {
				want, signedQuery := s3err.ErrNone, query
				if edit != nil {
					want, signedQuery = s3err.ErrSignatureDoesNotMatch, ""
				}
				req := sign(signedQuery)
				if edit != nil {
					edit(req)
				}
				if _, errCode := iam.isReqAuthenticatedV2(req); errCode != want {
					t.Fatalf("got %v, want %v", errCode, want)
				}
			})
		}
	}
}

func TestPresignV2AcceptsClientSignedSubresource(t *testing.T) {
	iam := setupTestIAMForV2Auth()
	cred := &Credential{
		AccessKey: "AKIAIOSFODNN7EXAMPLE",
		SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}
	expires := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)

	tests := []struct {
		method, rawQuery, resource string
	}{
		{http.MethodPut, "tagging", "/bucket/key?tagging"},
		{http.MethodGet, "tagging&versionId=v1", "/bucket/key?tagging&versionId=v1"},
		{http.MethodGet, "cors", "/bucket?cors"},
		{http.MethodPut, "retention", "/bucket/key?retention"},
	}
	for _, tt := range tests {
		t.Run(tt.method+"_"+tt.rawQuery, func(t *testing.T) {
			// The string to sign a V2 client builds: verb, MD5, type, expiry, resource.
			signature := calculateSignatureV2(tt.method+"\n\n\n"+expires+"\n"+tt.resource, cred.SecretKey)
			path := tt.resource[:strings.Index(tt.resource, "?")]
			req, err := http.NewRequest(tt.method, "http://example.com"+path+"?"+tt.rawQuery, nil)
			if err != nil {
				t.Fatalf("new request: %v", err)
			}
			query := req.URL.Query()
			query.Set("AWSAccessKeyId", cred.AccessKey)
			query.Set("Expires", expires)
			query.Set("Signature", signature)
			req.URL.RawQuery = query.Encode()
			if _, errCode := iam.doesPresignV2SignatureMatch(req); errCode != s3err.ErrNone {
				t.Fatalf("client-signed %s: got %v", tt.resource, errCode)
			}
		})
	}
}

// boto3 signs the bucket of a path "/bucket" with a slash behind it, and every
// client signs the response-* values without the escapes of the URL.
func TestSignatureV2SignsTheResourceAsClientsDo(t *testing.T) {
	iam := setupTestIAMForV2Auth()
	cred := &Credential{
		AccessKey: "AKIAIOSFODNN7EXAMPLE",
		SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}
	const disposition = "?response-content-disposition=attachment%3B+filename%3D%22R%26D+1.txt%22"
	for _, tt := range []struct {
		uri, resource string
		want          s3err.ErrorCode
	}{
		{"/bucket?versioning", "/bucket/?versioning", s3err.ErrNone},
		{"/bucket?versioning", "/bucket?versioning", s3err.ErrNone},
		{"/bucket?list-type=2", "/bucket/", s3err.ErrNone},
		{"/bucket/", "/bucket/", s3err.ErrNone},
		{"/bucket/", "/bucket", s3err.ErrSignatureDoesNotMatch},
		{"/bucket?versioning", "/bucket/", s3err.ErrSignatureDoesNotMatch},
		{"/bucket/key", "/bucket/key/", s3err.ErrSignatureDoesNotMatch},
		{"/bucket%2Fkey", "/bucket%2Fkey/", s3err.ErrSignatureDoesNotMatch},
		{"/", "//", s3err.ErrSignatureDoesNotMatch},
		{"/bucket/key" + disposition, `/bucket/key?response-content-disposition=attachment; filename="R&D 1.txt"`, s3err.ErrNone},
		{"/bucket/key" + disposition + "&versionId=v1", `/bucket/key?response-content-disposition=attachment; filename="R&D 1.txt"&versionId=v1`, s3err.ErrNone},
		{"/bucket/key?response-content-type=text%2Fx%26versionId%3Dv1", "/bucket/key?response-content-type=text/x&versionId=v1", s3err.ErrSignatureDoesNotMatch},
		{"/bucket/key?response-content-type=text%2Fx%26versionId%3Dv1", "/bucket/key?response-content-type=text%2Fx%26versionId%3Dv1", s3err.ErrSignatureDoesNotMatch},
		{"/bucket/key?versionId=a%2Bb", "/bucket/key?versionId=a%2Bb", s3err.ErrNone},
		{"/bucket/key?response-unsigned=x%26versionId%3Dv1", "/bucket/key", s3err.ErrNone},
	} {
		t.Run(tt.uri+" signed as "+tt.resource, func(t *testing.T) {
			newRequest := func() *http.Request {
				req, err := http.NewRequest(http.MethodGet, "http://example.com"+tt.uri, nil)
				if err != nil {
					t.Fatalf("new request: %v", err)
				}
				return req
			}

			req := newRequest()
			date := time.Now().UTC().Format(http.TimeFormat)
			req.Header.Set("Date", date)
			req.Header.Set("Authorization", signV2Algorithm+" "+cred.AccessKey+":"+calculateSignatureV2("GET\n\n\n"+date+"\n"+tt.resource, cred.SecretKey))
			if _, errCode := iam.doesSignV2Match(req); errCode != tt.want {
				t.Errorf("signed: got %v, want %v", errCode, tt.want)
			}

			req = newRequest()
			expires := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
			query := req.URL.Query()
			query.Set("AWSAccessKeyId", cred.AccessKey)
			query.Set("Expires", expires)
			query.Set("Signature", calculateSignatureV2("GET\n\n\n"+expires+"\n"+tt.resource, cred.SecretKey))
			req.URL.RawQuery = query.Encode()
			if _, errCode := iam.doesPresignV2SignatureMatch(req); errCode != tt.want {
				t.Errorf("presigned: got %v, want %v", errCode, tt.want)
			}
		})
	}
}

func TestSignatureV2RejectsRepeatedSubresource(t *testing.T) {
	iam := setupTestIAMForV2Auth()
	cred := &Credential{
		AccessKey: "AKIAIOSFODNN7EXAMPLE",
		SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}

	if _, errCode := iam.doesPresignV2SignatureMatch(presignV2ForTest(t, cred, http.MethodPut, "/bucket/key", "retention&versionId=v1")); errCode != s3err.ErrNone {
		t.Fatalf("presigned PUT as issued: %v", errCode)
	}

	for name, edit := range map[string]func(string) string{
		"prepended": func(q string) string { return "versionId=v2&" + q },
		"appended":  func(q string) string { return q + "&versionId=v2" },
	} {
		t.Run("presigned_"+name, func(t *testing.T) {
			req := presignV2ForTest(t, cred, http.MethodPut, "/bucket/key", "retention&versionId=v1")
			req.URL.RawQuery = edit(req.URL.RawQuery)
			if _, errCode := iam.doesPresignV2SignatureMatch(req); errCode != s3err.ErrSignatureDoesNotMatch {
				t.Fatalf("presigned PUT with a second versionId: got %v, want %v", errCode, s3err.ErrSignatureDoesNotMatch)
			}
		})
		t.Run("header_"+name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPut, "http://example.com/bucket/key?retention&versionId=v1", nil)
			if err != nil {
				t.Fatalf("new request: %v", err)
			}
			req.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
			req.Header.Set("Authorization", signatureV2(cred, req.Method, req.URL.EscapedPath(), req.URL.Query().Encode(), req.Header))
			if _, errCode := iam.doesSignV2Match(req); errCode != s3err.ErrNone {
				t.Fatalf("signed PUT as issued: %v", errCode)
			}
			req.URL.RawQuery = edit(req.URL.RawQuery)
			if _, errCode := iam.doesSignV2Match(req); errCode != s3err.ErrSignatureDoesNotMatch {
				t.Fatalf("signed PUT with a second versionId: got %v, want %v", errCode, s3err.ErrSignatureDoesNotMatch)
			}
		})
	}
}

func TestSignatureV2SignsVirtualHostBucket(t *testing.T) {
	route := func(req *http.Request, bucket string) *http.Request {
		if strings.HasSuffix(strings.Split(req.Host, ":")[0], ".s3.test") {
			req = asVirtualHostRoute(req)
		}
		return mux.SetURLVars(req, map[string]string{"bucket": bucket})
	}
	iam := setupTestIAMForV2Auth()
	cred := &Credential{
		AccessKey: "AKIAIOSFODNN7EXAMPLE",
		SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}
	expires := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
	date := time.Now().UTC().Format(http.TimeFormat)

	presigned := func(host, path, resource, routedBucket string) *http.Request {
		req, err := http.NewRequest(http.MethodGet, "http://"+host+path, nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		query := req.URL.Query()
		query.Set("AWSAccessKeyId", cred.AccessKey)
		query.Set("Expires", expires)
		query.Set("Signature", calculateSignatureV2("GET\n\n\n"+expires+"\n"+resource, cred.SecretKey))
		req.URL.RawQuery = query.Encode()
		return route(req, routedBucket)
	}
	signed := func(host, path, resource, routedBucket string) *http.Request {
		req, err := http.NewRequest(http.MethodGet, "http://"+host+path, nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Header.Set("Date", date)
		req.Header.Set("Authorization", signV2Algorithm+" "+cred.AccessKey+":"+calculateSignatureV2("GET\n\n\n"+date+"\n"+resource, cred.SecretKey))
		return route(req, routedBucket)
	}

	tests := []struct {
		name, host, path, resource, routedBucket string
		want                                     s3err.ErrorCode
		domain                                   string
	}{
		{"path style", "s3.test:8333", "/alpha/key", "/alpha/key", "alpha", s3err.ErrNone, ""},
		{"virtual host object", "alpha.s3.test:8333", "/key", "/alpha/key", "alpha", s3err.ErrNone, ""},
		{"virtual host bucket root", "alpha.s3.test", "/", "/alpha/", "alpha", s3err.ErrNone, ""},
		{"path style retargeted by host", "beta.s3.test:8333", "/alpha/key", "/alpha/key", "beta", s3err.ErrSignatureDoesNotMatch, ""},
		{"virtual host retargeted by host", "beta.s3.test:8333", "/key", "/alpha/key", "beta", s3err.ErrSignatureDoesNotMatch, ""},
		{"routed to another bucket", "alpha.s3.test:8333", "/key", "/alpha/key", "beta", s3err.ErrAccessDenied, ""},
		{"port domain virtual host", "alpha.s3.test:8333", "/key", "/alpha/key", "alpha", s3err.ErrNone, "s3.test:8333"},
		{"port domain retargeted by host", "beta.s3.test:8333", "/alpha/key", "/alpha/key", "beta", s3err.ErrSignatureDoesNotMatch, "s3.test:8333"},
	}
	for _, tt := range tests {
		iam.domain = "s3.test"
		if tt.domain != "" {
			iam.domain = tt.domain
		}
		t.Run("presigned "+tt.name, func(t *testing.T) {
			if _, errCode := iam.doesPresignV2SignatureMatch(presigned(tt.host, tt.path, tt.resource, tt.routedBucket)); errCode != tt.want {
				t.Fatalf("got %v, want %v", errCode, tt.want)
			}
		})
		t.Run("signed "+tt.name, func(t *testing.T) {
			if _, errCode := iam.doesSignV2Match(signed(tt.host, tt.path, tt.resource, tt.routedBucket)); errCode != tt.want {
				t.Fatalf("got %v, want %v", errCode, tt.want)
			}
		})
	}
}

// Temporary credentials sign V2 too. boto3 presigns S3 URLs with V2 in
// us-east-1 and puts the session token in the query.
func TestSignatureV2WithSessionCredentials(t *testing.T) {
	stsService, config := setupTestSTSService(t)
	iam := NewIdentityAccessManagementWithStore(&S3ApiServerOption{}, nil, "memory")
	iam.SetIAMIntegration(&S3IAMIntegration{stsService: stsService, enabled: true})
	session, token := issueTestSession(t, stsService, config)
	cred := &Credential{AccessKey: session.Credentials.AccessKeyId, SecretKey: session.Credentials.SecretAccessKey}
	const path = "/reports/data.csv"

	presigned := func(secret, tokenParam string) *http.Request {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		expires := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
		query := url.Values{"AWSAccessKeyId": {cred.AccessKey}, "Expires": {expires}, tokenParam: {token}}
		signed := http.Header{}
		signed.Set("X-Amz-Security-Token", token)
		query.Set("Signature", preSignatureV2(&Credential{AccessKey: cred.AccessKey, SecretKey: secret}, req.Method, path, query.Encode(), signed, expires))
		req.URL.RawQuery = query.Encode()
		return req
	}
	for _, param := range []string{"x-amz-security-token", "X-Amz-Security-Token"} {
		req := presigned(cred.SecretKey, param)
		req = s3_constants.EnsureIdentityHolder(req)
		identity, errCode := iam.isReqAuthenticatedV2(req)
		require.Equal(t, s3err.ErrNone, errCode, param)
		assert.Equal(t, session.Principal, identity.PrincipalArn)
		// credentials vended to it end with the session, and are not tied to
		// a key that no configured identity holds
		assert.Empty(t, s3_constants.StoredAccessKeyIdFromContext(req.Context()), param)
		assert.Equal(t, session.ExpiresAt.Unix(), s3_constants.CredentialExpirationFromContext(req.Context()), param)
		// where authorization reads it, to hold the session to its policies
		assert.Equal(t, token, extractSessionToken(req), param)
		// a change of the configured identities does not end its requests
		req.Header.Set(s3_constants.AmzAuthType, "SigV2")
		source, _ := iam.identitySource(req, identity)
		assert.Equal(t, fromSession, source, param)
	}
	_, errCode := iam.isReqAuthenticatedV2(presigned("not the secret", "x-amz-security-token"))
	assert.Equal(t, s3err.ErrSignatureDoesNotMatch, errCode)

	signed := httptest.NewRequest(http.MethodGet, path, nil)
	signed.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
	signed.Header.Set("X-Amz-Security-Token", token)
	signed.Header.Set("Authorization", signatureV2(cred, signed.Method, path, "", signed.Header))
	_, errCode = iam.isReqAuthenticatedV2(signed)
	assert.Equal(t, s3err.ErrNone, errCode, "signed in the header")

	// without its token the key is unknown
	signed.Header.Del("X-Amz-Security-Token")
	signed.Header.Set("Authorization", signatureV2(cred, signed.Method, path, "", signed.Header))
	_, errCode = iam.isReqAuthenticatedV2(signed)
	assert.Equal(t, s3err.ErrInvalidAccessKeyID, errCode)
}

// What a session is limited to holds for its V2 requests too.
func TestSignatureV2IsBoundBySessionPolicy(t *testing.T) {
	manager, iam := newSharedRoleIAM(t)
	require.NoError(t, manager.CreatePolicy(context.Background(), "", "read-home", &policy.PolicyDocument{
		Version:   "2012-10-17",
		Statement: []policy.Statement{{Effect: "Allow", Action: []string{"s3:GetObject"}, Resource: []string{"arn:aws:s3:::home/*"}}},
	}))
	require.NoError(t, manager.CreateRole(context.Background(), "", "SharedRole", &integration.RoleDefinition{
		RoleName:         "SharedRole",
		AttachedPolicies: []string{"read-home"},
		TrustPolicy: &policy.PolicyDocument{
			Version:   "2012-10-17",
			Statement: []policy.Statement{{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}}},
		},
	}))

	signed := func(cred *Credential, token, object string) *http.Request {
		req := httptest.NewRequest(http.MethodGet, "/home/"+object, nil)
		req.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
		req.Header.Set("X-Amz-Security-Token", token)
		req.Header.Set("Authorization", signatureV2(cred, req.Method, req.URL.Path, "", req.Header))
		return req
	}
	presigned := func(cred *Credential, token, object string) *http.Request {
		req := httptest.NewRequest(http.MethodGet, "/home/"+object, nil)
		expires := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
		query := url.Values{"AWSAccessKeyId": {cred.AccessKey}, "Expires": {expires}, "x-amz-security-token": {token}}
		headers := http.Header{}
		headers.Set("X-Amz-Security-Token", token)
		query.Set("Signature", preSignatureV2(cred, req.Method, req.URL.Path, query.Encode(), headers, expires))
		req.URL.RawQuery = query.Encode()
		return req
	}

	const sessionPolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::home/mine"}]}`
	for name, tc := range map[string]struct {
		sessionPolicy string
		other         int // what an object the session policy leaves out is answered
	}{
		// the role reads it, so only the session policy refuses it below
		"whole role":     {"", http.StatusOK},
		"session policy": {sessionPolicy, http.StatusForbidden},
	} {
		rec := postAssumeSharedRole(t, manager, iam, sessionUserAccessKey, sessionUserSecretKey, "", "v2", tc.sessionPolicy)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var resp AssumeRoleResponse
		require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
		session := resp.Result.Credentials
		cred := &Credential{AccessKey: session.AccessKeyId, SecretKey: session.SecretAccessKey}

		for how, request := range map[string]func(*Credential, string, string) *http.Request{"signed": signed, "presigned": presigned} {
			for object, want := range map[string]int{"mine": http.StatusOK, "other": tc.other} {
				req := mux.SetURLVars(request(cred, session.SessionToken, object), map[string]string{"bucket": "home", "object": object})
				w := httptest.NewRecorder()
				iam.Auth(func(http.ResponseWriter, *http.Request) {}, s3_constants.ACTION_READ).ServeHTTP(w, req)
				assert.Equal(t, want, w.Code, "%s, %s, %s: %s", name, how, object, w.Body.String())
			}
		}
	}
}
