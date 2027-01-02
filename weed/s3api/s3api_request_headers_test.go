package s3api

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

func TestOneValuePerHeader(t *testing.T) {
	for _, tc := range []struct {
		name string
		sent []string
		want []string // nil: refused
	}{
		{"X-Amz-Copy-Source", []string{"b/a"}, []string{"b/a"}},
		{"X-Amz-Copy-Source", []string{"b/a", "b/c"}, nil},
		{"X-Amz-Copy-Source", []string{"b/a", "b/a"}, nil},
		{"X-Amz-Acl", []string{"public-read", "private"}, nil},
		{"X-Amz-Storage-Class", []string{"", "STANDARD"}, nil},
		{"X-Amz-Tagging", []string{"a=1", "2&b=3"}, nil},
		{"X-Amz-Object-Lock-Mode", []string{"GOVERNANCE", "COMPLIANCE"}, nil},
		{"X-Seaweedfs-Extract", []string{"zip", "tar"}, nil},
		{"Range", []string{"bytes=0-1", "5-6"}, nil},
		{"Content-Type", []string{"text/plain", "text/html"}, nil},
		{"Content-Type", []string{"text/plain", "text/plain"}, []string{"text/plain", "text/plain"}},
		{"X-Amz-Meta-Team", []string{"a", "b"}, []string{"a,b"}},
		{"X-Amz-Grant-Read", []string{`id="a"`, `id="b"`}, []string{`id="a",id="b"`}},
		{"X-Amz-Object-Attributes", []string{"ETag", "ObjectSize"}, []string{"ETag,ObjectSize"}},
		{"X-Amz-Optional-Object-Attributes", []string{"RestoreStatus", "RestoreStatus"}, []string{"RestoreStatus,RestoreStatus"}},
		{"If-None-Match", []string{`"a"`, `"b"`}, []string{`"a","b"`}},
		{"X-Forwarded-For", []string{"1.1.1.1", "2.2.2.2"}, []string{"1.1.1.1,2.2.2.2"}},
		{"X-Forwarded-Host", []string{"a.example", "b.example"}, []string{"a.example", "b.example"}},
		{"Content-Encoding", []string{"gzip", "aws-chunked"}, []string{"gzip", "aws-chunked"}},
		{"X-Amzn-Trace-Id", []string{"Root=1", "Root=2"}, []string{"Root=1", "Root=2"}},
		{"Range", []string{" bytes=0-1 "}, []string{"bytes=0-1"}}, // as HTTP/2 passes it on
	} {
		r := httptest.NewRequest(http.MethodPut, "http://localhost/bucket/key", nil)
		r.Header[tc.name] = tc.sent
		signedV2 := canonicalizedAmzHeadersV2(r.Header)
		signedV4 := getCanonicalHeaders(r.Header, signV4TrimAll)

		var got []string
		w := httptest.NewRecorder()
		OneValuePerHeader(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got = r.Header[tc.name]
			assert.Equal(t, signedV2, canonicalizedAmzHeadersV2(r.Header), "%s %q", tc.name, tc.sent)
			assert.Equal(t, signedV4, getCanonicalHeaders(r.Header, signV4TrimAll), "%s %q", tc.name, tc.sent)
		})).ServeHTTP(w, r)

		assert.Equal(t, tc.want, got, "%s %q", tc.name, tc.sent)
		if tc.want == nil {
			assert.Equal(t, http.StatusBadRequest, w.Code, "%s %q", tc.name, tc.sent)
		}
	}
}

func TestRepeatedHeadersAreRefusedByTheRouter(t *testing.T) {
	router := mux.NewRouter().SkipClean(true)
	setupRoutingTestServer(t).registerRouter(router)
	for _, tc := range []struct{ method, target, header string }{
		{http.MethodPut, "/bucket/key", "X-Amz-Copy-Source"},
		{http.MethodPut, "/bucket/key?partNumber=1&uploadId=u", "X-Amz-Copy-Source"},
		{http.MethodPut, "/bucket/key?acl", "X-Amz-Acl"},
		{http.MethodPut, "/bucket?acl", "X-Amz-Acl"},
		{http.MethodGet, "/bucket/key", "Range"},
		{http.MethodPost, "/", "X-Amz-Target"},
	} {
		r := httptest.NewRequest(tc.method, tc.target, nil)
		r.Header[tc.header] = []string{"a/one", "a/two"}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		assert.Equal(t, http.StatusBadRequest, w.Code, tc)
		assert.Contains(t, w.Body.String(), "The header "+tc.header+" has more than one value.", tc)
	}
}

// The handlers and the policies get the values that the signature covers.
func TestSignedHeaderValuesAreUsed(t *testing.T) {
	iam := newTestIAM()
	for _, tc := range []struct {
		header, signed, sent string
		want                 string // empty: refused
	}{
		{"Range", "bytes=0-15", "bytes=0-15", "bytes=0-15"},
		{"Range", "bytes=0-15", "\u00a0bytes=0-15", ""},
		{"Range", "bytes=0-15", "bytes=0-15\u3000", ""},
		{"Range", "bytes=0-1, 5-6", "bytes=0-1,  5-6", "bytes=0-1, 5-6"},
		{"If-None-Match", "*", "*\u00a0", ""},
		{"Content-Type", "image/png", "\u2003image/png", ""},
		{"Content-Type", "text/plain; charset=utf-8", "text/plain;  charset=utf-8", "text/plain; charset=utf-8"},
		{"X-Amz-Tagging", "class=private", "\u00a0class=private", ""},
		{"X-Amz-Tagging", "class=a b", "class=a  b", ""},
		{"X-Amz-Copy-Source", "b/a b", "b/a b", "b/a b"},
		{"X-Amz-Copy-Source", "b/a b", "b/a  b", ""},
		{"X-Amz-Copy-Source", "b/a\u3000b", "b/a\u3000b", "b/a\u3000b"},
		{"X-Amz-Meta-Minio-Snowball-Prefix", "a b", "a  b", ""},
		{"X-Amz-Meta-Name", "a  b", "a  b", "a  b"},
		{"X-Amz-Meta-Name", "a\u202fb\tc", "a\u202fb\tc", "a\u202fb\tc"},
		{"X-Amz-Meta-Name", "a", "\u00a0a\u00a0", "a"},
		{"X-Amz-Meta-Snowball-Auto-Extract", "false", "false\u00a0", "false"},
		{"Content-Disposition", "attachment", "\u00a0attachment", "attachment"},
	} {
		r, err := newTestRequest(http.MethodPut, "http://127.0.0.1:9000/bucket/key", 0, nil)
		require.NoError(t, err)
		r.Header.Set(tc.header, tc.signed)
		require.NoError(t, preSignV4WithHeaders(iam, r, "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", 600, []string{"host", tc.header}))
		r.Header.Set(tc.header, tc.sent)

		_, errCode := iam.reqSignatureV4Verify(r)
		if tc.want == "" {
			assert.Equal(t, s3err.ErrSignatureDoesNotMatch, errCode, "%s: %q signed, %q sent", tc.header, tc.signed, tc.sent)
			continue
		}
		require.Equal(t, s3err.ErrNone, errCode, "%s: %q signed, %q sent", tc.header, tc.signed, tc.sent)
		assert.Equal(t, tc.want, r.Header.Get(tc.header), "%s: %q signed, %q sent", tc.header, tc.signed, tc.sent)
		if key := strings.ToLower(tc.header); strings.HasPrefix(key, "x-amz-meta-") {
			assert.Equal(t, []string{tc.want}, policy_engine.RequestConditionValues(r)["s3:"+key])
		}
		// An aws-chunked upload is verified again.
		_, errCode = iam.reqSignatureV4Verify(r)
		assert.Equal(t, s3err.ErrNone, errCode, "%s: %q signed, %q sent, verified again", tc.header, tc.signed, tc.sent)
	}
}

// The Java SDK signs a no-break space at the end of a value, others do not.
func TestKeepSignedValuesOfTheJavaSDK(t *testing.T) {
	headers := http.Header{"X-Amz-Meta-Name": {"a\tb\u00a0"}}
	keepSignedValues(headers, signV4TrimAllASCIIWhitespace)
	assert.Equal(t, "a\tb\u00a0", headers.Get("X-Amz-Meta-Name"))
	keepSignedValues(headers, signV4TrimAllWhitespace)
	assert.Equal(t, "a\tb", headers.Get("X-Amz-Meta-Name"))
}

func TestNumberOfRequestHeaders(t *testing.T) {
	for n, want := range map[int]int{maxRequestHeaders: http.StatusOK, maxRequestHeaders + 1: http.StatusBadRequest} {
		r := httptest.NewRequest(http.MethodPost, "/b?delete", nil)
		for i := range n {
			r.Header.Set("X-Amz-Meta-"+strconv.Itoa(i), "a")
		}
		w := httptest.NewRecorder()
		OneValuePerHeader(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).ServeHTTP(w, r)
		assert.Equal(t, want, w.Code, "%d headers", n)
	}
}
