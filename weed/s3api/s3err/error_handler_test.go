package s3err

import (
	"bytes"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/util/request_id"
	"github.com/stretchr/testify/assert"
)

func TestWriteErrorResponseReusesRequestID(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/bucket/object", nil)
	req = mux.SetURLVars(req, map[string]string{
		"bucket": "bucket",
		"object": "object",
	})
	req = req.WithContext(request_id.Set(req.Context(), "req-123"))

	rr := httptest.NewRecorder()
	WriteErrorResponse(rr, req, ErrNoSuchKey)

	assert.Equal(t, "req-123", rr.Header().Get(request_id.AmzRequestIDHeader))
	assert.Equal(t, "req-123", extractRequestIDFromBody(rr.Body.String()))
}

func TestErrorResponseCutsLongNames(t *testing.T) {
	long := strings.Repeat("\u00e9", 64<<10)
	r := mux.SetURLVars(&http.Request{URL: &url.URL{Path: "/" + long}}, map[string]string{"bucket": long, "object": "/" + long})
	resp := ErrorResponseFor(r, ErrAccessDenied)
	for _, got := range []string{resp.Resource, resp.BucketName, resp.Key} {
		assert.Less(t, len(got), 2048)
		assert.True(t, utf8.ValidString(got))
	}

	// The longest key that S3 has, in a bucket with the longest name.
	bucket, key := strings.Repeat("b", 63), strings.Repeat("k", 1024)
	r = mux.SetURLVars(&http.Request{URL: &url.URL{Path: "/" + bucket + "/" + key}}, map[string]string{"bucket": bucket, "object": "/" + key})
	resp = ErrorResponseFor(r, ErrNoSuchKey)
	assert.Equal(t, r.URL.Path, resp.Resource)
	assert.Equal(t, key, resp.Key)
}

func TestWriteErrorResponseDrainsRequestBodyBeforeWriting(t *testing.T) {
	body := &trackingReadCloser{data: bytes.Repeat([]byte("a"), 1024)}
	req := httptest.NewRequest(http.MethodPut, "/bucket/object", nil)
	req.Body = body
	req.ContentLength = int64(body.remaining())
	req = mux.SetURLVars(req, map[string]string{
		"bucket": "bucket",
		"object": "object",
	})

	rr := &drainCheckingResponseWriter{
		header: make(http.Header),
		body:   body,
	}

	WriteErrorResponse(rr, req, ErrInternalError)

	assert.Empty(t, rr.writeHeaderErr)
	assert.Equal(t, 0, body.remaining())
	assert.Equal(t, http.StatusInternalServerError, rr.status)
	assert.Len(t, rr.readDeadlines, 2)
	assert.False(t, rr.readDeadlines[0].IsZero())
	assert.True(t, rr.readDeadlines[1].IsZero())
}

func TestWriteResponseOmitsBodyWhenNotAllowed(t *testing.T) {
	payload := []byte("<Error><Code>NoSuchKey</Code></Error>")
	for _, tc := range []struct {
		name              string
		method            string
		status            int
		wantContentLength string
	}{
		{"head request", http.MethodHead, http.StatusNotFound, strconv.Itoa(len(payload))},
		{"no content", http.MethodGet, http.StatusNoContent, ""},
		{"not modified", http.MethodGet, http.StatusNotModified, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, "/bucket/object", nil)
			rr := httptest.NewRecorder()
			WriteResponse(rr, req, tc.status, payload, MimeXML)
			assert.Empty(t, rr.Body.String())
			assert.Equal(t, tc.wantContentLength, rr.Header().Get("Content-Length"))
		})
	}

	req := httptest.NewRequest(http.MethodGet, "/bucket/object", nil)
	rr := httptest.NewRecorder()
	WriteResponse(rr, req, http.StatusOK, payload, MimeXML)
	assert.Equal(t, string(payload), rr.Body.String())
}

func extractRequestIDFromBody(body string) string {
	re := regexp.MustCompile(`<RequestId>([^<]+)</RequestId>`)
	matches := re.FindStringSubmatch(body)
	if len(matches) < 2 {
		return ""
	}
	return matches[1]
}

type trackingReadCloser struct {
	data []byte
}

func (t *trackingReadCloser) Read(p []byte) (int, error) {
	if len(t.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, t.data)
	t.data = t.data[n:]
	return n, nil
}

func (t *trackingReadCloser) Close() error {
	return nil
}

func (t *trackingReadCloser) remaining() int {
	return len(t.data)
}

type drainCheckingResponseWriter struct {
	header         http.Header
	body           *trackingReadCloser
	status         int
	writeHeaderErr string
	readDeadlines  []time.Time
}

func (d *drainCheckingResponseWriter) Header() http.Header {
	return d.header
}

func (d *drainCheckingResponseWriter) Write(p []byte) (int, error) {
	if d.status == 0 {
		d.WriteHeader(http.StatusOK)
	}
	return len(p), nil
}

func (d *drainCheckingResponseWriter) WriteHeader(status int) {
	d.status = status
	if d.body.remaining() != 0 {
		d.writeHeaderErr = "request body was not drained before WriteHeader"
	}
}

func (d *drainCheckingResponseWriter) Flush() {}

func (d *drainCheckingResponseWriter) SetReadDeadline(t time.Time) error {
	d.readDeadlines = append(d.readDeadlines, t)
	return nil
}

// A SlowDown tells the client to back off; Retry-After says for how long, so
// SDKs that honour it wait instead of retrying straight into the overload.
func TestSlowDownResponseCarriesRetryAfter(t *testing.T) {
	for _, tc := range []struct {
		code ErrorCode
		want string
	}{
		{ErrTooManyRequest, "1"},
		{ErrRequestBytesExceed, "1"},
		{ErrInternalError, ""},
	} {
		req := httptest.NewRequest(http.MethodPut, "/bucket/object", nil)
		rr := httptest.NewRecorder()
		WriteErrorResponse(rr, req, tc.code)
		assert.Equal(t, GetAPIError(tc.code).HTTPStatusCode, rr.Code)
		// Result() holds what was sent: a header set after WriteHeader would
		// show in rr.Header() but never reach the client.
		assert.Equal(t, tc.want, rr.Result().Header.Get("Retry-After"), "Retry-After for %s", GetAPIError(tc.code).Code)
	}
}

func TestWrongRegionErrorNamesTheRegion(t *testing.T) {
	SetRegion("eu-west-1")
	t.Cleanup(func() { SetRegion("") })

	for _, tc := range []struct {
		code    ErrorCode
		s3Code  string
		message string
	}{
		{ErrAuthorizationHeaderWrongRegion, "AuthorizationHeaderMalformed", "The authorization header is malformed; the region is wrong; expecting 'eu-west-1'"},
		{ErrAuthorizationQueryWrongRegion, "AuthorizationQueryParametersError", "Error parsing the X-Amz-Credential parameter; the region is wrong; expecting 'eu-west-1'"},
	} {
		t.Run(tc.s3Code, func(t *testing.T) {
			rr := httptest.NewRecorder()
			WriteErrorResponse(rr, httptest.NewRequest(http.MethodPut, "/pgbackup/wal", nil), tc.code)

			assert.Equal(t, http.StatusBadRequest, rr.Code)
			assert.Equal(t, "eu-west-1", rr.Header().Get(BucketRegionHeader))
			var body RESTErrorResponse
			assert.NoError(t, xml.Unmarshal(rr.Body.Bytes(), &body))
			assert.Equal(t, tc.s3Code, body.Code)
			assert.Equal(t, "eu-west-1", body.Region)
			assert.Equal(t, tc.message, body.Message)
		})
	}
}

// The SDKs find the region of a bucket with a HeadBucket that is not signed. S3 names it
// in the refusal.
func TestHeadBucketErrorsNameTheRegion(t *testing.T) {
	t.Cleanup(func() { SetRegion("") })
	for configured, want := range map[string]string{"": "us-east-1", "eu-west-1": "eu-west-1"} {
		SetRegion(configured)
		for _, tc := range []struct {
			method, object string
			code           ErrorCode
			want           string
		}{
			{http.MethodHead, "", ErrAccessDenied, want},
			{http.MethodHead, "", ErrInvalidAccessKeyID, want},
			{http.MethodHead, "", ErrNoSuchBucket, ""},
			{http.MethodHead, "key", ErrAccessDenied, ""},
			{http.MethodGet, "", ErrAccessDenied, ""},
		} {
			rr := httptest.NewRecorder()
			r := mux.SetURLVars(httptest.NewRequest(tc.method, "/bucket/"+tc.object, nil), map[string]string{"bucket": "bucket", "object": tc.object})
			WriteErrorResponse(rr, r, tc.code)
			assert.Equal(t, tc.want, rr.Header().Get(BucketRegionHeader), "%s of %q answered with %s", tc.method, tc.object, GetAPIError(tc.code).Code)
		}
	}
}

func TestOtherErrorsCarryNoRegion(t *testing.T) {
	SetRegion("eu-west-1")
	t.Cleanup(func() { SetRegion("") })

	rr := httptest.NewRecorder()
	WriteErrorResponse(rr, httptest.NewRequest(http.MethodGet, "/bucket/key", nil), ErrSignatureDoesNotMatch)
	assert.Empty(t, rr.Header().Get(BucketRegionHeader))
	assert.NotContains(t, rr.Body.String(), "<Region>")
}
