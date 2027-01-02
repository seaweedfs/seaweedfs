package s3api

import (
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// Amazon S3 answers each of these with 200 and the whole object.
var malformedRanges = []string{
	"bytes=-", "bytes=", "bytes=5", "bytes=abc-5", "bytes=5-abc", "bytes=abc-", "bytes=-abc", "bytes=--5", "bytes=1-2-3",
	"bytes=+1-5", "bytes= 0-4", "bytes=0- 4", "bytes=0-1,3-4", "bytes=5-2", "bytes=500-400", "Bytes=0-4",
	"bytes=99999999999999999999-", "bytes=0-99999999999999999999",
}

func TestMalformedRangeServesTheWholeObject(t *testing.T) {
	s3a, f := newAnonymousReadTestServer(t)
	entry := anonymousReadEntry(anonymousReadGrant("READ"))
	entry.Extended[s3_constants.ExtChecksumAlgorithm] = []byte("x-amz-checksum-crc32")
	entry.Extended[s3_constants.ExtChecksumValue] = []byte("DUoRhQ==")
	f.entries["/buckets/b/o"] = entry
	for _, rangeHeader := range malformedRanges {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			rr := serveAnonymousRead(s3a, method, "o", "", map[string]string{"Range": rangeHeader, s3_constants.AmzChecksumMode: "ENABLED"})
			if rr.Code != http.StatusOK || rr.Header().Get("Content-Range") != "" || rr.Header().Get("Content-Length") != "11" {
				t.Errorf("%s with Range %q: status %d, Content-Range %q, Content-Length %q", method, rangeHeader, rr.Code, rr.Header().Get("Content-Range"), rr.Header().Get("Content-Length"))
			}
			if method == http.MethodGet && rr.Body.String() != "hello world" {
				t.Errorf("GET with Range %q: body %q", rangeHeader, rr.Body.String())
			}
			if got := rr.Header().Get("x-amz-checksum-crc32"); got != "DUoRhQ==" {
				t.Errorf("%s with Range %q: checksum %q", method, rangeHeader, got)
			}
		}
	}
}

func TestHeadObjectRange(t *testing.T) {
	s3a, f := newAnonymousReadTestServer(t)
	f.entries["/buckets/b/o"] = anonymousReadEntry(anonymousReadGrant("READ"))
	for _, tc := range []struct {
		rangeHeader, contentRange, contentLength string
		code                                     int
	}{
		{"", "", "11", http.StatusOK},
		{"bytes=1-4", "bytes 1-4/11", "4", http.StatusPartialContent},
		{"bytes=-3", "bytes 8-10/11", "3", http.StatusPartialContent},
		{"bytes=5-", "bytes 5-10/11", "6", http.StatusPartialContent},
		{"bytes=-20", "bytes 0-10/11", "11", http.StatusPartialContent},
		{"bytes=5-20", "bytes 5-10/11", "6", http.StatusPartialContent},
		{"bytes=20-", "bytes */11", "", http.StatusRequestedRangeNotSatisfiable},
		{"bytes=11-20", "bytes */11", "", http.StatusRequestedRangeNotSatisfiable},
		{"bytes=-0", "bytes */11", "", http.StatusRequestedRangeNotSatisfiable},
	} {
		headers := map[string]string{}
		if tc.rangeHeader != "" {
			headers["Range"] = tc.rangeHeader
		}
		rr := serveAnonymousRead(s3a, http.MethodHead, "o", "", headers)
		if rr.Code != tc.code {
			t.Errorf("Range %q: status %d, want %d", tc.rangeHeader, rr.Code, tc.code)
		}
		if got := rr.Header().Get("Content-Range"); got != tc.contentRange {
			t.Errorf("Range %q: Content-Range %q, want %q", tc.rangeHeader, got, tc.contentRange)
		}
		if got := rr.Header().Get("Content-Length"); tc.contentLength != "" && got != tc.contentLength {
			t.Errorf("Range %q: Content-Length %q, want %q", tc.rangeHeader, got, tc.contentLength)
		}
	}
}

func TestAdjustRangeForPart(t *testing.T) {
	for _, rangeHeader := range append([]string{""}, malformedRanges...) {
		if start, end, err := adjustRangeForPart(10, 19, rangeHeader); start != 10 || end != 19 || err != nil {
			t.Errorf("adjustRangeForPart(10, 19, %q) = (%d, %d, %v), want the whole part", rangeHeader, start, end, err)
		}
	}
	for _, rangeHeader := range []string{"bytes=10-", "bytes=10-12", "bytes=-0"} {
		if start, end, err := adjustRangeForPart(10, 19, rangeHeader); err == nil {
			t.Errorf("adjustRangeForPart(10, 19, %q) = (%d, %d, nil), want an error", rangeHeader, start, end)
		}
	}
	for _, tc := range []struct {
		header             string
		wantStart, wantEnd int64
	}{
		{"bytes=0-", 10, 19},
		{"bytes=-3", 17, 19},
		{"bytes=-30", 10, 19},
		{"bytes=2-5", 12, 15},
		{"bytes=2-50", 12, 19},
	} {
		start, end, err := adjustRangeForPart(10, 19, tc.header)
		if err != nil || start != tc.wantStart || end != tc.wantEnd {
			t.Errorf("adjustRangeForPart(10, 19, %q) = (%d, %d, %v), want (%d, %d, nil)", tc.header, start, end, err, tc.wantStart, tc.wantEnd)
		}
	}
}
