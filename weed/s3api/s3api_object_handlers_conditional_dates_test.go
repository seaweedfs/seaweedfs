package s3api

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// A GET or HEAD ignores a conditional date it cannot use, as S3 does: an
// If-Modified-Since or If-Unmodified-Since that is not an HTTP-date, and an
// If-Modified-Since later than the current time, which would otherwise answer
// 304 for every object.
func TestConditionalReadsIgnoreUnusableDates(t *testing.T) {
	const bucket, object = "cond-dates", "object"
	modified := time.Now().Add(-time.Hour).Truncate(time.Second)
	for _, tt := range []struct {
		name, header, value string
		want                s3err.ErrorCode
	}{
		{"If-Modified-Since in the future", s3_constants.IfModifiedSince, "Fri, 01 Jan 2100 00:00:00 GMT", s3err.ErrNone},
		{"If-Modified-Since not a date", s3_constants.IfModifiedSince, "yesterday", s3err.ErrNone},
		{"If-Unmodified-Since not a date", s3_constants.IfUnmodifiedSince, "yesterday", s3err.ErrNone},
		{"If-Modified-Since after the change", s3_constants.IfModifiedSince, modified.Add(time.Minute).UTC().Format(http.TimeFormat), s3err.ErrNotModified},
		{"If-Modified-Since before the change", s3_constants.IfModifiedSince, "Sat, 01 Jan 2000 00:00:00 GMT", s3err.ErrNone},
		{"If-Unmodified-Since before the change", s3_constants.IfUnmodifiedSince, "Sat, 01 Jan 2000 00:00:00 GMT", s3err.ErrPreconditionFailed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			filer := &copyACLFiler{ambiguousPutFiler: &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}}
			s3a := newPutTestServer(t, startFakeFiler(t, filer))
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket})
			filer.entries["/buckets/"+bucket+"/"+object] = &filer_pb.Entry{Name: object, Content: []byte("data"),
				Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4, Mtime: modified.Unix()},
				Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("8d777f385d3dfec8815d20f7496026dc")}}

			for _, method := range []string{http.MethodGet, http.MethodHead} {
				r := httptest.NewRequest(method, "/"+bucket+"/"+object, nil)
				r.Header.Set(tt.header, tt.value)
				if got := s3a.checkConditionalHeadersForReads(r, bucket, object).ErrorCode; got != tt.want {
					t.Errorf("%s: got %v, want %v", method, got, tt.want)
				}
			}
		})
	}
}
