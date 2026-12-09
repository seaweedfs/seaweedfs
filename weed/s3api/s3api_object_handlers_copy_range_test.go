package s3api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// CopyObject has no range: S3 answers a Range or x-amz-copy-source-range
// header with InvalidArgument and copies nothing, where a copy that ignored
// the header would write the whole source under the destination key.
func TestCopyObjectRefusesARange(t *testing.T) {
	const bucket = "copy-range"
	for _, tt := range []struct {
		name, header, wantMessage string
		values                    []string
	}{
		{name: "no range"},
		{name: "Range", header: "Range", wantMessage: "RANGE is not supported in Copy!"},
		{name: "x-amz-copy-source-range", header: "x-amz-copy-source-range", wantMessage: "Illegal copy header"},
		{name: "Range after an empty one", header: "Range", wantMessage: "RANGE is not supported in Copy!", values: []string{"", "bytes=0-1"}},
		{name: "x-amz-copy-source-range after an empty one", header: "x-amz-copy-source-range", wantMessage: "Illegal copy header", values: []string{"", "bytes=0-1"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			filer := &copyACLFiler{ambiguousPutFiler: &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}}
			s3a := newPutTestServer(t, startFakeFiler(t, filer))
			s3a.iam = &IdentityAccessManagement{}
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket, Ownership: s3_constants.OwnershipObjectWriter})
			filer.entries["/buckets/"+bucket+"/source"] = &filer_pb.Entry{Name: "source", Content: []byte("data"),
				Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4, Mime: "text/plain"}}

			req := httptest.NewRequest(http.MethodPut, "/"+bucket+"/dest", nil)
			req = mux.SetURLVars(req, map[string]string{"bucket": bucket, "object": "dest"})
			req.Header.Set("X-Amz-Copy-Source", "/"+bucket+"/source")
			if tt.values != nil {
				req.Header[http.CanonicalHeaderKey(tt.header)] = tt.values
			} else if tt.header != "" {
				req.Header.Set(tt.header, "bytes=0-1")
			}
			rr := httptest.NewRecorder()
			s3a.CopyObjectHandler(rr, req)

			filer.mu.Lock()
			defer filer.mu.Unlock()
			_, copied := filer.entries["/buckets/"+bucket+"/dest"]
			if tt.header == "" {
				if rr.Code != http.StatusOK || !copied {
					t.Fatalf("status = %d, copied = %v; body: %s", rr.Code, copied, rr.Body.String())
				}
				return
			}
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body: %s", rr.Code, rr.Body.String())
			}
			body := rr.Body.String()
			if !strings.Contains(body, "<Code>InvalidArgument</Code>") || !strings.Contains(body, "<Message>"+tt.wantMessage+"</Message>") {
				t.Fatalf("body = %s, want InvalidArgument %q", body, tt.wantMessage)
			}
			if copied {
				t.Fatal("a refused copy wrote the destination")
			}
		})
	}
}
