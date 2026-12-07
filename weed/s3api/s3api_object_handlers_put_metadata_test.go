package s3api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// PutObject keeps a user metadata header whose value is empty, as S3 does and
// as CreateMultipartUpload and CopyObject already do. Other empty headers are
// still not stored.
func TestPutToFilerKeepsEmptyUserMetadata(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerImpl := &ambiguousPutFiler{
		volume:  volume,
		entries: map[string]*filer_pb.Entry{},
		apply:   true,
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))

	r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
	r.Header.Set("X-Amz-Meta-Empty", "")
	r.Header.Set("X-Amz-Meta-Full", "value")
	r.Header.Set("Cache-Control", "")
	_, code, _ := s3a.putToFiler(r, "/buckets/b/o", strings.NewReader("hello world"), "b", "o", 1, 0, nil, false, "")
	if code != s3err.ErrNone {
		t.Fatalf("putToFiler returned %v", code)
	}

	filerImpl.mu.Lock()
	entry := filerImpl.entries["/buckets/b/o"]
	filerImpl.mu.Unlock()
	if entry == nil {
		t.Fatal("no entry was created")
	}
	if v, ok := entry.Extended["X-Amz-Meta-Empty"]; !ok || len(v) != 0 {
		t.Errorf("X-Amz-Meta-Empty = %q (present %v), want an empty value", v, ok)
	}
	if v := string(entry.Extended["X-Amz-Meta-Full"]); v != "value" {
		t.Errorf("X-Amz-Meta-Full = %q, want %q", v, "value")
	}
	if _, ok := entry.Extended["Cache-Control"]; ok {
		t.Errorf("an empty Cache-Control was stored")
	}
}
