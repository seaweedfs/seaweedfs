package s3api

import (
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

func TestScrubInternalHeadersDropsClientValues(t *testing.T) {
	keys := []string{
		s3_constants.SeaweedFSPrincipalHeader,
		s3_constants.SeaweedFSSessionTokenHeader,
		s3_constants.ExtObjectLockModeKey,
		s3_constants.ExtRetentionUntilDateKey,
		s3_constants.ExtLegalHoldKey,
		s3_constants.ExtVersionIdKey,
		s3_constants.SeaweedFSSSEKMSBaseIVHeader,
		s3_constants.SeaweedFSSSES3BaseIVHeader,
		s3_constants.SeaweedFSSSES3KeyDataHeader,
	}
	r, _ := http.NewRequest(http.MethodPut, "http://localhost/b/k", nil)
	for _, key := range keys {
		r.Header.Set(key, "client")
	}
	r.Header.Set("X-Amz-Date", "20261205T000000Z")
	scrubInternalHeaders(r)
	for _, key := range keys {
		if got := r.Header.Get(key); got != "" {
			t.Errorf("%s kept %q", key, got)
		}
	}
	if r.Header.Get("X-Amz-Date") == "" {
		t.Error("scrub dropped a client header")
	}
}

func BenchmarkScrubInternalHeaders(b *testing.B) {
	r, _ := http.NewRequest(http.MethodPut, "http://localhost/b/k", nil)
	r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=x")
	r.Header.Set("X-Amz-Date", "20261205T000000Z")
	r.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		scrubInternalHeaders(r)
	}
}
