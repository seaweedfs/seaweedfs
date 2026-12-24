package weed_server

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
)

func TestTusHeadReturnsUploadMetadata(t *testing.T) {
	for _, tc := range []struct{ name, concat, metadata string }{
		{"order of keys", "", "zeta d29ybGQ=,content-type dGV4dC9wbGFpbg==,alpha d29ybGQ="},
		{"key without value", "", "is_confidential,content-type"},
		{"value not UTF-8", "", "filename //4="},
		{"partial upload", TusConcatPartial, "filename d29ybGQ="},
		{"no metadata", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, _ := newTusTestServer(t, nil)
			auth := "Bearer " + signFilerToken(t, tusTestWriteKey, nil, nil)
			headers := map[string]string{"Authorization": auth, "Upload-Length": "5"}
			if tc.concat != "" {
				headers["Upload-Concat"] = tc.concat
			}
			if tc.metadata != "" {
				headers["Upload-Metadata"] = tc.metadata
			}
			created := httptest.NewRecorder()
			fs.tusHandler(created, tusRequest(http.MethodPost, "/.tus/buckets/data/m.txt", headers, ""))
			if created.Code != http.StatusCreated {
				t.Fatalf("POST = %d %s", created.Code, created.Body)
			}

			head := httptest.NewRecorder()
			fs.tusHandler(head, tusRequest(http.MethodHead, created.Header().Get("Location"), map[string]string{"Authorization": "Bearer " + signFilerToken(t, tusTestReadKey, nil, nil)}, ""))
			var want []string
			if tc.metadata != "" {
				want = []string{tc.metadata}
			}
			if got := head.Header().Values("Upload-Metadata"); head.Code != http.StatusOK || !slices.Equal(got, want) {
				t.Errorf("HEAD = %d, Upload-Metadata %q, want %q", head.Code, got, want)
			}
		})
	}
}

func TestTusUnsupportedVersionNamesSupported(t *testing.T) {
	fs, _ := newTusTestServer(t, nil)
	req := tusRequest(http.MethodPost, "/.tus/buckets/data/v", nil, "")
	req.Header.Set("Tus-Resumable", "0.2.2")
	rec := httptest.NewRecorder()
	fs.tusHandler(rec, req)
	if rec.Code != http.StatusPreconditionFailed || rec.Header().Get("Tus-Version") != TusVersion {
		t.Errorf("status %d, Tus-Version %q, want 412 with %q", rec.Code, rec.Header().Get("Tus-Version"), TusVersion)
	}
}
