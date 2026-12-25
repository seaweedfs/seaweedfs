package weed_server

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A client that cannot send PATCH or DELETE sends POST and names the method.
// Nothing else is overridden, so a GET or HEAD never becomes a write.
func TestFilerServer_tusHandler_MethodOverride(t *testing.T) {
	for _, tc := range []struct {
		method, override, body string
		code                   int
		offset                 string
		removed                bool
	}{
		{method: http.MethodPost, override: http.MethodPatch, code: http.StatusNoContent, offset: "0"},
		{method: http.MethodPost, override: http.MethodPatch, body: "more than the one byte declared", code: http.StatusRequestEntityTooLarge},
		{method: http.MethodPost, override: http.MethodDelete, code: http.StatusNoContent, removed: true},
		{method: http.MethodPost, override: http.MethodHead, code: http.StatusMethodNotAllowed},
		{method: http.MethodGet, override: http.MethodDelete, code: http.StatusMethodNotAllowed},
		{method: http.MethodGet, override: http.MethodPatch, code: http.StatusMethodNotAllowed},
		{method: http.MethodHead, override: http.MethodDelete, code: http.StatusOK, offset: "0"},
	} {
		fs, store := newTusTestServer(t, map[string]string{tusTestUploadID: "/buckets/data/file.bin"})
		// a reader of no known type leaves the length unknown, as chunked transfer encoding does
		req := httptest.NewRequest(tc.method, "/.tus/.uploads/"+tusTestUploadID, io.MultiReader(strings.NewReader(tc.body)))
		req.Header.Set("Tus-Resumable", TusVersion)
		req.Header.Set("X-HTTP-Method-Override", tc.override)
		key := tusTestWriteKey
		if tc.method == http.MethodHead {
			key = tusTestReadKey
		}
		req.Header.Set("Authorization", "Bearer "+signFilerToken(t, key, nil, nil))
		req.Header.Set("Content-Type", "application/offset+octet-stream")
		req.Header.Set("Upload-Offset", "0")
		rec := httptest.NewRecorder()
		fs.tusHandler(rec, req)
		if rec.Code != tc.code || rec.Header().Get("Upload-Offset") != tc.offset {
			t.Errorf("%s as %s of %q = %d %s, Upload-Offset %q, want %d, %q", tc.method, tc.override, tc.body, rec.Code, rec.Body, rec.Header().Get("Upload-Offset"), tc.code, tc.offset)
		}
		_, err := store.FindEntry(context.Background(), util.FullPath(fs.tusSessionInfoPath(tusTestUploadID)))
		if removed := err != nil; removed != tc.removed {
			t.Errorf("%s as %s: session removed = %v (%v), want %v", tc.method, tc.override, removed, err, tc.removed)
		}
	}
}
