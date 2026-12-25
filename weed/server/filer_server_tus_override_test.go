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
func TestFilerServer_tusHandler_MethodOverride(t *testing.T) {
	for _, tc := range []struct {
		method, body string
		code         int
		offset       string
		removed      bool
	}{
		{method: http.MethodHead, code: http.StatusOK, offset: "0"},
		{method: http.MethodPatch, code: http.StatusNoContent, offset: "0"},
		{method: http.MethodPatch, body: "more than the one byte declared", code: http.StatusRequestEntityTooLarge},
		{method: http.MethodDelete, code: http.StatusNoContent, removed: true},
	} {
		fs, store := newTusTestServer(t, map[string]string{tusTestUploadID: "/buckets/data/file.bin"})
		// a reader of no known type leaves the length unknown, as chunked transfer encoding does
		req := httptest.NewRequest(http.MethodPost, "/.tus/.uploads/"+tusTestUploadID, io.MultiReader(strings.NewReader(tc.body)))
		req.Header.Set("Tus-Resumable", TusVersion)
		req.Header.Set("X-HTTP-Method-Override", tc.method)
		req.Header.Set("Authorization", "Bearer "+signFilerToken(t, tusTestWriteKey, nil, nil))
		if tc.method == http.MethodHead {
			req.Header.Set("Authorization", "Bearer "+signFilerToken(t, tusTestReadKey, nil, nil))
		}
		req.Header.Set("Content-Type", "application/offset+octet-stream")
		req.Header.Set("Upload-Offset", "0")
		rec := httptest.NewRecorder()
		fs.tusHandler(rec, req)
		if rec.Code != tc.code || rec.Header().Get("Upload-Offset") != tc.offset {
			t.Errorf("%s of %q = %d %s, Upload-Offset %q, want %d, %q", tc.method, tc.body, rec.Code, rec.Body, rec.Header().Get("Upload-Offset"), tc.code, tc.offset)
		}
		_, err := store.FindEntry(context.Background(), util.FullPath(fs.tusSessionInfoPath(tusTestUploadID)))
		if removed := err != nil; removed != tc.removed {
			t.Errorf("%s: session removed = %v (%v), want %v", tc.method, removed, err, tc.removed)
		}
	}
}
