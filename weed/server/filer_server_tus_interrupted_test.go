package weed_server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/iotest"
)

// A body that ends before its declared or chunked end is an aborted request,
// not a short upload, whether or not it named a Content-Length.
func TestFilerServer_tusPatchHandler_InterruptedBody(t *testing.T) {
	for _, contentLength := range []int64{-1, 1} {
		fs, _ := newTusTestServer(t, map[string]string{tusTestUploadID: "/buckets/data/file.bin"})
		req := tusRequest(http.MethodPatch, "/.tus/.uploads/"+tusTestUploadID, map[string]string{
			"Authorization": "Bearer " + signFilerToken(t, tusTestWriteKey, nil, nil),
			"Content-Type":  "application/offset+octet-stream",
			"Upload-Offset": "0",
		}, "")
		// what net/http returns when the connection closes inside the body
		req.Body = io.NopCloser(iotest.ErrReader(io.ErrUnexpectedEOF))
		req.ContentLength = contentLength
		rec := httptest.NewRecorder()
		fs.tusHandler(rec, req)
		if rec.Code == http.StatusNoContent {
			t.Errorf("Content-Length %d: interrupted PATCH = %d, Upload-Offset %q, want an error", contentLength, rec.Code, rec.Header().Get("Upload-Offset"))
		}
	}
}
