package weed_server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGetInlineFileServesItsSizeNotItsContentLength(t *testing.T) {
	const path = "/data/inline.txt"
	cases := []struct {
		name      string
		fileSize  uint64
		rangeSpec string
		wantCode  int
		want      string
	}{
		{name: "grown", fileSize: 9, wantCode: http.StatusOK, want: "hello\x00\x00\x00\x00"},
		{name: "grown range across the content end", fileSize: 9, rangeSpec: "bytes=3-6", wantCode: http.StatusPartialContent, want: "lo\x00\x00"},
		{name: "grown range past the content", fileSize: 9, rangeSpec: "bytes=6-8", wantCode: http.StatusPartialContent, want: "\x00\x00\x00"},
		{name: "grown suffix range", fileSize: 9, rangeSpec: "bytes=-5", wantCode: http.StatusPartialContent, want: "o\x00\x00\x00\x00"},
		{name: "shrunk", fileSize: 4, wantCode: http.StatusOK, want: "hell"},
		{name: "shrunk range", fileSize: 4, rangeSpec: "bytes=1-", wantCode: http.StatusPartialContent, want: "ell"},
		{name: "exact", fileSize: 5, wantCode: http.StatusOK, want: "hello"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fs, store := newAppendLockServer(t)
			close(store.release)
			entry := newFileEntry(path, 1)
			entry.Content = []byte("hello")
			entry.FileSize = tc.fileSize
			store.entries[path] = entry

			r := httptest.NewRequest(http.MethodGet, path, nil)
			if tc.rangeSpec != "" {
				r.Header.Set("Range", tc.rangeSpec)
			}
			recorder := httptest.NewRecorder()
			fs.GetOrHeadHandler(recorder, r)
			require.Equal(t, tc.wantCode, recorder.Code)
			require.Equal(t, []byte(tc.want), recorder.Body.Bytes())
		})
	}
}
