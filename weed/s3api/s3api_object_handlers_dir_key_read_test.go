package s3api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

// HEAD and GET of "dir/" on an entry that holds the object "dir" answered with
// that object's data, type and metadata. "dir/" is the directory the other keys
// live in and now answers as a directory with no data does; the object itself
// still reads under its own key.
func TestHeadDirectoryKeyOfAPrefixObjectAnswersAsADirectory(t *testing.T) {
	for _, tt := range []struct {
		name  string
		entry *filer_pb.Entry
	}{
		{name: "prefix object", entry: &filer_pb.Entry{Name: "p", IsDirectory: true, Content: []byte("object p"),
			Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), FileSize: 8, Mime: "text/plain", Mtime: 1796900000},
			Extended: map[string][]byte{
				s3_constants.SeaweedFSPrefixObject: []byte("true"),
				"X-Amz-Meta-Owner":                 []byte("the object p"),
			}}},
		{name: "file promoted to a directory", entry: &filer_pb.Entry{Name: "p", IsDirectory: true,
			Chunks:     []*filer_pb.FileChunk{{FileId: "3,0123456789", Offset: 0, Size: 8}},
			Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), FileSize: 8, Mime: "text/plain"},
			Extended:   map[string][]byte{"X-Amz-Meta-Owner": []byte("the object p")}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			filer.mu.Lock()
			filer.entries["/buckets/b/p"] = tt.entry
			filer.entries["/buckets/b/p/child"] = &filer_pb.Entry{Name: "child", Content: []byte("child"),
				Attributes: &filer_pb.FuseAttributes{FileSize: 5}}
			filer.mu.Unlock()

			for _, method := range []string{http.MethodHead, http.MethodGet} {
				req := httptest.NewRequest(method, "/b/p/", nil)
				req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "p/"})
				rr := httptest.NewRecorder()
				if method == http.MethodHead {
					s3a.HeadObjectHandler(rr, req)
				} else {
					s3a.GetObjectHandler(rr, req)
				}
				require.Equal(t, http.StatusOK, rr.Code, "%s p/: %s", method, rr.Body.String())
				require.Equal(t, "0", rr.Header().Get("Content-Length"), method)
				require.Equal(t, s3_constants.DirectoryMimeType, rr.Header().Get("Content-Type"), method)
				for k := range rr.Header() {
					require.False(t, strings.HasPrefix(strings.ToLower(k), "x-amz-meta-"), "%s p/ answered the object's %s", method, k)
				}
				body, _ := io.ReadAll(rr.Body)
				require.Empty(t, body, method)
			}
		})
	}
}

// The object itself still reads under its own key.
func TestGetPrefixObjectStillServesTheObject(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/p"] = &filer_pb.Entry{Name: "p", IsDirectory: true, Content: []byte("object p"),
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), FileSize: 8, Mime: "text/plain", Mtime: 1796900000},
		Extended:   map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")}}
	filer.mu.Unlock()

	req := httptest.NewRequest(http.MethodGet, "/b/p", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "p"})
	rr := httptest.NewRecorder()
	s3a.GetObjectHandler(rr, req)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	require.Equal(t, "object p", rr.Body.String())
}
