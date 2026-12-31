package s3api

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// A client that uploads a page as application/octet-stream wants it to be downloaded. The
// filer stores no type for that one, and a type taken from the name would have it shown.
func TestOctetStreamIsKeptWhateverTheName(t *testing.T) {
	util_http.InitGlobalHttpClient()
	for _, versioning := range []string{"", s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		t.Run("versioning="+versioning, func(t *testing.T) {
			filer := newStampingFiler(t)
			addr := startFakeFiler(t, filer)
			s3a := newPutTestServer(t, addr)
			s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning, Ownership: s3_constants.OwnershipObjectWriter})
			s3a.iam = &IdentityAccessManagement{}

			send := func(handler http.HandlerFunc, method, key, query, body string, headers ...string) *httptest.ResponseRecorder {
				r := objectRequest(method, key, query, body)
				for i := 0; i < len(headers); i += 2 {
					r.Header.Set(headers[i], headers[i+1])
				}
				w := httptest.NewRecorder()
				handler(w, r)
				require.Equal(t, http.StatusOK, w.Code, "%s %s: %s", method, key, w.Body.String())
				// as the store of a filer does
				filer.mu.Lock()
				defer filer.mu.Unlock()
				for _, entry := range filer.entries {
					if !entry.IsDirectory && entry.Attributes.Mime == octetStream {
						entry.Attributes.Mime = ""
					}
				}
				return w
			}
			want := func(contentType, key string) {
				t.Helper()
				assert.Equal(t, contentType, send(s3a.HeadObjectHandler, http.MethodHead, key, "", "").Header().Get("Content-Type"), key)
			}
			const page = "<html><script>alert(1)</script></html>"

			send(s3a.PutObjectHandler, http.MethodPut, "put.html", "", page, "Content-Type", octetStream)
			want(octetStream, "put.html")
			send(s3a.PutObjectHandler, http.MethodPut, "empty.html", "", "", "Content-Type", octetStream)
			want(octetStream, "empty.html")

			var upload InitiateMultipartUploadResult
			require.NoError(t, xml.Unmarshal(send(s3a.NewMultipartUploadHandler, http.MethodPost, "parts.svg", "uploads", "", "Content-Type", octetStream).Body.Bytes(), &upload))
			part := send(s3a.PutObjectPartHandler, http.MethodPut, "parts.svg", "partNumber=1&uploadId="+*upload.UploadId, page)
			send(s3a.CompleteMultipartUploadHandler, http.MethodPost, "parts.svg", "uploadId="+*upload.UploadId,
				`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>`+part.Header()["ETag"][0]+`</ETag></Part></CompleteMultipartUpload>`)
			want(octetStream, "parts.svg")

			// A copy has the type of its source, whatever the names are.
			send(s3a.PutObjectHandler, http.MethodPut, "empty.bin", "", "", "Content-Type", octetStream)
			send(s3a.CopyObjectHandler, http.MethodPut, "copy.html", "", "", "X-Amz-Copy-Source", "/b/empty.bin")
			want(octetStream, "copy.html")
			send(s3a.CopyObjectHandler, http.MethodPut, "copy.txt", "", "", "X-Amz-Copy-Source", "/b/empty.html")
			want(octetStream, "copy.txt")

			// A mount that writes the file stores the type that it detects, and keeps the headers.
			if versioning == "" {
				send(s3a.PutObjectHandler, http.MethodPut, "edited.html", "", "", "Content-Type", octetStream)
				filer.mu.Lock()
				for path, entry := range filer.entries {
					if strings.HasSuffix(path, "/edited.html") {
						entry.Attributes.Mime = "text/html; charset=utf-8"
					}
				}
				filer.mu.Unlock()
				want(octetStream, "edited.html")
				send(s3a.CopyObjectHandler, http.MethodPut, "edited-copy.html", "", "", "X-Amz-Copy-Source", "/b/edited.html")
				want(octetStream, "edited-copy.html")
			}

			// So has a copy of a symlink, which is a symlink as well.
			if versioning == "" {
				send(s3a.PutObjectHandler, http.MethodPut, "link.html", "", "", "Content-Type", octetStream)
				filer.mu.Lock()
				filer.entries["/buckets/b/link.html"].Attributes.FileMode |= uint32(os.ModeSymlink)
				filer.entries["/buckets/b/untyped-link.html"] = &filer_pb.Entry{Name: "untyped-link.html", Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeSymlink | 0o777)}}
				filer.mu.Unlock()
				for _, key := range []string{"link", "link.unknownx", "link-copy.html", "link.html"} {
					send(s3a.CopyObjectHandler, http.MethodPut, key, "", "", "X-Amz-Copy-Source", "/b/link.html", "X-Amz-Storage-Class", "STANDARD_IA")
					want(octetStream, key)
				}
				send(s3a.CopyObjectHandler, http.MethodPut, "untyped-link", "", "", "X-Amz-Copy-Source", "/b/untyped-link.html")
				want(s3_constants.SymlinkContentType, "untyped-link")
			}

			// Another type replaces it.
			send(s3a.CopyObjectHandler, http.MethodPut, "replaced.html", "", "", "X-Amz-Copy-Source", "/b/empty.html", "X-Amz-Metadata-Directive", "REPLACE", "Content-Type", "text/csv")
			want("text/csv", "replaced.html")
			for _, contentType := range []string{"text/csv", octetStream} {
				send(s3a.CopyObjectHandler, http.MethodPut, "empty.html", "", "", "X-Amz-Copy-Source", "/b/empty.html", "X-Amz-Metadata-Directive", "REPLACE", "Content-Type", contentType)
				want(contentType, "empty.html")
			}
			send(s3a.PutObjectHandler, http.MethodPut, "put.html", "", page, "Content-Type", "text/html")
			want("text/html", "put.html")

			// Without a type, it is still taken from the content or the name.
			send(s3a.PutObjectHandler, http.MethodPut, "untyped.html", "", page)
			want("text/html; charset=utf-8", "untyped.html")
			if versioning != s3_constants.VersioningEnabled { // a version is not stored under the name
				send(s3a.PutObjectHandler, http.MethodPut, "unknown.html", "", "\x00\x01\x02")
				want("text/html; charset=utf-8", "unknown.html")
			}
		})
	}
}

func TestMountEditKeepsOctetStream(t *testing.T) {
	base := &filer_pb.Entry{Name: "page.html", Attributes: &filer_pb.FuseAttributes{}}
	setContentType(base, "page.html", octetStream)
	base.Attributes.Mime = "" // as the store of a filer does

	edit := func(contentType string) string {
		r := httptest.NewRequest(http.MethodPost, "/b/page.html", nil)
		entry := &filer_pb.Entry{Name: "page.html", Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{}}
		if contentType != "" {
			r.Header.Set("Content-Type", contentType)
			setContentType(entry, "page.html", contentType)
		}
		preserveMountResponseMetadata(r, entry, base)
		return objectContentType(entry)
	}
	assert.Equal(t, octetStream, edit(""))
	assert.Equal(t, "text/csv", edit("text/csv"))
}

func TestCopySourceContentTypeOfSymlink(t *testing.T) {
	link := &filer_pb.Entry{Name: "link.html", Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeSymlink | 0o777)}}
	assert.Empty(t, copySourceContentType(link))
	setContentType(link, "link.html", octetStream)
	link.Attributes.Mime = "" // as the store of a filer does
	assert.Equal(t, octetStream, copySourceContentType(link))
}
