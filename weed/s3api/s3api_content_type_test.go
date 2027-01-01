package s3api

import (
	"context"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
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
			send(s3a.CopyObjectHandler, http.MethodPut, "marker/", "", "", "X-Amz-Copy-Source", "/b/empty.html")
			want(octetStream, "marker/")

			// Nor does the name of a marker without a type say anything.
			filer.mu.Lock()
			filer.entries["/buckets/b/page.html"] = &filer_pb.Entry{Name: "page.html", IsDirectory: true, Content: []byte(page), Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0o755)}}
			filer.mu.Unlock()
			want(octetStream, "page.html/")
			for _, key := range []string{"other/", "other.html", "other"} {
				send(s3a.CopyObjectHandler, http.MethodPut, key, "", "", "X-Amz-Copy-Source", "/b/page.html/")
				want(octetStream, key)
			}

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

// A renamed object has the type that it had, whatever the names are.
func TestRenameKeepsContentType(t *testing.T) {
	util_http.InitGlobalHttpClient()
	link := uint32(os.ModeSymlink | 0o777)
	for _, tc := range []struct {
		name, from, to string
		nested         bool // other keys are under the new name
		mode           uint32
		mime, stored   string
		want           string
		updates        int
	}{
		{name: "octets become a page", from: "src", to: "page.html", want: octetStream, updates: 1},
		{name: "octets become a page that holds keys", from: "src", to: "page.html", nested: true, want: octetStream},
		{name: "another page", from: "src.html", to: "page.html", want: "text/html; charset=utf-8"},
		{name: "a page loses its extension", from: "src.html", to: "page", want: "text/html; charset=utf-8", updates: 1},
		{name: "octets stay octets", from: "src", to: "page", want: octetStream},
		{name: "a type of the client", from: "src.html", to: "page.csv", mime: "text/plain", want: "text/plain"},
		{name: "octets of the client", from: "src.html", to: "page", stored: octetStream, want: octetStream},
		{name: "symlink", from: "src", to: "page.html", mode: link, want: s3_constants.SymlinkContentType},
		{name: "symlink with a type", from: "src", to: "page", mode: link, stored: octetStream, want: octetStream},
	} {
		for _, token := range []string{"", "token"} {
			t.Run(tc.name+"/token="+token, func(t *testing.T) {
				filer := newStampingFiler(t)
				s3a := newPutTestServer(t, startFakeFiler(t, filer))
				src := &filer_pb.Entry{Name: tc.from, Attributes: &filer_pb.FuseAttributes{Mime: tc.mime, FileMode: tc.mode}}
				if tc.stored != "" {
					src.Extended = map[string][]byte{"Content-Type": []byte(tc.stored)}
				}
				filer.entries["/buckets/b/"+tc.from] = src
				if tc.nested {
					filer.entries["/buckets/b/"+tc.to] = &filer_pb.Entry{Name: tc.to, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
				}
				entry, err := s3a.getEntry("/buckets/b", tc.from)
				require.NoError(t, err)
				var stored *filer_pb.Entry
				if tc.nested {
					stored = cloneProtoEntry(entry)
				}
				require.Equal(t, s3err.ErrNone, s3a.stampRenameSource("b", tc.from, tc.to, entry, token, tc.from, tc.nested))
				require.Equal(t, s3err.ErrNone, s3a.renameObjectEntry(t.Context(), "b", tc.from, tc.to, entry, stored))

				renamed := filer.entries["/buckets/b/"+tc.to]
				if renamed.Attributes.Mime == octetStream {
					renamed.Attributes.Mime = "" // as the store of a filer does
				}
				assert.Equal(t, tc.want, objectContentType(renamed))
				_, marked := renamed.Extended[s3_constants.SeaweedFSRenameToken]
				assert.Equal(t, token != "", marked)
				if token != "" && !tc.nested {
					tc.updates = 1
				}
				assert.Len(t, filer.updateConds, tc.updates)
			})
		}
	}
}

// Without its type, the object could be shown as a page, so it is not renamed then. A
// token that cannot be stored does not stop a rename.
func TestRenameFailsWhenTheTypeCannotBeKept(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want s3err.ErrorCode
	}{
		{status.Error(codes.FailedPrecondition, "changed"), s3err.ErrConditionalRequestConflict},
		{status.Error(codes.NotFound, "gone"), s3err.ErrNoSuchKey},
		{status.Error(codes.Unavailable, "down"), s3err.ErrServiceUnavailable},
	} {
		filer := newStampingFiler(t)
		filer.updateErr, filer.updateFailKey = tc.err, "/buckets/b/src"
		s3a := newPutTestServer(t, startFakeFiler(t, filer))
		filer.entries["/buckets/b/src"] = &filer_pb.Entry{Name: "src", Attributes: &filer_pb.FuseAttributes{}}
		rename := func(to string) *httptest.ResponseRecorder {
			r := objectRequest(http.MethodPut, to, "renameObject", "")
			r.Header.Set(s3_constants.AmzRenameSource, "src")
			r.Header.Set(s3_constants.AmzClientToken, "token")
			w := httptest.NewRecorder()
			s3a.RenameObjectHandler(w, r)
			return w
		}
		w := rename("page.html")
		assert.Equal(t, s3err.GetAPIError(tc.want).HTTPStatusCode, w.Code, w.Body.String())
		assert.Contains(t, filer.entries, "/buckets/b/src")
		assert.NotContains(t, filer.entries, "/buckets/b/page.html")
		assert.Equal(t, http.StatusOK, rename("page").Code)
	}
}

// readOnlyRenameFiler refuses to create an entry or to move one.
type readOnlyRenameFiler struct{ *stampingFiler }

func (f *readOnlyRenameFiler) AtomicRenameEntry(_ context.Context, req *filer_pb.AtomicRenameEntryRequest) (*filer_pb.AtomicRenameEntryResponse, error) {
	return nil, status.Errorf(codes.FailedPrecondition, "%s/%s: %v", req.NewDirectory, req.NewName, filer_pb.ErrReadOnly)
}

// A rename that is refused leaves the object as it was, also when its new name needs
// another version id than the old one can have.
func TestRefusedRenameKeepsTheVersionId(t *testing.T) {
	const named = "k.versions/v_400000000000000100000000000000ab"
	for _, tc := range []struct{ from, stamped, to string }{
		{"k.versions/v_null", "", named},
		{named, "null", "k.versions/v_null"},
	} {
		filer := newStampingFiler(t)
		filer.apply, filer.respError, filer.respCode = false, "read only", filer_pb.FilerError_READ_ONLY
		s3a := newPutTestServer(t, startFakeFiler(t, &readOnlyRenameFiler{filer}))
		src := &filer_pb.Entry{Name: path.Base(tc.from), Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{}}
		if tc.stamped != "" {
			src.Extended[s3_constants.ExtVersionIdKey] = []byte(tc.stamped)
		}
		filer.entries["/buckets/b/"+tc.from] = src
		r := objectRequest(http.MethodPut, tc.to, "renameObject", "")
		r.Header.Set(s3_constants.AmzRenameSource, tc.from)
		r.Header.Set(s3_constants.AmzClientToken, "token")
		w := httptest.NewRecorder()
		s3a.RenameObjectHandler(w, r)
		assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
		assert.NotContains(t, filer.entries, "/buckets/b/"+tc.to)
		assert.Equal(t, tc.stamped, string(filer.entries["/buckets/b/"+tc.from].Extended[s3_constants.ExtVersionIdKey]))
		assert.Empty(t, filer.updateConds)
	}
}
