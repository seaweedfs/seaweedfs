package weed_server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// davSSEEntries are objects the S3 gateway stored encrypted: their stored
// bytes are ciphertext, so serving them would hand out garbage
func davSSEEntries() map[string]*filer_pb.Entry {
	enc := func(name string, extended map[string]string) *filer_pb.Entry {
		entry := &filer_pb.Entry{Name: name, Content: []byte("CIPHER"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 6}, Extended: map[string][]byte{}}
		for k, v := range extended {
			entry.Extended[k] = []byte(v)
		}
		return entry
	}
	return map[string]*filer_pb.Entry{
		"/buckets/b/sse-s3.txt": enc("sse-s3.txt", map[string]string{
			s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256,
			s3_constants.SeaweedFSSSES3Key:       "key",
		}),
		"/buckets/b/sse-kms": enc("sse-kms", map[string]string{
			s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmKMS,
			s3_constants.SeaweedFSSSEKMSKey:      "key",
		}),
		"/buckets/b/sse-c.bin": enc("sse-c.bin", map[string]string{
			s3_constants.AmzServerSideEncryptionCustomerAlgorithm: "AES256",
			s3_constants.SeaweedFSSSEIV:                           "iv",
		}),
		"/buckets/b/plain.txt": {Name: "plain.txt", Content: []byte("PLAIN"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5}},
	}
}

// storingFiler keeps what it creates, so a collection copy finds the
// collections it made
type storingFiler struct{ *webDavLockFiler }

func (f storingFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	resp, err := f.webDavLockFiler.CreateEntry(ctx, req)
	if err == nil && resp.GetError() == "" {
		f.mu.Lock()
		f.entries[strings.TrimSuffix(req.Directory, "/")+"/"+req.Entry.Name] = req.Entry
		f.mu.Unlock()
	}
	return resp, err
}

func TestEncryptedObjectsRefused(t *testing.T) {
	entries := davSSEEntries()
	// a folder S3 created in a bucket with default encryption carries the
	// markers too, but holds no ciphertext
	marked := func(name string) *filer_pb.Entry {
		entry := proto.Clone(entries["/buckets/b/sse-s3.txt"]).(*filer_pb.Entry)
		entry.Name, entry.IsDirectory, entry.Content = name, true, nil
		entry.Attributes = &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}
		return entry
	}
	entries["/buckets/folder"] = marked("folder")
	// a plain file is listed before the encrypted one, one level down
	entries["/buckets/enc"] = &filer_pb.Entry{Name: "enc", IsDirectory: true}
	entries["/buckets/enc/a.txt"] = &filer_pb.Entry{Name: "a.txt", Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}
	entries["/buckets/enc/sub"] = marked("sub")
	entries["/buckets/enc/sub/secret"] = proto.Clone(entries["/buckets/b/sse-kms"]).(*filer_pb.Entry)
	entries["/buckets/enc/sub/secret"].Name = "secret"
	entries["/buckets/keep"] = &filer_pb.Entry{Name: "keep", IsDirectory: true}
	_, fake := newWebDavLockFS(t, entries)
	fs := newTestDavFS(t, storingFiler{fake})
	h := davHandler(fs)
	serve := func(method, target string, header map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "http://x"+target, nil)
		for k, v := range header {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	for _, name := range []string{"sse-s3.txt", "sse-kms", "sse-c.bin"} {
		p := "/buckets/b/" + name
		for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPost} {
			rec := serve(method, p, map[string]string{"Range": "bytes=0-2"})
			if rec.Code != http.StatusForbidden || strings.Contains(rec.Body.String(), "CIPH") {
				t.Errorf("%s %s = %d %q, want 403 without the stored bytes", method, name, rec.Code, rec.Body.String())
			}
		}
		// onto a new name and over an existing file: nothing is created,
		// and the existing destination is not removed first
		for _, dst := range []string{"/buckets/b/copy", "/buckets/b/plain.txt"} {
			if rec := serve("COPY", p, map[string]string{"Destination": "http://x" + dst}); rec.Code != http.StatusForbidden {
				t.Errorf("COPY %s to %s = %d, want 403", name, dst, rec.Code)
			}
		}
		if deletes, _, creates := fake.counts(); deletes != 0 || creates != 0 {
			t.Fatalf("refused COPY of %s: %d deletes, %d creates", name, deletes, creates)
		}

		f := &WebDavFile{fs: fs, name: p, ctx: context.Background()}
		if n, err := f.Read(make([]byte, 16)); n != 0 || !errors.Is(err, errEncryptedContent) {
			t.Errorf("Read %s = %d, %v, want errEncryptedContent", name, n, err)
		}
	}

	// a collection holding an encrypted file at any depth is refused before
	// anything is copied or an existing destination is removed
	for _, dst := range []string{"/buckets/c", "/buckets/keep"} {
		if rec := serve("COPY", "/buckets/enc", map[string]string{"Destination": "http://x" + dst}); rec.Code != http.StatusForbidden {
			t.Errorf("COPY of a collection holding encrypted files to %s = %d, want 403", dst, rec.Code)
		}
	}
	if deletes, _, creates := fake.counts(); deletes != 0 || creates != 0 {
		t.Fatalf("refused collection COPY: %d deletes, %d creates", deletes, creates)
	}
	// a shallow copy reads no file
	if rec := serve("COPY", "/buckets/enc", map[string]string{"Destination": "http://x/buckets/c", "Depth": "0"}); rec.Code != http.StatusCreated {
		t.Errorf("Depth 0 COPY of a collection holding encrypted files = %d, want 201", rec.Code)
	}
	// marked folders are not encrypted files
	if rec := serve("COPY", "/buckets/folder", map[string]string{"Destination": "http://x/buckets/folder2"}); rec.Code != http.StatusCreated {
		t.Errorf("COPY of a folder with encryption markers = %d, want 201", rec.Code)
	}
	if rec := serve(http.MethodGet, "/buckets/folder", nil); rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET of a folder with encryption markers = %d, want 405", rec.Code)
	}

	// plain files are still served
	if rec := serve(http.MethodGet, "/buckets/b/plain.txt", nil); rec.Code != http.StatusOK || rec.Body.String() != "PLAIN" {
		t.Errorf("GET plain.txt = %d %q, want 200 PLAIN", rec.Code, rec.Body.String())
	}

	// listings still show encrypted files, typed without reading them
	for name, ctype := range map[string]string{"sse-s3.txt": "text/plain; charset=utf-8", "sse-kms": "application/octet-stream", "sse-c.bin": "application/octet-stream", "plain.txt": "text/plain; charset=utf-8"} {
		rec := serve("PROPFIND", "/buckets/b/"+name, map[string]string{"Depth": "0"})
		if body := rec.Body.String(); rec.Code != http.StatusMultiStatus || !strings.Contains(body, "<D:getcontenttype>"+ctype+"</D:getcontenttype>") {
			t.Errorf("PROPFIND %s = %d %s, want 207 with type %s", name, rec.Code, body, ctype)
		}
	}
	rec := serve("PROPFIND", "/buckets/b/", map[string]string{"Depth": "1"})
	if body := rec.Body.String(); rec.Code != http.StatusMultiStatus || strings.Count(body, "<D:response>") != 5 {
		t.Errorf("PROPFIND Depth 1 = %d, want 207 for the folder and its 4 files: %s", rec.Code, body)
	}

	// so does a server on a filer.path
	wrapped := davHandler(NewWrappedFs(fs, "/buckets"))
	rec = httptest.NewRecorder()
	wrapped.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://x/b/sse-kms", nil))
	if rec.Code != http.StatusForbidden {
		t.Errorf("GET under filer.path = %d, want 403", rec.Code)
	}

	// metadata operations stay allowed
	if rec := serve("MOVE", "/buckets/b/sse-kms", map[string]string{"Destination": "http://x/buckets/b/moved"}); rec.Code != http.StatusCreated {
		t.Errorf("MOVE of an encrypted file = %d, want 201", rec.Code)
	}
	if rec := serve(http.MethodDelete, "/buckets/b/sse-c.bin", nil); rec.Code != http.StatusNoContent {
		t.Errorf("DELETE of an encrypted file = %d, want 204", rec.Code)
	}
	if deletes, renames, _ := fake.counts(); deletes != 1 || renames != 1 {
		t.Errorf("MOVE and DELETE reached the filer as %d deletes, %d renames", deletes, renames)
	}
}

// a failed lookup may hide an encrypted file, so the read is not attempted;
// a missing file is left to the handler's 404
func TestEncryptedReadGuardLookupFailure(t *testing.T) {
	called := false
	h := copyMoveGuardHandler{
		fs:   &stubDavFs{errPaths: map[string]bool{"/broken": true}},
		next: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { called = true }),
	}
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPost} {
		called = false
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, "http://x/broken", nil))
		if w.Code != http.StatusInternalServerError || called {
			t.Errorf("%s /broken: status %d, handler called %v", method, w.Code, called)
		}
		called = false
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(method, "http://x/missing", nil))
		if !called {
			t.Errorf("%s /missing did not reach the handler", method)
		}
	}
}
