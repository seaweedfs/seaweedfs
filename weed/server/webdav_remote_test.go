package weed_server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"

	"golang.org/x/net/webdav"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// remoteObject is what the remote store holds; no byte of it is zero, so
// content read as zeros cannot pass for it
var remoteObject = []byte("remote object bytes, not zeros")

// remoteOnlyEntry is a remote-mounted file whose local copy was dropped, as
// remote.uncache leaves it: no chunks, the remote object's size
func remoteOnlyEntry(name string) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:        name,
		Attributes:  &filer_pb.FuseAttributes{FileMode: 0644, FileSize: uint64(len(remoteObject)), Mtime: 1700000000},
		RemoteEntry: &filer_pb.RemoteEntry{StorageName: "r", RemoteETag: "etag-1", RemoteMtime: 1700000000, RemoteSize: int64(len(remoteObject))},
	}
}

// remoteCacheFiler answers CacheRemoteObjectToLocalCluster as the filer
// does: it stores the remote object's bytes in the entry and returns it.
// Uploads go to a stand-in volume server that keeps what it receives.
type remoteCacheFiler struct {
	storingFiler
	volume string
	// cache replaces the cached entry the filer returns, or fails the call
	cache func(cached *filer_pb.Entry) (*filer_pb.Entry, error)
	prune bool // a NotFound cache answer removes the entry, as the filer does

	mu       sync.Mutex
	cached   []string // paths the filer was asked to cache
	uploaded []byte
}

func (f *remoteCacheFiler) CacheRemoteObjectToLocalCluster(_ context.Context, req *filer_pb.CacheRemoteObjectToLocalClusterRequest) (*filer_pb.CacheRemoteObjectToLocalClusterResponse, error) {
	p := string(util.NewFullPath(req.Directory, req.Name))
	f.mu.Lock()
	f.cached = append(f.cached, p)
	f.mu.Unlock()
	f.webDavLockFiler.mu.Lock()
	defer f.webDavLockFiler.mu.Unlock()
	entry, ok := f.entries[p]
	if !ok {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	cached := proto.Clone(entry).(*filer_pb.Entry)
	cached.Content = remoteObject
	if f.cache != nil {
		var err error
		if cached, err = f.cache(cached); err != nil {
			if f.prune && status.Code(err) == codes.NotFound {
				// the filer removes an entry whose remote object is gone
				delete(f.entries, p)
			}
			return nil, err
		}
	}
	if f.cache == nil {
		f.entries[p] = cached
	}
	return &filer_pb.CacheRemoteObjectToLocalClusterResponse{Entry: cached}, nil
}

func (f *remoteCacheFiler) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	return &filer_pb.AssignVolumeResponse{FileId: "1,0000000100001234", Location: &filer_pb.Location{Url: f.volume}}, nil
}

func (f *remoteCacheFiler) cacheCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cached...)
}

func newRemoteCacheFS(t *testing.T, cache func(*filer_pb.Entry) (*filer_pb.Entry, error)) (*WebDavFileSystem, *remoteCacheFiler) {
	t.Helper()
	entries := map[string]*filer_pb.Entry{
		"/buckets/b/remote.bin": remoteOnlyEntry("remote.bin"),
		"/buckets/b/noext":      remoteOnlyEntry("noext"),
		"/buckets/b/dir":        {Name: "dir", IsDirectory: true},
		"/buckets/b/dir/sub":    {Name: "sub", IsDirectory: true},
		"/buckets/b/dir/sub/r":  remoteOnlyEntry("r"),
		"/buckets/keep":         {Name: "keep", IsDirectory: true},
		"/buckets/b/plain.txt":  {Name: "plain.txt", Content: []byte("PLAIN"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5}},
	}
	_, lockFiler := newWebDavLockFS(t, entries)
	fake := &remoteCacheFiler{storingFiler: storingFiler{lockFiler}, cache: cache}
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		fake.mu.Lock()
		fake.uploaded = append(fake.uploaded, body...)
		fake.mu.Unlock()
		w.Write([]byte(`{"size":` + strconv.Itoa(len(remoteObject)) + `}`))
	}))
	t.Cleanup(volume.Close)
	fake.volume = strings.TrimPrefix(volume.URL, "http://")
	fs := newTestDavFS(t, fake)
	fs.filerClient = wdclient.NewFilerClient([]pb.ServerAddress{fs.option.Filer}, fs.option.GrpcDialOption, "")
	t.Cleanup(fs.filerClient.Close)
	return fs, fake
}

func serveDav(h http.Handler, method, target string, header map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "http://x"+target, nil)
	for k, v := range header {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// A remote-mounted file whose local copy was dropped has no chunks: WebDAV
// read it as zeros, on GET and on COPY. It now has the filer cache it first,
// as S3, SFTP and the mount do.
func TestWebDavReadsRemoteOnlyContent(t *testing.T) {
	t.Run("GET", func(t *testing.T) {
		fs, fake := newRemoteCacheFS(t, nil)
		rec := serveDav(davHandler(fs), http.MethodGet, "/buckets/b/remote.bin", nil)
		if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), remoteObject) {
			t.Fatalf("GET = %d %q, want 200 %q", rec.Code, rec.Body.Bytes(), remoteObject)
		}
		if calls := fake.cacheCalls(); len(calls) != 1 || calls[0] != "/buckets/b/remote.bin" {
			t.Errorf("cache calls = %v, want one for /buckets/b/remote.bin", calls)
		}
	})
	t.Run("Range GET", func(t *testing.T) {
		fs, _ := newRemoteCacheFS(t, nil)
		rec := serveDav(davHandler(fs), http.MethodGet, "/buckets/b/remote.bin", map[string]string{"Range": "bytes=7-12"})
		if want := remoteObject[7:13]; rec.Code != http.StatusPartialContent || !bytes.Equal(rec.Body.Bytes(), want) {
			t.Fatalf("Range GET = %d %q, want 206 %q", rec.Code, rec.Body.Bytes(), want)
		}
	})
	t.Run("GET under filer.path", func(t *testing.T) {
		fs, _ := newRemoteCacheFS(t, nil)
		rec := serveDav(davHandler(NewWrappedFs(fs, "/buckets")), http.MethodGet, "/b/remote.bin", nil)
		if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), remoteObject) {
			t.Fatalf("GET = %d %q, want 200 %q", rec.Code, rec.Body.Bytes(), remoteObject)
		}
	})
	t.Run("COPY", func(t *testing.T) {
		fs, fake := newRemoteCacheFS(t, nil)
		rec := serveDav(davHandler(fs), "COPY", "/buckets/b/remote.bin", map[string]string{"Destination": "http://x/buckets/b/copy.bin"})
		if rec.Code != http.StatusCreated {
			t.Fatalf("COPY = %d %s, want 201", rec.Code, rec.Body.String())
		}
		fake.mu.Lock()
		uploaded := fake.uploaded
		fake.mu.Unlock()
		if !bytes.Contains(uploaded, remoteObject) {
			t.Errorf("COPY uploaded %q, want the remote object %q", uploaded, remoteObject)
		}
	})
	t.Run("COPY of a collection", func(t *testing.T) {
		fs, fake := newRemoteCacheFS(t, nil)
		rec := serveDav(davHandler(fs), "COPY", "/buckets/b/dir", map[string]string{"Destination": "http://x/buckets/b/dir2"})
		if rec.Code != http.StatusCreated {
			t.Fatalf("COPY = %d %s, want 201", rec.Code, rec.Body.String())
		}
		fake.mu.Lock()
		uploaded := fake.uploaded
		fake.mu.Unlock()
		if !bytes.Contains(uploaded, remoteObject) {
			t.Errorf("COPY uploaded %q, want the remote object %q", uploaded, remoteObject)
		}
		if calls := fake.cacheCalls(); len(calls) != 1 || calls[0] != "/buckets/b/dir/sub/r" {
			t.Errorf("cache calls = %v, want one for /buckets/b/dir/sub/r", calls)
		}
	})
	t.Run("refused COPY does not download", func(t *testing.T) {
		fs, fake := newRemoteCacheFS(t, nil)
		h := davHandler(fs)
		if rec := serveDav(h, "COPY", "/buckets/b/remote.bin", map[string]string{"Destination": "http://x/buckets/missing/copy.bin"}); rec.Code != http.StatusConflict {
			t.Errorf("COPY into a missing collection = %d, want 409", rec.Code)
		}
		if rec := serveDav(h, "COPY", "/buckets/b/remote.bin", map[string]string{"Destination": "http://x/buckets/b/plain.txt", "Overwrite": "F"}); rec.Code != http.StatusPreconditionFailed {
			t.Errorf("COPY onto an existing file with Overwrite F = %d, want 412", rec.Code)
		}
		if rec := serveDav(h, "COPY", "/buckets/b/dir", map[string]string{"Destination": "http://x/buckets/b/dir2", "Depth": "0"}); rec.Code != http.StatusCreated {
			t.Errorf("Depth 0 COPY of a collection = %d, want 201", rec.Code)
		}
		for _, src := range []string{"/buckets/b/remote.bin", "/buckets/b/dir"} {
			if rec := serveDav(h, "COPY", src, map[string]string{"Destination": "http://x/buckets/b/copy3", "Depth": "1"}); rec.Code != http.StatusBadRequest {
				t.Errorf("Depth 1 COPY of %s = %d, want 400", src, rec.Code)
			}
		}
		if calls := fake.cacheCalls(); len(calls) != 0 {
			t.Errorf("cached %v", calls)
		}
	})
	t.Run("read of an uncached file", func(t *testing.T) {
		// what a collection COPY reads, and a GET that finds the file
		// uncached again after the handler's check
		fs, fake := newRemoteCacheFS(t, nil)
		f := &WebDavFile{fs: fs, name: "/buckets/b/remote.bin", ctx: context.Background()}
		got, err := io.ReadAll(f)
		if err != nil || !bytes.Equal(got, remoteObject) {
			t.Fatalf("Read = %q, %v, want %q", got, err, remoteObject)
		}
		if calls := fake.cacheCalls(); len(calls) != 1 {
			t.Errorf("cache calls = %v, want one", calls)
		}
	})
	t.Run("HEAD and PROPFIND do not download", func(t *testing.T) {
		fs, fake := newRemoteCacheFS(t, nil)
		h := davHandler(fs)
		rec := serveDav(h, http.MethodHead, "/buckets/b/noext", nil)
		if rec.Code != http.StatusOK || rec.Header().Get("Content-Length") != strconv.Itoa(len(remoteObject)) || rec.Header().Get("Content-Type") != "application/octet-stream" {
			t.Errorf("HEAD = %d, Content-Length %q, Content-Type %q, want 200, %d, application/octet-stream", rec.Code, rec.Header().Get("Content-Length"), rec.Header().Get("Content-Type"), len(remoteObject))
		}
		// a type webdav.Handler cannot name from the extension it sniffs
		// by reading the file
		for _, target := range []string{"/buckets/b/noext", "/buckets/b/"} {
			depth := map[string]string{"Depth": "1"}
			rec = serveDav(h, "PROPFIND", target, depth)
			if body := rec.Body.String(); rec.Code != http.StatusMultiStatus || !strings.Contains(body, "<D:getcontenttype>application/octet-stream</D:getcontenttype>") {
				t.Errorf("PROPFIND %s = %d %s, want 207 typed application/octet-stream", target, rec.Code, body)
			}
		}
		if calls := fake.cacheCalls(); len(calls) != 0 {
			t.Errorf("HEAD and PROPFIND cached %v", calls)
		}
	})
}

// A download that fails, or brings back other content than the file that
// was looked up, is an error: never zeros, and a COPY leaves an existing
// destination alone.
func TestWebDavRemoteOnlyDownloadFailure(t *testing.T) {
	tests := []struct {
		name  string
		cache func(*filer_pb.Entry) (*filer_pb.Entry, error)
		code  int
	}{
		{"remote unreachable", func(*filer_pb.Entry) (*filer_pb.Entry, error) {
			return nil, errors.New("remote store unreachable")
		}, http.StatusServiceUnavailable},
		{"remote object gone", func(*filer_pb.Entry) (*filer_pb.Entry, error) {
			return nil, status.Error(codes.NotFound, "remote object not found")
		}, http.StatusNotFound},
		{"nothing cached", func(e *filer_pb.Entry) (*filer_pb.Entry, error) {
			e.Content = nil
			return e, nil
		}, http.StatusServiceUnavailable},
		{"cut and grown back while downloading", func(e *filer_pb.Entry) (*filer_pb.Entry, error) {
			e.Content = nil
			e.MarkRemoteCut()
			return e, nil
		}, http.StatusServiceUnavailable},
		{"newer remote object", func(e *filer_pb.Entry) (*filer_pb.Entry, error) {
			e.RemoteEntry.RemoteETag = "etag-2"
			return e, nil
		}, http.StatusServiceUnavailable},
		{"other size", func(e *filer_pb.Entry) (*filer_pb.Entry, error) {
			e.Content = append(e.Content, '!')
			e.Attributes.FileSize++
			return e, nil
		}, http.StatusServiceUnavailable},
		{"replaced by an empty encrypted object", func(e *filer_pb.Entry) (*filer_pb.Entry, error) {
			e.Content = nil
			e.Extended = map[string][]byte{
				s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmAES256),
				s3_constants.SeaweedFSSSES3Key:       []byte("key"),
			}
			return e, nil
		}, http.StatusForbidden},
		{"replaced by an encrypted object", func(e *filer_pb.Entry) (*filer_pb.Entry, error) {
			e.Extended = map[string][]byte{
				s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmAES256),
				s3_constants.SeaweedFSSSES3Key:       []byte("key"),
			}
			return e, nil
		}, http.StatusForbidden},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs, fake := newRemoteCacheFS(t, tt.cache)
			h := davHandler(fs)
			for _, header := range []map[string]string{nil, {"Range": "bytes=0-3"}} {
				rec := serveDav(h, http.MethodGet, "/buckets/b/remote.bin", header)
				if rec.Code != tt.code || bytes.Contains(rec.Body.Bytes(), []byte{0}) {
					t.Errorf("GET %v = %d %q, want %d", header, rec.Code, rec.Body.Bytes(), tt.code)
				}
			}
			rec := serveDav(h, "COPY", "/buckets/b/remote.bin", map[string]string{"Destination": "http://x/buckets/b/plain.txt"})
			if rec.Code != tt.code {
				t.Errorf("COPY = %d, want %d", rec.Code, tt.code)
			}
			rec = serveDav(h, "COPY", "/buckets/b/dir", map[string]string{"Destination": "http://x/buckets/keep"})
			if tt.code == http.StatusNotFound {
				// a collection COPY skips a file that is gone, below
			} else if rec.Code != tt.code {
				t.Errorf("COPY of a collection = %d, want %d", rec.Code, tt.code)
			}
			if deletes, _, creates := fake.counts(); tt.code != http.StatusNotFound && (deletes != 0 || creates != 0) {
				t.Errorf("failed COPY: %d deletes, %d creates", deletes, creates)
			}
			f := &WebDavFile{fs: fs, name: "/buckets/b/remote.bin", ctx: context.Background()}
			if n, err := f.Read(make([]byte, 64)); n != 0 || err == nil || err == io.EOF {
				t.Errorf("Read = %d, %v, want an error", n, err)
			}
		})
	}
}

// Entries whose content is local are read as they are, without asking the
// filer to cache anything.
func TestWebDavLocalContentNotDownloaded(t *testing.T) {
	size := uint64(len(remoteObject))
	cut := remoteOnlyEntry("cut")
	cut.MarkRemoteCut() // cut to zero and grown back: local zeros
	truncated := remoteOnlyEntry("truncated")
	truncated.Attributes.FileSize = size / 2 // a truncate moved the size off the object's
	cachedCopy := remoteOnlyEntry("cached")
	cachedCopy.Content = remoteObject
	for _, tt := range []struct {
		entry *filer_pb.Entry
		want  []byte
	}{
		{cut, make([]byte, size)},
		{truncated, make([]byte, size/2)},
		{cachedCopy, remoteObject},
	} {
		t.Run(tt.entry.Name, func(t *testing.T) {
			fs, fake := newRemoteCacheFS(t, nil)
			fake.webDavLockFiler.entries["/buckets/b/"+tt.entry.Name] = tt.entry
			f := &WebDavFile{fs: fs, name: "/buckets/b/" + tt.entry.Name, ctx: context.Background()}
			got, err := io.ReadAll(f)
			if err != nil {
				t.Fatalf("Read: %v", err)
			}
			if !bytes.Equal(got, tt.want) {
				t.Errorf("Read = %q, want %q", got, tt.want)
			}
			if calls := fake.cacheCalls(); len(calls) != 0 {
				t.Errorf("cached %v", calls)
			}
		})
	}
}

// A listing may leave out the quotes of an ETag.
func TestSameRemoteObjectWithoutQuotes(t *testing.T) {
	listed, stated := remoteOnlyEntry("a"), remoteOnlyEntry("a")
	for etag, want := range map[string]bool{`"etag-1"`: true, `"etag-2"`: false} {
		stated.RemoteEntry.RemoteETag = etag
		if got := sameRemoteObject(listed, stated); got != want {
			t.Errorf("%s and %s: same object %v, want %v", listed.RemoteEntry.RemoteETag, etag, got, want)
		}
	}
}

// Content only a remote store holds is tagged by its remote object: without
// chunks or content every such file shared one ETag, so a sync client
// comparing ETags missed a newer remote object.
func TestRemoteOnlyETag(t *testing.T) {
	a, b := remoteOnlyEntry("a"), remoteOnlyEntry("b")
	b.RemoteEntry.RemoteETag = "etag-2"
	etagA, etagB := toFileInfo("/a", a).etag, toFileInfo("/b", b).etag
	if etagA == "" || etagA == etagB {
		t.Errorf("remote objects etag-1 and etag-2 got ETags %q and %q", etagA, etagB)
	}
	if again := toFileInfo("/a", remoteOnlyEntry("a")).etag; again != etagA {
		t.Errorf("one remote object got ETags %q and %q", etagA, again)
	}
	newer := remoteOnlyEntry("a")
	newer.RemoteEntry.RemoteMtime++
	if etag := toFileInfo("/a", newer).etag; etag == etagA {
		t.Errorf("a newer remote object kept ETag %q", etag)
	}
}

// A GET is served from the entry the filer cached, so its size, type and
// ETag belong to the bytes sent; a HEAD answers from the remote-only entry
// without downloading it.
func TestServedFileIsCachedEntry(t *testing.T) {
	fs, fake := newRemoteCacheFS(t, nil)
	stub := toFileInfo("/buckets/b/remote.bin", remoteOnlyEntry("remote.bin"))

	head := contentTypeFS{FileSystem: fs, header: http.Header{}}
	f, err := head.OpenFile(context.Background(), "/buckets/b/remote.bin", os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("open for HEAD: %v", err)
	}
	fi, _ := f.Stat()
	f.Close()
	if etag := fi.(*FileInfo).etag; etag != stub.etag {
		t.Errorf("HEAD ETag = %q, want the remote object's %q", etag, stub.etag)
	}
	if calls := fake.cacheCalls(); len(calls) != 0 {
		t.Fatalf("HEAD cached %v", calls)
	}

	get := contentTypeFS{FileSystem: fs, header: http.Header{}, read: true}
	f, err = get.OpenFile(context.Background(), "/buckets/b/remote.bin", os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("open for GET: %v", err)
	}
	defer f.Close()
	fi, _ = f.Stat()
	cached := remoteOnlyEntry("remote.bin")
	cached.Content = remoteObject
	if etag := fi.(*FileInfo).etag; etag != contentETag(cached) {
		t.Errorf("GET ETag = %q, want the cached entry's %q", etag, contentETag(cached))
	}
	got, err := io.ReadAll(f)
	if err != nil || !bytes.Equal(got, remoteObject) {
		t.Errorf("Read = %q, %v, want %q", got, err, remoteObject)
	}
	if calls := fake.cacheCalls(); len(calls) != 1 {
		t.Errorf("cache calls = %v, want one", calls)
	}
}

// A file whose remote object is gone is removed by the filer when it is
// asked to cache it; a collection COPY skips it, as it skips any file removed
// while it copies, instead of failing the whole COPY with 404.
func TestWebDavCollectionCopySkipsGoneRemoteFile(t *testing.T) {
	fs, fake := newRemoteCacheFS(t, func(*filer_pb.Entry) (*filer_pb.Entry, error) {
		return nil, status.Error(codes.NotFound, "remote object not found")
	})
	fake.prune = true
	rec := serveDav(davHandler(fs), "COPY", "/buckets/b/dir", map[string]string{"Destination": "http://x/buckets/b/dir2"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("COPY = %d %s, want 201", rec.Code, rec.Body.String())
	}
	fake.webDavLockFiler.mu.Lock()
	defer fake.webDavLockFiler.mu.Unlock()
	if _, ok := fake.entries["/buckets/b/dir2/sub"]; !ok {
		t.Error("the collection was not copied")
	}
	if _, ok := fake.entries["/buckets/b/dir2/sub/r"]; ok {
		t.Error("the gone file was copied")
	}
}

// A download that fails while webdav.Handler opens the file for a GET is
// answered with its own status: webdav.Handler answers 404 for any failed
// open, which a sync client takes for a deleted file.
func TestWebDavServedFileDownloadFailureStatus(t *testing.T) {
	fs, _ := newRemoteCacheFS(t, func(*filer_pb.Entry) (*filer_pb.Entry, error) {
		return nil, errors.New("remote store unreachable")
	})
	// past the up-front cache, as when the file becomes remote-only again
	// between that cache and the open
	h := copyMoveGuardHandler{fs: fs, next: &webdav.Handler{FileSystem: fs, LockSystem: webdav.NewMemLS()}}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "http://x/buckets/b/remote.bin", nil)
	h.contentTypeHandler(rec, req).ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" || bytes.Contains(rec.Body.Bytes(), []byte{0}) {
		t.Errorf("GET = %d %q, Retry-After %q, want 503 with Retry-After", rec.Code, rec.Body.Bytes(), rec.Header().Get("Retry-After"))
	}
}

// failingLookupFiler fails the lookup of remote.bin, as a filer that is not
// answering; the root is found
type failingLookupFiler struct{ *remoteCacheFiler }

func (f failingLookupFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	switch {
	case req.Name == "remote.bin":
		return nil, status.Error(codes.Unavailable, "filer unavailable")
	case req.Directory == "/" && req.Name == "":
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: "/", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}}, nil
	}
	return f.remoteCacheFiler.LookupDirectoryEntry(ctx, req)
}

// OpenFile answers a failed lookup with a file that is not the one asked
// for; caching that would cache nothing and pass the download on to a read
// after the 200.
func TestCacheRemoteFileLookupFailure(t *testing.T) {
	_, fake := newRemoteCacheFS(t, nil)
	fs := newTestDavFS(t, failingLookupFiler{fake})
	h := copyMoveGuardHandler{fs: fs}
	if err := h.cacheRemoteFile(context.Background(), "/buckets/b/remote.bin"); err == nil {
		t.Error("cacheRemoteFile after a failed lookup = nil, want an error")
	}
}
