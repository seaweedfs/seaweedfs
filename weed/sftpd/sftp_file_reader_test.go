package sftpd

import (
	"bytes"
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/iotest"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A download is FileSize bytes: holes and an unstored tail read as zeros,
// and inline content counts only up to the size.
func TestDownloadReadsLogicalContent(t *testing.T) {
	rw := newRWTest(t, PermAll)
	objects := map[string][]byte{"3,01": []byte("AAAAAAAAAA"), "3,02": []byte("BBBBBBBBBB")}
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(objects[r.URL.Path[1:]])
	}))
	t.Cleanup(volume.Close)
	rw.fs.downloads = newDownloads(&SFTPServiceOptions{Filer: rw.fs.filerAddr, GrpcDialOption: rw.fs.grpcDialOption})
	inline := func(content string, size uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Content: []byte(content), Attributes: &filer_pb.FuseAttributes{FileSize: size}}
	}
	z := func(n int) string { return string(make([]byte, n)) }
	rw.fake.mu.Lock()
	rw.fake.volume = volume.Listener.Addr().String()
	files := map[string]*filer_pb.Entry{
		"gap":    chunkedEntry(30, fileChunk("3,01", 0, 10), fileChunk("3,02", 20, 10)),
		"tail":   chunkedEntry(15, fileChunk("3,01", 0, 10)),
		"cut":    inline("abcdef", 4),
		"padded": inline("abc", 6),
	}
	for name, e := range files {
		rw.fake.entries["/buckets/b/"+name] = e
	}
	rw.fake.entries["/buckets/b/remote"] = &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: 5}, RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 5}}
	rw.fake.mu.Unlock()
	if f, err := rw.client.Open("/b/remote"); err == nil {
		f.Close()
		t.Error("open of content an unreachable remote store holds succeeded")
	}
	for name, want := range map[string]string{
		"gap":    "AAAAAAAAAA" + z(10) + "BBBBBBBBBB",
		"tail":   "AAAAAAAAAA" + z(5),
		"cut":    "abcd",
		"padded": "abc" + z(3),
	} {
		f, err := rw.client.Open("/b/" + name)
		if err != nil {
			t.Fatalf("open %s: %v", name, err)
		}
		// One read of everything, then one-byte reads that start inside
		// holes and inline content too.
		for _, r := range []io.Reader{io.NewSectionReader(f, 0, 1<<20), iotest.OneByteReader(io.NewSectionReader(f, 0, 1<<20))} {
			got, err := io.ReadAll(r)
			if err != nil || !bytes.Equal(got, []byte(want)) {
				t.Errorf("%s: read %q (err %v), want %q", name, got, err, want)
			}
		}
		if err := f.Close(); err != nil {
			t.Errorf("%s: close: %v", name, err)
		}
	}
}

// Reads at or past the end, up to the largest offset, are EOF.
func TestDownloadEOFPastTheEnd(t *testing.T) {
	rw := newRWTest(t, PermAll)
	rw.fs.downloads = newDownloads(&SFTPServiceOptions{Filer: rw.fs.filerAddr, GrpcDialOption: rw.fs.grpcDialOption})
	ra, _, err := rw.fs.newFileReaderAt(context.Background(), "/f", chunkedEntry(30, fileChunk("3,01", 0, 10)))
	if err != nil {
		t.Fatal(err)
	}
	defer ra.(io.Closer).Close()
	for _, off := range []int64{30, 31, math.MaxInt64} {
		if n, err := ra.ReadAt(make([]byte, 1), off); n != 0 || err != io.EOF {
			t.Errorf("read at %d: n=%d err=%v, want EOF", off, n, err)
		}
	}
}

// A read across the 64 MiB section boundary, after a section with no
// chunks, joins both sides; the tail past the last chunk is zeros.
func TestDownloadAcrossSections(t *testing.T) {
	rw := newRWTest(t, PermAll)
	objects := map[string][]byte{"3,01": []byte("AAAAAAAAAA"), "3,02": []byte("BBBBBBBBBB")}
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(objects[r.URL.Path[1:]])
	}))
	t.Cleanup(volume.Close)
	rw.fake.mu.Lock()
	rw.fake.volume = volume.Listener.Addr().String()
	rw.fake.mu.Unlock()
	rw.fs.downloads = newDownloads(&SFTPServiceOptions{Filer: rw.fs.filerAddr, GrpcDialOption: rw.fs.grpcDialOption})
	const boundary = filer.SectionSize * 2 // the first two sections hold no chunk
	ra, _, err := rw.fs.newFileReaderAt(context.Background(), "/f", chunkedEntry(boundary+15, fileChunk("3,01", boundary-10, 10), fileChunk("3,02", boundary, 10)))
	if err != nil {
		t.Fatal(err)
	}
	defer ra.(io.Closer).Close()
	got := make([]byte, 30)
	n, err := ra.ReadAt(got, boundary-10)
	if want := "AAAAAAAAAABBBBBBBBBB\x00\x00\x00\x00\x00"; string(got[:n]) != want || err != io.EOF {
		t.Errorf("read across the boundary = %q (err %v), want %q and EOF", got[:n], err, want)
	}
	n, err = ra.ReadAt(got[:10], 5)
	if string(got[:n]) != string(make([]byte, 10)) || err != nil {
		t.Errorf("read in an empty section = %q (err %v), want zeros", got[:n], err)
	}
}

func TestInlineReaderRefusesNegativeOffset(t *testing.T) {
	if _, err := (inlineReaderAt{[]byte("abc"), 3}).ReadAt(make([]byte, 1), -1); err == nil {
		t.Error("read at a negative offset succeeded")
	}
}

func (f *lockTestFiler) CacheRemoteObjectToLocalCluster(_ context.Context, req *filer_pb.CacheRemoteObjectToLocalClusterRequest) (*filer_pb.CacheRemoteObjectToLocalClusterResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := req.Directory + "/" + req.Name
	cached, ok := f.remote[key]
	if !ok {
		return nil, status.Error(codes.Unavailable, "remote store unreachable")
	}
	f.entries[key] = cached
	return &filer_pb.CacheRemoteObjectToLocalClusterResponse{Entry: cached}, nil
}

// Content only a remote store holds is cached into the cluster on open, as
// a mount's read does, then read from the cached chunks.
func TestDownloadCachesRemoteOnlyContent(t *testing.T) {
	rw := newRWTest(t, PermAll)
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("AAAAAAAAAA"))
	}))
	t.Cleanup(volume.Close)
	rw.fs.downloads = newDownloads(&SFTPServiceOptions{Filer: rw.fs.filerAddr, GrpcDialOption: rw.fs.grpcDialOption})
	remote := &filer_pb.RemoteEntry{RemoteSize: 10}
	cached := chunkedEntry(10, fileChunk("3,01", 0, 10))
	cached.RemoteEntry = remote
	rw.fake.mu.Lock()
	rw.fake.volume = volume.Listener.Addr().String()
	rw.fake.entries["/buckets/b/remote"] = &filer_pb.Entry{Name: "remote", Attributes: &filer_pb.FuseAttributes{FileSize: 10, FileMode: 0o644}, RemoteEntry: remote}
	rw.fake.remote = map[string]*filer_pb.Entry{"/buckets/b/remote": cached}
	rw.fake.mu.Unlock()
	f, err := rw.client.Open("/b/remote")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer f.Close()
	if got, err := io.ReadAll(f); err != nil || string(got) != "AAAAAAAAAA" {
		t.Errorf("read %q (err %v), want the cached content", got, err)
	}
}

// A remote-only file resized by a truncate keeps the remote bytes below its
// new size: they are cached before the cut, and only a grown range is zeros.
// A cut to zero downloads nothing.
func TestResizedRemoteOnlyFileKeepsContent(t *testing.T) {
	for size, want := range map[int64]string{9: "abcdef\x00\x00\x00", 3: "abc", 0: ""} {
		rw := newRWTest(t, PermAll)
		volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("abcdef"))
		}))
		t.Cleanup(volume.Close)
		rw.fs.downloads = newDownloads(&SFTPServiceOptions{Filer: rw.fs.filerAddr, GrpcDialOption: rw.fs.grpcDialOption})
		remote := &filer_pb.RemoteEntry{RemoteSize: 6}
		cached := chunkedEntry(6, fileChunk("3,01", 0, 6))
		cached.Name, cached.RemoteEntry = "remote", remote
		rw.fake.mu.Lock()
		rw.fake.volume = volume.Listener.Addr().String()
		rw.fake.entries["/buckets/b/remote"] = &filer_pb.Entry{Name: "remote", Attributes: &filer_pb.FuseAttributes{FileSize: 6, FileMode: 0o644}, RemoteEntry: remote}
		if size > 0 {
			rw.fake.remote = map[string]*filer_pb.Entry{"/buckets/b/remote": cached}
		}
		rw.fake.mu.Unlock()
		if err := rw.client.Truncate("/b/remote", size); err != nil {
			t.Fatalf("truncate to %d: %v", size, err)
		}
		rw.fake.mu.Lock()
		rw.fake.entries["/buckets/b/remote"] = rw.fake.lastUpdate.Entry
		rw.fake.mu.Unlock()
		f, err := rw.client.Open("/b/remote")
		if err != nil {
			t.Fatalf("open at %d bytes: %v", size, err)
		}
		got, err := io.ReadAll(f)
		_ = f.Close()
		if err != nil || string(got) != want {
			t.Fatalf("read %q (err %v), want %q", got, err, want)
		}
	}
}

// A remote-backed file cut to zero and grown back to the remote size holds
// zeros, not the remote object it was cut from.
func TestDownloadCutRemoteFileGrownBackReadsZeros(t *testing.T) {
	rw := newRWTest(t, PermAll)
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("AAAAAAAAAA"))
	}))
	t.Cleanup(volume.Close)
	rw.fs.downloads = newDownloads(&SFTPServiceOptions{Filer: rw.fs.filerAddr, GrpcDialOption: rw.fs.grpcDialOption})
	remote := &filer_pb.RemoteEntry{RemoteETag: "etag", RemoteMtime: 1, RemoteSize: 10}
	cached := chunkedEntry(10, fileChunk("3,01", 0, 10))
	cached.RemoteEntry = remote
	rw.fake.mu.Lock()
	rw.fake.volume = volume.Listener.Addr().String()
	rw.fake.entries["/buckets/b/remote"] = &filer_pb.Entry{Name: "remote", Attributes: &filer_pb.FuseAttributes{FileSize: 10, FileMode: 0o644}, RemoteEntry: remote}
	rw.fake.remote = map[string]*filer_pb.Entry{"/buckets/b/remote": cached}
	rw.fake.mu.Unlock()
	for _, size := range []int64{0, 10} {
		if err := rw.client.Truncate("/b/remote", size); err != nil {
			t.Fatalf("truncate to %d: %v", size, err)
		}
		rw.fake.mu.Lock()
		rw.fake.entries["/buckets/b/remote"] = rw.fake.lastUpdate.Entry
		rw.fake.mu.Unlock()
	}
	f, err := rw.client.Open("/b/remote")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer f.Close()
	if got, err := io.ReadAll(f); err != nil || !bytes.Equal(got, make([]byte, 10)) {
		t.Errorf("read %q (err %v), want ten zeros", got, err)
	}
}
