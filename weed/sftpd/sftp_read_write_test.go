package sftpd

import (
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/pkg/sftp"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// newTestClient serves fs as one SFTP session over in-memory pipes and
// returns a client connected to it.
func newTestClient(t *testing.T, fs *SftpServer) *sftp.Client {
	client, _ := newDroppableTestClient(t, fs)
	return client
}

// newDroppableTestClient is newTestClient, plus a func that ends the session
// as a dropped connection does and returns once the server has closed the
// handles left open.
func newDroppableTestClient(t *testing.T, fs *SftpServer) (*sftp.Client, func()) {
	t.Helper()
	serverR, clientW := io.Pipe()
	clientR, serverW := io.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = handleSFTP(pipeStream{serverR, serverW}, fs)
	}()
	client, err := sftp.NewClientPipe(clientR, clientW)
	if err != nil {
		t.Fatalf("sftp client: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
		<-done
	})
	return client, func() {
		_ = clientW.Close()
		<-done
	}
}

// rwTest serves /buckets/b/rw.txt ("abcdef") and the empty
// /buckets/b/empty.txt, with a stand-in filer HTTP endpoint that stores
// uploads and records their bodies.
type rwTest struct {
	client *sftp.Client
	drop   func()
	fs     *SftpServer
	fake   *lockTestFiler
	mu     sync.Mutex
	bodies []string
}

func newRWTest(t *testing.T, perms ...string) *rwTest {
	t.Helper()
	fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/b":           {Name: "b", IsDirectory: true},
		"/buckets/b/rw.txt":    {Name: "rw.txt", Content: []byte("abcdef"), Attributes: &filer_pb.FuseAttributes{FileSize: 6, FileMode: 0o644}},
		"/buckets/b/empty.txt": {Name: "empty.txt"},
	})
	fs.user.Permissions = map[string][]string{"/buckets": perms}
	rw := &rwTest{fs: fs, fake: fake}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// A gRPC client still redialing an earlier server on this port sends PRI.
		if r.Method != http.MethodPut {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		rw.mu.Lock()
		rw.bodies = append(rw.bodies, string(body))
		rw.mu.Unlock()
		fake.mu.Lock()
		fake.entries[r.URL.Path] = &filer_pb.Entry{Name: path.Base(r.URL.Path), Content: body, Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, FileSize: uint64(len(body))},
			Extended: map[string][]byte{extUploadIdKey: []byte(r.Header.Get(extUploadIdKey))}}
		fake.mu.Unlock()
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(ts.Close)
	_, grpcPort, _ := net.SplitHostPort(fs.filerAddr.ToGrpcAddress())
	fs.filerAddr = pb.ServerAddress(strings.TrimPrefix(ts.URL, "http://") + "." + grpcPort)
	rw.client, rw.drop = newDroppableTestClient(t, fs)
	return rw
}

func (rw *rwTest) uploads() []string {
	rw.mu.Lock()
	defer rw.mu.Unlock()
	return append([]string(nil), rw.bodies...)
}

// A read on a handle opened for reading and writing must return the file's
// bytes and leave them alone. pkg/sftp serves reads on a write-only handle as
// writes of the read buffer, which put zeros over the start of the file.
func TestReadWriteOpenReadsExistingContent(t *testing.T) {
	rw := newRWTest(t, PermAll)

	f, err := rw.client.OpenFile("/b/rw.txt", os.O_RDWR)
	if err != nil {
		t.Fatalf("open read-write: %v", err)
	}
	head := make([]byte, 3)
	if n, err := f.ReadAt(head, 0); n != 3 || string(head) != "abc" {
		t.Fatalf("read 3 at 0 = %q (n=%d, err=%v), want %q", head[:n], n, err, "abc")
	}
	if _, err := f.WriteAt([]byte("XY"), 4); err != nil {
		t.Fatalf("write at 4: %v", err)
	}
	all := make([]byte, 6)
	if n, err := f.ReadAt(all, 0); string(all[:n]) != "abcdXY" {
		t.Fatalf("content after read and write = %q (err=%v), want %q", all[:n], err, "abcdXY")
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if got := rw.uploads(); len(got) != 1 || got[0] != "abcdXY" {
		t.Fatalf("uploaded on close = %q, want one upload of %q", got, "abcdXY")
	}
}

// Close uploads a read-write handle again only if it changed the file:
// reading must not rewrite it (nor restore it once removed), while a
// truncating or creating open, or a setstat on the handle, does change it.
func TestReadWriteOpenUploadsOnlyChanges(t *testing.T) {
	for _, c := range []struct {
		name  string
		path  string
		flags int
		do    func(*sftp.File, *lockTestFiler) error
		want  []string
		mode  os.FileMode // stored afterwards, when set
	}{
		{name: "read", path: "/b/rw.txt", flags: os.O_RDWR},
		{name: "read empty", path: "/b/empty.txt", flags: os.O_RDWR},
		{name: "read removed", path: "/b/rw.txt", flags: os.O_RDWR | os.O_CREATE, do: func(_ *sftp.File, fake *lockTestFiler) error {
			fake.mu.Lock()
			defer fake.mu.Unlock()
			delete(fake.entries, "/buckets/b/rw.txt")
			return nil
		}},
		{name: "truncate", path: "/b/rw.txt", flags: os.O_RDWR | os.O_TRUNC, want: []string{""}},
		{name: "create", path: "/b/new.txt", flags: os.O_RDWR | os.O_CREATE, want: []string{""}},
		{name: "ftruncate", path: "/b/rw.txt", flags: os.O_RDWR, do: func(f *sftp.File, _ *lockTestFiler) error { return f.Truncate(3) }, want: []string{"abc"}},
		{name: "fchmod", path: "/b/rw.txt", flags: os.O_RDWR, do: func(f *sftp.File, _ *lockTestFiler) error { return f.Chmod(0o600) }, want: []string{"abcdef"}, mode: 0o600},
	} {
		t.Run(c.name, func(t *testing.T) {
			rw := newRWTest(t, PermAll)

			f, err := rw.client.OpenFile(c.path, c.flags)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			if _, err := f.ReadAt(make([]byte, 6), 0); err != nil && err != io.EOF {
				t.Fatalf("read: %v", err)
			}
			if c.do != nil {
				if err := c.do(f, rw.fake); err != nil {
					t.Fatalf("%s: %v", c.name, err)
				}
			}
			if err := f.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			if got := rw.uploads(); !slices.Equal(got, c.want) {
				t.Fatalf("uploaded on close = %q, want %q", got, c.want)
			}
			if mode := os.FileMode(rw.fake.lastUpdate.GetEntry().GetAttributes().GetFileMode()).Perm(); c.mode != 0 && mode != c.mode {
				t.Errorf("stored mode %o, want %o", mode, c.mode)
			}
		})
	}
}

// A truncate can grow a file to any size without storing anything. Opening it
// for writing must not turn that size into zeros on the server's disk.
func TestReadWriteOpenGrownFile(t *testing.T) {
	rw := newRWTest(t, PermAll)
	const size = 1 << 40
	rw.fake.mu.Lock()
	rw.fake.entries["/buckets/b/grown.txt"] = &filer_pb.Entry{Name: "grown.txt", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileSize: size, FileMode: 0o644}}
	rw.fake.mu.Unlock()

	f, err := rw.client.OpenFile("/b/grown.txt", os.O_RDWR)
	if err != nil {
		t.Fatalf("open read-write: %v", err)
	}
	buf := make([]byte, 2)
	if n, err := f.ReadAt(buf, 0); n != 2 || string(buf) != "x\x00" {
		t.Fatalf("read at 0 = %q (err=%v), want %q", buf[:n], err, "x\x00")
	}
	if n, err := f.ReadAt(buf, size-2); n != 2 || string(buf) != "\x00\x00" {
		t.Fatalf("read at the end = %q (err=%v), want two zeros", buf[:n], err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if got := rw.uploads(); len(got) != 0 {
		t.Fatalf("uploaded %d times on close, want none", len(got))
	}
}

// Close uploads the bytes up to the last one copied or written, and keeps a
// hole after them, however it was made, as the file's size.
func TestCloseKeepsTrailingHoleAsSize(t *testing.T) {
	const size = 1 << 40
	for _, c := range []struct {
		name  string
		flags int
		do    func(*sftp.File) error
		want  string
	}{
		{name: "write in grown file", flags: os.O_RDWR, do: func(f *sftp.File) error {
			_, err := f.WriteAt([]byte("y"), 1)
			return err
		}, want: "xy"},
		{name: "empty write past the data", flags: os.O_RDWR, do: func(f *sftp.File) error {
			if _, err := f.WriteAt([]byte("y"), 1); err != nil {
				return err
			}
			_, err := f.WriteAt(nil, size-1)
			return err
		}, want: "xy"},
		{name: "ftruncate up", flags: os.O_RDWR | os.O_TRUNC, do: func(f *sftp.File) error {
			if _, err := f.Write([]byte("abc")); err != nil {
				return err
			}
			return f.Truncate(size)
		}, want: "abc"},
	} {
		t.Run(c.name, func(t *testing.T) {
			rw := newRWTest(t, PermAll)
			rw.fake.mu.Lock()
			rw.fake.entries["/buckets/b/grown.txt"] = &filer_pb.Entry{Name: "grown.txt", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileSize: size, FileMode: 0o644}}
			rw.fake.mu.Unlock()

			f, err := rw.client.OpenFile("/b/grown.txt", c.flags)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			if err := c.do(f); err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			if got := rw.uploads(); len(got) != 1 || got[0] != c.want {
				t.Fatalf("uploaded on close = %q, want one upload of %q", got, c.want)
			}
			if got := rw.fake.lastUpdate.GetEntry().GetAttributes().GetFileSize(); got != size {
				t.Fatalf("stored size %d, want %d", got, uint64(size))
			}
		})
	}
}

// An overwrite keeps the file's owner; a new file belongs to the uploader.
func TestUploadKeepsOwnerOfReplacedFile(t *testing.T) {
	for _, c := range []struct {
		path     string
		uid, gid uint32
		chown    bool
	}{
		{path: "/b/rw.txt", uid: 2000, gid: 2001},
		{path: "/b/rw.txt", uid: 3000, gid: 3001, chown: true},
		{path: "/b/new.txt", uid: 1000, gid: 1000},
	} {
		rw := newRWTest(t, PermAll)
		attrs := rw.fake.entries["/buckets/b/rw.txt"].Attributes
		attrs.Uid, attrs.Gid = 2000, 2001
		f, err := rw.client.OpenFile(c.path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
		if err != nil {
			t.Fatalf("open %s: %v", c.path, err)
		}
		if _, err := f.Write([]byte("new")); err != nil {
			t.Fatalf("write %s: %v", c.path, err)
		}
		if c.chown {
			rw.fs.user.Username = "root"
			if err := f.Chown(int(c.uid), int(c.gid)); err != nil {
				t.Fatalf("chown %s: %v", c.path, err)
			}
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close %s: %v", c.path, err)
		}
		got := rw.fake.lastUpdate.Entry.Attributes
		if got.Uid != c.uid || got.Gid != c.gid {
			t.Errorf("%s (chown %v): owner %d:%d, want %d:%d", c.path, c.chown, got.Uid, got.Gid, c.uid, c.gid)
		}
	}
}

// Without read permission a read-write open still writes, as a write-only
// open would, but reads only what the handle itself wrote.
func TestReadWriteOpenWithoutReadPermission(t *testing.T) {
	for _, c := range []struct {
		name     string
		path     string
		flags    int
		readable bool // the handle starts empty, so reading needs no permission
		want     string
	}{
		{"existing", "/b/rw.txt", os.O_RDWR, false, "XYcdef"},
		{"truncate", "/b/rw.txt", os.O_RDWR | os.O_TRUNC, true, "XY"},
		{"create", "/b/new.txt", os.O_RDWR | os.O_CREATE, true, "XY"},
	} {
		t.Run(c.name, func(t *testing.T) {
			rw := newRWTest(t, "write")

			f, err := rw.client.OpenFile(c.path, c.flags)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			if _, err := f.WriteAt([]byte("XY"), 0); err != nil {
				t.Fatalf("write: %v", err)
			}
			b := make([]byte, 2)
			n, err := f.ReadAt(b, 0)
			if c.readable && string(b[:n]) != "XY" {
				t.Fatalf("read back own write = %q (err=%v), want %q", b[:n], err, "XY")
			}
			if !c.readable && (err == nil || n > 0) {
				t.Fatalf("read without read permission = %q (err=%v), want refused", b[:n], err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			if got := rw.uploads(); len(got) != 1 || got[0] != c.want {
				t.Fatalf("uploaded on close = %q, want one upload of %q", got, c.want)
			}
		})
	}
}

// Read permission is decided on the entry that was copied. Looked up again
// after the file is removed during the copy, the check would fall back to
// the folder's rights, which here are wider than the file's.
func TestReadWriteOpenFileRemovedDuringCopyNeedsRead(t *testing.T) {
	rw := newRWTest(t, PermAll)
	rw.fs.user.Permissions["/buckets/b/x.bin"] = []string{"write"}
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rw.fake.mu.Lock()
		delete(rw.fake.entries, "/buckets/b/x.bin")
		rw.fake.mu.Unlock()
		_, _ = w.Write([]byte("secret"))
	}))
	t.Cleanup(volume.Close)
	rw.fake.mu.Lock()
	rw.fake.volume = volume.Listener.Addr().String()
	rw.fake.entries["/buckets/b/x.bin"] = &filer_pb.Entry{
		Name:       "x.bin",
		Attributes: &filer_pb.FuseAttributes{FileSize: 6, FileMode: 0o644},
		Chunks:     []*filer_pb.FileChunk{fileChunk("3,01", 0, 6)},
	}
	rw.fake.mu.Unlock()

	f, err := rw.client.OpenFile("/b/x.bin", os.O_RDWR)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer f.Close()
	b := make([]byte, 6)
	if n, err := f.ReadAt(b, 0); err == nil || n > 0 {
		t.Fatalf("read of a write-only file removed during the copy = %q (err=%v), want refused", b[:n], err)
	}
}

// Bytes a truncate cut off stay gone when the file grows again: the grown
// range reads as zeros, not as the old content.
func TestTruncateThenGrowReadsZeros(t *testing.T) {
	rw := newRWTest(t, PermAll)
	for _, size := range []int64{2, 6} {
		if err := rw.client.Truncate("/b/rw.txt", size); err != nil {
			t.Fatalf("truncate to %d: %v", size, err)
		}
		// the fake filer records an update without storing it
		rw.fake.mu.Lock()
		rw.fake.entries["/buckets/b/rw.txt"] = rw.fake.lastUpdate.Entry
		rw.fake.mu.Unlock()
	}
	f, err := rw.client.Open("/b/rw.txt")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer f.Close()
	got, err := io.ReadAll(f)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if want := "ab\x00\x00\x00\x00"; string(got) != want {
		t.Fatalf("read %q, want %q", got, want)
	}
}

// A cached remote-backed file cut by a truncate reads as zeros, also once it
// grows again: with its local copy gone it looks remote-only, and opening it
// must not fetch the object the truncate replaced.
func TestTruncatedRemoteFileReadsZeros(t *testing.T) {
	rw := newRWTest(t, PermAll)
	rw.fake.mu.Lock()
	rw.fake.entries["/buckets/b/rw.txt"].RemoteEntry = &filer_pb.RemoteEntry{RemoteSize: 6}
	rw.fake.mu.Unlock()
	for _, size := range []int64{0, 3} {
		if err := rw.client.Truncate("/b/rw.txt", size); err != nil {
			t.Fatalf("truncate to %d: %v", size, err)
		}
		rw.fake.mu.Lock()
		rw.fake.entries["/buckets/b/rw.txt"] = rw.fake.lastUpdate.Entry
		rw.fake.mu.Unlock()
		f, err := rw.client.Open("/b/rw.txt")
		if err != nil {
			t.Fatalf("open at %d bytes: %v", size, err)
		}
		got, err := io.ReadAll(f)
		_ = f.Close()
		if err != nil || string(got) != strings.Repeat("\x00", int(size)) {
			t.Fatalf("read %q (err=%v), want %d zeros", got, err, size)
		}
	}
}

// A write open without truncate of a cached remote-backed file cut by a
// truncate starts from what the truncate left, not from the remote object.
func TestTruncatedRemoteFileTakesWrites(t *testing.T) {
	for _, size := range []int64{0, 3} {
		rw := newRWTest(t, PermAll)
		rw.fake.mu.Lock()
		rw.fake.entries["/buckets/b/rw.txt"].RemoteEntry = &filer_pb.RemoteEntry{RemoteSize: 6}
		rw.fake.mu.Unlock()
		for _, cut := range []int64{0, size} {
			if err := rw.client.Truncate("/b/rw.txt", cut); err != nil {
				t.Fatalf("truncate to %d: %v", cut, err)
			}
			rw.fake.mu.Lock()
			rw.fake.entries["/buckets/b/rw.txt"] = rw.fake.lastUpdate.Entry
			rw.fake.mu.Unlock()
		}
		f, err := rw.client.OpenFile("/b/rw.txt", os.O_RDWR)
		if err != nil {
			t.Fatalf("open at %d bytes: %v", size, err)
		}
		if _, err := f.WriteAt([]byte("z"), size); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		r, err := rw.client.Open("/b/rw.txt")
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		got, err := io.ReadAll(r)
		_ = r.Close()
		if want := strings.Repeat("\x00", int(size)) + "z"; err != nil || string(got) != want {
			t.Fatalf("read %q (err=%v), want %q", got, err, want)
		}
	}
}

// A stat of a file with an upload buffering on it, by handle or by path,
// reports what the handle holds, not the stored entry.
func TestStatReportsBufferingUpload(t *testing.T) {
	rw := newRWTest(t, PermAll)
	f, err := rw.client.OpenFile("/b/rw.txt", os.O_WRONLY)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	check := func(step string, size int64, mode os.FileMode) {
		t.Helper()
		byHandle, err := f.Stat()
		if err != nil {
			t.Fatalf("%s: fstat: %v", step, err)
		}
		byPath, err := rw.client.Stat("/b/rw.txt")
		if err != nil {
			t.Fatalf("%s: stat: %v", step, err)
		}
		for _, fi := range []os.FileInfo{byHandle, byPath} {
			if fi.Size() != size || fi.Mode().Perm() != mode {
				t.Fatalf("%s: size %d mode %v, want %d %v", step, fi.Size(), fi.Mode().Perm(), size, mode)
			}
		}
	}
	check("open", 6, 0o644)
	if _, err := f.WriteAt([]byte("XYZ"), 8); err != nil {
		t.Fatalf("write past the end: %v", err)
	}
	check("write past the end", 11, 0o644)
	if err := f.Truncate(4); err != nil {
		t.Fatalf("ftruncate: %v", err)
	}
	if err := f.Chmod(0o600); err != nil {
		t.Fatalf("fchmod: %v", err)
	}
	check("ftruncate and fchmod", 4, 0o600)
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if got := rw.uploads(); len(got) != 1 || got[0] != "abcd" {
		t.Fatalf("uploaded on close = %q, want one upload of %q", got, "abcd")
	}
}

// A handle that changed nothing is not uploaded on close, so it must not hide
// what another handle stored on the path meanwhile.
func TestStatIgnoresUnchangedUpload(t *testing.T) {
	rw := newRWTest(t, PermAll)
	idle, err := rw.client.OpenFile("/b/rw.txt", os.O_WRONLY)
	if err != nil {
		t.Fatalf("open idle handle: %v", err)
	}
	other, err := rw.client.OpenFile("/b/rw.txt", os.O_WRONLY)
	if err != nil {
		t.Fatalf("open writing handle: %v", err)
	}
	if _, err := other.WriteAt([]byte("ghijk"), 6); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := other.Close(); err != nil {
		t.Fatalf("close writing handle: %v", err)
	}
	for _, stat := range []func() (os.FileInfo, error){idle.Stat, func() (os.FileInfo, error) { return rw.client.Stat("/b/rw.txt") }} {
		fi, err := stat()
		if err != nil {
			t.Fatalf("stat: %v", err)
		}
		if fi.Size() != 11 {
			t.Fatalf("size %d, want the stored 11", fi.Size())
		}
	}
	if err := idle.Close(); err != nil {
		t.Fatalf("close idle handle: %v", err)
	}
	if got := rw.uploads(); len(got) != 1 || got[0] != "abcdefghijk" {
		t.Fatalf("uploaded = %q, want one upload of %q", got, "abcdefghijk")
	}
}

// An entry stored without a mode is uploaded with the default one, so a stat
// of its buffering upload reports that.
func TestStatReportsUploadDefaultMode(t *testing.T) {
	rw := newRWTest(t, PermAll)
	rw.fake.mu.Lock()
	rw.fake.entries["/buckets/b/empty.txt"].Attributes.FileMode = 0
	rw.fake.mu.Unlock()
	f, err := rw.client.OpenFile("/b/empty.txt", os.O_WRONLY)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := f.Write([]byte("hi")); err != nil {
		t.Fatalf("write: %v", err)
	}
	fi, err := f.Stat()
	if err != nil {
		t.Fatalf("fstat: %v", err)
	}
	if fi.Size() != 2 || fi.Mode().Perm() != 0o644 {
		t.Fatalf("size %d mode %v, want 2 %v", fi.Size(), fi.Mode().Perm(), os.FileMode(0o644))
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

// A new file is stored on close. Until then stat of its handle or path must
// find it: sshfs sends OPEN and LSTAT together when it creates a file.
func TestStatNewUpload(t *testing.T) {
	rw := newRWTest(t, PermAll)
	f, err := rw.client.OpenFile("/b/new.txt", os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	for size, write := range []string{"", "a"} {
		if _, err := f.Write([]byte(write)); err != nil {
			t.Fatalf("write: %v", err)
		}
		for name, stat := range map[string]func() (os.FileInfo, error){
			"fstat": f.Stat,
			"stat":  func() (os.FileInfo, error) { return rw.client.Stat("/b/new.txt") },
			"lstat": func() (os.FileInfo, error) { return rw.client.Lstat("/b/new.txt") },
		} {
			if info, err := stat(); err != nil {
				t.Errorf("%s with %d bytes written: %v", name, size, err)
			} else if info.Size() != int64(size) || info.Mode() != 0o644 {
				t.Errorf("%s = %d bytes, mode %v, want %d bytes, mode 0644", name, info.Size(), info.Mode(), size)
			}
		}
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

// Another channel of the connection stats the path, finds nothing stored, and
// the upload closes before it is asked.
func TestStatNewUploadClosedMeanwhile(t *testing.T) {
	rw := newRWTest(t, PermAll)
	other := newTestClient(t, rw.fs)
	f, err := rw.client.OpenFile("/b/new.txt", os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := f.Write([]byte("abc")); err != nil {
		t.Fatalf("write: %v", err)
	}
	upload, closed, lookups := rw.fs.openUpload("/buckets/b/new.txt"), make(chan error, 1), 0
	rw.fake.afterLookup = func(key string) {
		if key != "/buckets/b/new.txt" {
			return
		}
		if lookups++; lookups == 1 {
			go func() { closed <- f.Close() }()
			for upload.mu.TryLock() { // until Close holds it
				upload.mu.Unlock()
				runtime.Gosched()
			}
		}
	}

	info, err := other.Lstat("/b/new.txt")
	if err != nil || info.Size() != 3 || info.Mode() != 0o644 {
		t.Errorf("lstat = %v, %v, want 3 bytes, mode 0644", info, err)
	}
	if err := <-closed; err != nil {
		t.Errorf("close: %v", err)
	}
}

// The file appears between the open's lookups, so the open copies it, and is
// then removed. Close skips the unchanged copy, so stat finds no file.
func TestStatNewUploadOfRemovedCopy(t *testing.T) {
	rw := newRWTest(t, PermAll)
	lookups := 0
	rw.fake.afterLookup = func(key string) {
		// the permission check, then the writable check; the copy finds it
		if key == "/buckets/b/new.txt" {
			if lookups++; lookups == 2 {
				rw.fake.entries[key] = &filer_pb.Entry{Name: "new.txt", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644}}
			}
		}
	}
	f, err := rw.client.OpenFile("/b/new.txt", os.O_WRONLY|os.O_CREATE)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	rw.fake.mu.Lock()
	rw.fake.afterLookup = nil
	delete(rw.fake.entries, "/buckets/b/new.txt")
	rw.fake.mu.Unlock()

	if info, err := rw.client.Lstat("/b/new.txt"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("lstat = %v, %v, want not exist", info, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

// A stat of a new upload goes by the file's own permissions, as it does once
// the file is stored, also when the upload closes during the stat.
func TestStatNewUploadChecksFilePermission(t *testing.T) {
	for _, closeMeanwhile := range []bool{false, true} {
		rw := newRWTest(t, PermAll)
		rw.fs.user.Permissions["/buckets/b/new.txt"] = []string{PermWrite}
		f, err := rw.client.OpenFile("/b/new.txt", os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		if _, err := f.Write([]byte("abc")); err != nil {
			t.Fatalf("write: %v", err)
		}
		closed := make(chan error, 1)
		if closeMeanwhile {
			upload, lookups := rw.fs.openUpload("/buckets/b/new.txt"), 0
			rw.fake.afterLookup = func(key string) {
				if key != "/buckets/b/new.txt" {
					return
				}
				if lookups++; lookups == 1 {
					go func() { closed <- f.Close() }()
					for upload.mu.TryLock() {
						upload.mu.Unlock()
						runtime.Gosched()
					}
				}
			}
		}
		other := newTestClient(t, rw.fs)
		if info, err := other.Lstat("/b/new.txt"); !errors.Is(err, os.ErrPermission) {
			t.Errorf("close meanwhile %v: lstat = %v, %v, want permission denied", closeMeanwhile, info, err)
		}
		if !closeMeanwhile {
			closed <- f.Close()
		}
		if err := <-closed; err != nil {
			t.Errorf("close: %v", err)
		}
	}
}

// The parent may be written but not listed, the new file may be listed: a
// stat of the open upload is allowed, as it is once the file is stored.
func TestStatNewUploadListableInUnlistableParent(t *testing.T) {
	rw := newRWTest(t, PermWrite)
	rw.fs.user.Permissions["/buckets/b/new.txt"] = []string{PermList, PermWrite}
	f, err := rw.client.OpenFile("/b/new.txt", os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if info, err := rw.client.Lstat("/b/new.txt"); err != nil {
		t.Errorf("lstat of the open upload: %v", err)
	} else if info.Size() != 0 || info.Mode() != 0o644 {
		t.Errorf("lstat = %d bytes, mode %v, want 0 bytes, mode 0644", info.Size(), info.Mode())
	}
	if _, err := rw.client.Lstat("/b/other.txt"); !errors.Is(err, os.ErrPermission) {
		t.Errorf("lstat of a missing file in an unlistable folder = %v, want permission denied", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}
