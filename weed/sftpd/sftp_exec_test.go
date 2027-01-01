package sftpd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/pkg/sftp"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/security/user"
	"golang.org/x/crypto/ssh"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type execTestFiler struct {
	permissionTestFiler
}

func (f *execTestFiler) Statistics(context.Context, *filer_pb.StatisticsRequest) (*filer_pb.StatisticsResponse, error) {
	return &filer_pb.StatisticsResponse{TotalSize: 4 << 30, UsedSize: 1 << 30}, nil
}

func newExecTestServer(t *testing.T) *SftpServer {
	t.Helper()
	attr := func(mode uint32) *filer_pb.FuseAttributes {
		return &filer_pb.FuseAttributes{Uid: 1000, FileMode: mode}
	}
	filer := &execTestFiler{permissionTestFiler{entries: map[string]*filer_pb.Entry{
		"/":                 {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0755}},
		"/home":             {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0755}},
		"/home/alice":       {IsDirectory: true, Attributes: attr(0755)},
		"/home/alice/dir":   {IsDirectory: true, Attributes: attr(0755)},
		"/home/alice/a b":   {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644, FileSize: 5}, Content: []byte("hello")},
		"/home/alice/a ":    {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644, FileSize: 1}, Content: []byte("x")},
		"/home/alice/sum":   {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644, FileSize: 3, Md5: []byte{0xab, 0xcd}}},
		"/home/alice/drop":  {Attributes: attr(0644), Content: []byte("x")},
		"/home/bob":         {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1001, FileMode: 0755}},
		"/home/bob/private": {Attributes: &filer_pb.FuseAttributes{Uid: 1001, FileMode: 0644}, Content: []byte("x")},
	}}}
	fs := &SftpServer{
		filerAddr:      serveGrpc(t, filer),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/home/alice",
			Permissions: map[string][]string{
				"/home/alice":      {"readwrite"},
				"/home/alice/drop": {"write"},
			},
		},
	}
	fs.downloads = newDownloads(&SFTPServiceOptions{Filer: fs.filerAddr, GrpcDialOption: fs.grpcDialOption})
	return fs
}

func TestExecCommands(t *testing.T) {
	fs := newExecTestServer(t)
	for _, tc := range []struct {
		command, want string
	}{
		{"echo ${ShellId}%ComSpec%", "${ShellId}%ComSpec%\n"},
		{"md5sum", "d41d8cd98f00b204e9800998ecf8427e  -\n"},
		{"sha1sum", "da39a3ee5e6b4b0d3255bfef95601890afd80709  -\n"},
		{`md5sum /a\ b`, "5d41402abc4b2a76b9719d911017c592  /a b\n"},
		{`sha1sum a\ b`, "aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d  a b\n"},
		{"md5sum /sum", "abcd  /sum\n"},
		{"md5sum a\\ \n", "9dd4e461268c8034f5c8564e155c67a6  a \n"},
		{"md5sum a\\  ", "9dd4e461268c8034f5c8564e155c67a6  a \n"},
		{"df -k ../..", "Filesystem     1K-blocks      Used Available Use% Mounted on\nseaweedfs 4194304 1048576 3145728 25% /\n"}, // stays in the home, as over SFTP
		{"df -k dir", "Filesystem     1K-blocks      Used Available Use% Mounted on\nseaweedfs 4194304 1048576 3145728 25% /\n"},
		{"df -k /", "Filesystem     1K-blocks      Used Available Use% Mounted on\nseaweedfs 4194304 1048576 3145728 25% /\n"},
	} {
		var out bytes.Buffer
		if err := fs.execCommand(context.Background(), &out, tc.command); err != nil {
			t.Errorf("%s: %v", tc.command, err)
			continue
		}
		if out.String() != tc.want {
			t.Errorf("%s = %q, want %q", tc.command, out.String(), tc.want)
		}
	}
}

func TestExecCommandsRefused(t *testing.T) {
	fs := newExecTestServer(t)
	for command, why := range map[string]string{
		"md5sum /drop":            "a file without read permission",
		"md5sum ../bob/private":   "a path outside the home",
		"sha1sum /dir":            "a directory",
		"md5sum /missing":         "a missing file",
		"cat /a\\ b":              "an unsupported command",
		"md5sum /a\\ b; rm -rf /": "a path that does not exist (no shell)",
		"df -k /missing":          "a missing path",
		"df -kdir":                "an option glued to a path",
	} {
		var out bytes.Buffer
		if err := fs.execCommand(context.Background(), &out, command); err == nil {
			t.Errorf("%q succeeded on %s: %q", command, why, out.String())
		} else if strings.Contains(out.String(), "  ") {
			t.Errorf("%q printed a hash on %s", command, why)
		}
	}
}

// A file's holes and unstored tail are zeros, and they count toward its hash.
func TestFileHashIncludesSparseGaps(t *testing.T) {
	chunkA := []byte("AAAAAAAAAA")
	chunkB := []byte("BBBBBBBBBB")
	objects := map[string][]byte{"3,01": chunkA, "3,02": chunkB}
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, ok := objects[r.URL.Path[1:]]
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		_, _ = w.Write(data)
	}))
	t.Cleanup(volume.Close)

	fs := newCopyTestServer(t, volume.Listener.Addr().String(), map[string]*filer_pb.Entry{
		"/home/sparse.bin": chunkedEntry(120, fileChunk("3,01", 0, 10), fileChunk("3,02", 90, 10)),
		"/home/holes.bin":  chunkedEntry(10),
	})
	fs.user.Permissions = map[string][]string{"/": {"read"}}
	// a relative operand is relative to the user's home, here "/"
	var out bytes.Buffer
	if err := fs.execCommand(context.Background(), &out, "sha1sum home/holes.bin"); err != nil || !strings.HasPrefix(out.String(), "9694c4ebd673a5e2fd26e4b2e64f92e914ebd95f  ") {
		t.Errorf("relative sha1sum = %q, %v", out.String(), err)
	}
	if err := fs.execCommand(context.Background(), &out, "df -k missing"); err == nil {
		t.Error("df of a missing relative path succeeded")
	}
	sparse := append(append(append(append([]byte{}, chunkA...), make([]byte, 80)...), chunkB...), make([]byte, 20)...)
	for path, content := range map[string][]byte{"/home/sparse.bin": sparse, "/home/holes.bin": make([]byte, 10)} {
		md5Want, sha1Want := md5.Sum(content), sha1.Sum(content)
		for kind, want := range map[string]string{"md5": hex.EncodeToString(md5Want[:]), "sha1": hex.EncodeToString(sha1Want[:])} {
			got, err := fs.fileHash(context.Background(), kind, path)
			if err != nil {
				t.Fatalf("%s %s: %v", kind, path, err)
			}
			if got != want {
				t.Errorf("%s %s = %s, want %s", kind, path, got, want)
			}
		}
	}
}

// Once the connection is gone, a hash stops instead of reading on.
func TestFileHashStopsWhenCanceled(t *testing.T) {
	fs := newCopyTestServer(t, "127.0.0.1:1", map[string]*filer_pb.Entry{
		"/home/big.bin":   chunkedEntry(10, fileChunk("3,01", 0, 10)),
		"/home/holes.bin": chunkedEntry(1 << 40),
	})
	fs.user.Permissions = map[string][]string{"/": {"read"}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, p := range []string{"/home/big.bin", "/home/holes.bin"} {
		if _, err := fs.fileHash(ctx, "sha1", p); !errors.Is(err, context.Canceled) {
			t.Fatalf("hash of %s with a canceled context: err = %v, want context.Canceled", p, err)
		}
	}
}

// One user's hashes read content one at a time however many channels they
// open, so a file grown far past its data keeps at most one CPU busy. A wait
// ends with its channel, and another user's hash does not wait.
func TestFileHashTakesTurnsPerUser(t *testing.T) {
	fs := newCopyTestServer(t, "127.0.0.1:1", map[string]*filer_pb.Entry{
		"/home/holes.bin": chunkedEntry(1 << 40),
		"/home/small.bin": chunkedEntry(10),
	})
	fs.user.Permissions = map[string][]string{"/": {"read"}}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	hugeDone := make(chan error, 1)
	go func() {
		_, err := fs.fileHash(ctx, "sha1", "/home/holes.bin")
		hugeDone <- err
	}()

	held := func() bool {
		v, ok := fs.downloads.hashing.Load("alice")
		if !ok {
			return false
		}
		turn := v.(*semaphore.Weighted)
		if turn.TryAcquire(1) {
			turn.Release(1)
			return false
		}
		return true
	}
	for deadline := time.Now().Add(10 * time.Second); !held(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the hash of the grown file never took the user's turn")
		}
	}
	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := fs.fileHash(short, "md5", "/home/small.bin"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a second hash by the same user: err = %v, want it to wait until its deadline", err)
	}

	bob := &SftpServer{
		filerAddr:      fs.filerAddr,
		grpcDialOption: fs.grpcDialOption,
		user:           &user.User{Username: "bob", Uid: 1001, HomeDir: "/", Permissions: map[string][]string{"/": {"read"}}},
		downloads:      fs.downloads,
	}
	zeros := sha1.Sum(make([]byte, 10))
	if sum, err := bob.fileHash(context.Background(), "sha1", "/home/small.bin"); err != nil || sum != hex.EncodeToString(zeros[:]) {
		t.Fatalf("another user's hash = %s, %v", sum, err)
	}

	stop()
	if err := <-hugeDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("hash of the grown file: err = %v, want context.Canceled", err)
	}
	if sum, err := fs.fileHash(context.Background(), "sha1", "/home/small.bin"); err != nil || sum != hex.EncodeToString(zeros[:]) {
		t.Fatalf("hash after the turn was released = %s, %v", sum, err)
	}
}

// A stored size past the largest file offset fails the hash instead of
// crashing it or reporting the digest of empty input.
func TestFileHashOutOfRangeSize(t *testing.T) {
	fs := newCopyTestServer(t, "127.0.0.1:1", map[string]*filer_pb.Entry{
		"/home/huge.txt":  {Name: "huge.txt", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileSize: 1 << 63, Md5: []byte{0xab}}},
		"/home/empty.txt": {Name: "empty.txt", Attributes: &filer_pb.FuseAttributes{}},
	})
	fs.user.Permissions = map[string][]string{"/": {"read"}}
	for _, kind := range []string{"md5", "sha1"} {
		if sum, err := fs.fileHash(context.Background(), kind, "/home/huge.txt"); err == nil {
			t.Fatalf("%s of an out-of-range size = %s, want an error", kind, sum)
		}
	}
	empty := sha1.Sum(nil)
	if sum, err := fs.fileHash(context.Background(), "sha1", "/home/empty.txt"); err != nil || sum != hex.EncodeToString(empty[:]) {
		t.Fatalf("hash of an empty file = %s, %v", sum, err)
	}
}

// A size change through SFTP drops the stored MD5, which md5sum would report,
// and the S3 ETag S3 reports ahead of it; other attribute changes keep them.
func TestSetstatSizeClearsMd5(t *testing.T) {
	sum := []byte{0xab, 0xcd}
	fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/b": {Name: "b", IsDirectory: true},
		"/buckets/b/f": {Name: "f", Attributes: &filer_pb.FuseAttributes{FileSize: 1, Md5: sum},
			Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("abcd")}},
	})
	for _, size := range []uint64{1, 2} {
		keep := size == 1
		if err := fs.setFileStat("/buckets/b/f", sftp.FileAttrFlags{Size: true}, &sftp.FileStat{Size: size}); err != nil {
			t.Fatalf("setstat size %d: %v", size, err)
		}
		got := fake.lastUpdate.Entry.Attributes
		etag := string(fake.lastUpdate.Entry.Extended[s3_constants.ExtETagKey]) == "abcd"
		if got.FileSize != size || (len(got.Md5) > 0) != keep || etag != keep {
			t.Errorf("setstat size %d: FileSize=%d Md5=%x S3 ETag kept=%v, want both kept=%v", size, got.FileSize, got.Md5, etag, keep)
		}
	}
}

// A size change is a content change: it moves mtime, as truncate(2) does, so
// a remote sync that compares mtimes uploads it.
func TestSetstatSizeMovesMtime(t *testing.T) {
	fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/b":   {Name: "b", IsDirectory: true},
		"/buckets/b/f": {Name: "f", Attributes: &filer_pb.FuseAttributes{FileSize: 6, Mtime: 1}},
	})
	if err := fs.setFileStat("/buckets/b/f", sftp.FileAttrFlags{Size: true}, &sftp.FileStat{}); err != nil {
		t.Fatalf("setstat size 0: %v", err)
	}
	if got := fake.lastUpdate.Entry.Attributes.Mtime; got <= 1 {
		t.Errorf("setstat size 0 kept mtime %d", got)
	}
}

// The upload's own size-only update after the client's saved attributes
// keeps the mtime the client set.
func TestApplyFileStatSizeKeepsMtime(t *testing.T) {
	entry := &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{FileSize: 6, Mtime: 5}}
	applyFileStat(entry, sftp.FileAttrFlags{Size: true}, &sftp.FileStat{Size: 9})
	if entry.Attributes.FileSize != 9 || entry.Attributes.Mtime != 5 {
		t.Errorf("size-only update: FileSize=%d Mtime=%d, want 9 and 5", entry.Attributes.FileSize, entry.Attributes.Mtime)
	}
}

func TestSetstatRejectsOutOfRangeSize(t *testing.T) {
	fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/b":   {Name: "b", IsDirectory: true},
		"/buckets/b/f": {Name: "f", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileSize: 1}},
	})
	if err := fs.setFileStat("/buckets/b/f", sftp.FileAttrFlags{Size: true}, &sftp.FileStat{Size: 1 << 63}); err == nil {
		t.Fatal("setstat of a size past the largest file offset succeeded")
	}
	if fake.lastUpdate != nil {
		t.Fatalf("stored %v", fake.lastUpdate.Entry)
	}
}

func openTestSession(t *testing.T, fs *SftpServer) ssh.Channel {
	t.Helper()
	channel, requests, err := dialTestServer(t, fs).OpenChannel("session", nil)
	if err != nil {
		t.Fatal(err)
	}
	go ssh.DiscardRequests(requests)
	return channel
}

func dialTestServer(t *testing.T, fs *SftpServer) *ssh.Client {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(key)
	if err != nil {
		t.Fatal(err)
	}
	config := &ssh.ServerConfig{NoClientAuth: true}
	config.AddHostKey(signer)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	go func() {
		serverSide, err := lis.Accept()
		if err != nil {
			return
		}
		_, chans, reqs, err := ssh.NewServerConn(serverSide, config)
		if err != nil {
			return
		}
		go ssh.DiscardRequests(reqs)
		for newChannel := range chans {
			(&SFTPService{}).handleChannel(context.Background(), newChannel, fs)
		}
	}()
	client, err := ssh.Dial("tcp", lis.Addr().String(), &ssh.ClientConfig{
		User: "alice", HostKeyCallback: ssh.InsecureIgnoreHostKey(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// A subsystem request has to name the sftp subsystem.
func TestSubsystemRequestNeedsSftpName(t *testing.T) {
	channel := openTestSession(t, newExecTestServer(t))
	for _, payload := range [][]byte{nil, {0, 0}, ssh.Marshal(subsystemRequest{Name: "shell"})} {
		if ok, err := channel.SendRequest("subsystem", true, payload); ok || err != nil {
			t.Fatalf("subsystem %q: ok = %v, err = %v; want refused", payload, ok, err)
		}
	}
}

// A channel runs one exec or subsystem, so an sftp subsystem asked for while
// an exec runs is refused.
func TestChannelRefusesSecondStartup(t *testing.T) {
	fs := newCopyTestServer(t, "127.0.0.1:1", map[string]*filer_pb.Entry{
		"/home/holes.bin": chunkedEntry(1 << 40),
	})
	fs.user.Permissions = map[string][]string{"/": {"read"}}
	channel := openTestSession(t, fs)
	if ok, err := channel.SendRequest("exec", true, ssh.Marshal(execRequest{Command: "sha1sum /home/holes.bin"})); !ok || err != nil {
		t.Fatalf("exec: ok = %v, err = %v", ok, err)
	}
	if ok, err := channel.SendRequest("subsystem", true, ssh.Marshal(subsystemRequest{Name: "sftp"})); ok || err != nil {
		t.Fatalf("sftp subsystem during an exec: ok = %v, err = %v; want refused", ok, err)
	}
	_ = channel.Close()
}

// A setstat that shrinks a file cuts its inline content and chunks, as the
// mount's setattr does: lowering only the size kept the cut bytes for every
// other reader and for a later grow. A grow leaves the stored chunks alone.
func TestSetstatShrinkCutsContent(t *testing.T) {
	chunk := func(key uint64, offset int64, size uint64) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: key, Cookie: 1}, Offset: offset, Size: size}
	}
	spans := func(chunks []*filer_pb.FileChunk) (s [][2]int64) {
		for _, c := range chunks {
			s = append(s, [2]int64{c.Offset, int64(c.Size)})
		}
		return s
	}
	for _, c := range []struct {
		name        string
		entry       *filer_pb.Entry
		size        uint64
		wantContent string
		wantChunks  [][2]int64
	}{
		{name: "inline shrink", entry: &filer_pb.Entry{Content: []byte("0123456789"), Attributes: &filer_pb.FuseAttributes{FileSize: 10}}, size: 4, wantContent: "0123"},
		{name: "inline to zero", entry: &filer_pb.Entry{Content: []byte("0123456789"), Attributes: &filer_pb.FuseAttributes{FileSize: 10}}, size: 0},
		{name: "content past the recorded size is data", entry: &filer_pb.Entry{Content: []byte("0123456789"), Attributes: &filer_pb.FuseAttributes{FileSize: 4}}, size: 8, wantContent: "01234567"},
		{name: "inline grow", entry: &filer_pb.Entry{Content: []byte("abc"), Attributes: &filer_pb.FuseAttributes{FileSize: 3}}, size: 6, wantContent: "abc"},
		{name: "huge stored size", entry: &filer_pb.Entry{Content: []byte("abc"), Attributes: &filer_pb.FuseAttributes{FileSize: 1 << 63}}, size: 1, wantContent: "a"},
		{name: "chunks shrink", entry: &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{chunk(1, 0, 4), chunk(2, 4, 4), chunk(3, 8, 2)}, Attributes: &filer_pb.FuseAttributes{FileSize: 10}}, size: 6, wantChunks: [][2]int64{{0, 4}, {4, 2}}},
		{name: "chunks to zero", entry: &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{chunk(1, 0, 4)}, Attributes: &filer_pb.FuseAttributes{FileSize: 4}}, size: 0},
		{name: "chunks grow", entry: &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{chunk(1, 0, 4)}, Attributes: &filer_pb.FuseAttributes{FileSize: 4}}, size: 1 << 40, wantChunks: [][2]int64{{0, 4}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.entry.Name = "f"
			fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
				"/buckets/b":   {Name: "b", IsDirectory: true},
				"/buckets/b/f": c.entry,
			})
			if err := fs.setFileStat("/buckets/b/f", sftp.FileAttrFlags{Size: true}, &sftp.FileStat{Size: c.size}); err != nil {
				t.Fatalf("setstat size %d: %v", c.size, err)
			}
			got := fake.lastUpdate.Entry
			if got.Attributes.FileSize != c.size || string(got.Content) != c.wantContent || !reflect.DeepEqual(spans(got.Chunks), c.wantChunks) {
				t.Errorf("stored size %d, content %q, chunks %v; want %d, %q, %v", got.Attributes.FileSize, got.Content, spans(got.Chunks), c.size, c.wantContent, c.wantChunks)
			}
			if got.Attributes.Mtime == 0 {
				t.Error("a size change kept the old mtime")
			}
		})
	}

	// inline content is cut even when the recorded size stays, and an entry
	// whose only data was inline loses its encryption headers
	fs0, fake0 := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/b":   {Name: "b", IsDirectory: true},
		"/buckets/b/f": {Name: "f", Content: []byte("abc"), Attributes: &filer_pb.FuseAttributes{Md5: []byte{1}}, Extended: map[string][]byte{s3_constants.AmzServerSideEncryption: []byte("AES256")}},
	})
	if err := fs0.setFileStat("/buckets/b/f", sftp.FileAttrFlags{Size: true}, &sftp.FileStat{Size: 0}); err != nil {
		t.Fatal(err)
	}
	if got := fake0.lastUpdate.Entry; got.Content != nil || got.Attributes.Md5 != nil || got.Attributes.Mtime == 0 || len(got.Extended) != 0 {
		t.Errorf("content %q md5 %x mtime %d extended %q, want all cleared and a new mtime", got.Content, got.Attributes.Md5, got.Attributes.Mtime, got.Extended)
	}

	// a size on a directory changes only its recorded size, as before
	fsd, faked := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/b":   {Name: "b", IsDirectory: true},
		"/buckets/b/d": {Name: "d", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 5, FileMode: uint32(os.ModeDir | 0o755)}},
	})
	if err := fsd.setFileStat("/buckets/b/d", sftp.FileAttrFlags{Size: true}, &sftp.FileStat{Size: 4096}); err != nil {
		t.Fatal(err)
	}
	if got := faked.lastUpdate.Entry.Attributes; got.Mtime != 5 {
		t.Errorf("directory mtime %d, want 5 kept", got.Mtime)
	}

	// times the client sends with the size win
	fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/b":   {Name: "b", IsDirectory: true},
		"/buckets/b/f": {Name: "f", Content: []byte("0123"), Attributes: &filer_pb.FuseAttributes{FileSize: 4}},
	})
	if err := fs.setFileStat("/buckets/b/f", sftp.FileAttrFlags{Size: true, Acmodtime: true}, &sftp.FileStat{Size: 2, Mtime: 1234}); err != nil {
		t.Fatal(err)
	}
	if got := fake.lastUpdate.Entry.Attributes; got.Mtime != 1234 || got.Ctime == 0 {
		t.Errorf("mtime %d ctime %d, want the client's 1234 and a new ctime", got.Mtime, got.Ctime)
	}

	// chunks past the recorded size are data to every other reader: cutting
	// them changes the file even though the recorded size stays
	fs, fake = newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/b":   {Name: "b", IsDirectory: true},
		"/buckets/b/f": {Name: "f", Chunks: []*filer_pb.FileChunk{chunk(1, 0, 8)}, Attributes: &filer_pb.FuseAttributes{FileSize: 4, Md5: []byte{1}}},
	})
	if err := fs.setFileStat("/buckets/b/f", sftp.FileAttrFlags{Size: true}, &sftp.FileStat{Size: 4}); err != nil {
		t.Fatal(err)
	}
	if got := fake.lastUpdate.Entry; !reflect.DeepEqual(spans(got.Chunks), [][2]int64{{0, 4}}) || got.Attributes.Md5 != nil || got.Attributes.Mtime == 0 {
		t.Errorf("chunks %v md5 %x mtime %d, want the chunk cut, the md5 dropped and a new mtime", spans(got.Chunks), got.Attributes.Md5, got.Attributes.Mtime)
	}
}

// A setstat writes the entry back whole: one that lands over a write stored
// since its read must not drop that write's chunks, but apply to it.
func TestSetstatKeepsAConcurrentWrite(t *testing.T) {
	chunk := func(key uint64, offset int64, size uint64) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: key, Cookie: 1}, Offset: offset, Size: size}
	}
	fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/b":   {Name: "b", IsDirectory: true},
		"/buckets/b/f": {Name: "f", Chunks: []*filer_pb.FileChunk{chunk(1, 0, 4)}, Attributes: &filer_pb.FuseAttributes{FileSize: 4}},
	})
	fake.beforeUpdate = func() {
		fake.beforeUpdate = nil
		fake.entries["/buckets/b/f"] = &filer_pb.Entry{Name: "f", Chunks: []*filer_pb.FileChunk{chunk(1, 0, 4), chunk(2, 4, 4)}, Attributes: &filer_pb.FuseAttributes{FileSize: 8}}
	}
	if err := fs.setFileStat("/buckets/b/f", sftp.FileAttrFlags{Size: true}, &sftp.FileStat{Size: 6}); err != nil {
		t.Fatalf("setstat: %v", err)
	}
	got := fake.lastUpdate.Entry
	if len(got.Chunks) != 2 || got.Chunks[1].GetFid().GetFileKey() != 2 || got.Chunks[1].Size != 2 || got.Attributes.FileSize != 6 {
		t.Fatalf("stored chunks %v size %d, want the concurrent write's chunk cut to 2 bytes and size 6", got.Chunks, got.Attributes.FileSize)
	}
}

// Without permission on a folder the answer is the same for what is in it and
// for what is not.
func TestAnswersWithoutPermission(t *testing.T) {
	folder := func() *filer_pb.Entry {
		return &filer_pb.Entry{IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0755}}
	}
	fs := &SftpServer{
		filerAddr: serveGrpc(t, &execTestFiler{permissionTestFiler{entries: map[string]*filer_pb.Entry{
			"/":                folder(),
			"/t":               folder(),
			"/t/bob":           folder(),
			"/t/bob/name":      {Attributes: &filer_pb.FuseAttributes{}},
			"/t/bob/dir":       folder(),
			"/t/bob/link":      {Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeSymlink | 0777), SymlinkTarget: "/gone"}},
			"/t/alice":         folder(),
			"/t/alice/dir":     folder(),
			"/t/alice/file":    {Attributes: &filer_pb.FuseAttributes{}},
			"/t/alice/dir/one": {Attributes: &filer_pb.FuseAttributes{}},
		}}}),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user:           &user.User{Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/", Permissions: map[string][]string{"/t/alice": {"*"}}},
	}
	fs.downloads = newDownloads(&SFTPServiceOptions{Filer: fs.filerAddr, GrpcDialOption: fs.grpcDialOption})
	run := func(command string) error {
		return fs.execCommand(context.Background(), &bytes.Buffer{}, command)
	}
	cmd := func(method, p string) error { return fs.dispatchCmd(sftp.NewRequest(method, p)) }

	for name, op := range map[string]func(p string) error{
		"rm":     func(p string) error { return cmd("Remove", p) },
		"rmdir":  func(p string) error { return cmd("Rmdir", p) },
		"mkdir":  func(p string) error { return cmd("Mkdir", p) },
		"df":     func(p string) error { return run("df " + p) },
		"md5sum": func(p string) error { return run("md5sum " + p) },
		"write":  func(p string) error { _, err := fs.newFileWriter(sftp.NewRequest("Put", p)); return err },
		"list":   func(p string) error { _, err := fs.listDir(sftp.NewRequest("List", p)); return err },
	} {
		want := op("/t/bob/none")
		var refusal error = sftp.ErrSSHFxPermissionDenied
		if name == "df" {
			refusal = nil // the capacity is the same for every path
		}
		if !errors.Is(want, refusal) {
			t.Errorf("%s of a missing path: %v, want %v", name, want, refusal)
		}
		for _, p := range []string{"/t/bob/name", "/t/bob/dir", "/t/bob/link"} {
			if got := op(p); strings.ReplaceAll(fmt.Sprint(got), p, "P") != strings.ReplaceAll(fmt.Sprint(want), "/t/bob/none", "P") {
				t.Errorf("%s %s: %v, but %v for a missing path", name, p, got, want)
			}
		}
	}

	// with permission the answers stay as they were
	for _, tc := range []struct {
		got  error
		want error
	}{
		{cmd("Remove", "/t/alice/none"), os.ErrNotExist},
		{cmd("Rmdir", "/t/alice/none"), os.ErrNotExist},
		{cmd("Rmdir", "/t/alice/file"), os.ErrNotExist},
		{run("df /t/alice/none"), os.ErrNotExist},
		{run("df /t/alice/dir"), nil},
	} {
		if !errors.Is(tc.got, tc.want) {
			t.Errorf("got %v, want %v", tc.got, tc.want)
		}
	}
	if err := cmd("Remove", "/t/alice/dir"); err == nil || !strings.Contains(err.Error(), "is a directory") {
		t.Errorf("rm of a folder: %v", err)
	}
}
