package sftpd

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/sftpd/user"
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
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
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
	srv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(srv, filer)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	_, port, _ := net.SplitHostPort(lis.Addr().String())
	return &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/home/alice",
			Permissions: map[string][]string{
				"/home/alice":      {"readwrite"},
				"/home/alice/drop": {"write"},
			},
		},
	}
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
		"df ../../":               "a path outside the home",
		"df -k /missing":          "a missing path",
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
		"/home/big.bin": chunkedEntry(10, fileChunk("3,01", 0, 10)),
	})
	fs.user.Permissions = map[string][]string{"/": {"read"}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := fs.fileHash(ctx, "sha1", "/home/big.bin"); !errors.Is(err, context.Canceled) {
		t.Fatalf("hash with a canceled context: err = %v, want context.Canceled", err)
	}
}
