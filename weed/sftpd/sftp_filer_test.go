package sftpd

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/pkg/sftp"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/security/user"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// TestPutFileEscapesQueryInjection ensures a filename containing "?" cannot be
// reinterpreted by the filer as a query string that injects cp.from/mv.from
// commands, which would let an SFTP user escape their home directory.
func TestPutFileEscapesQueryInjection(t *testing.T) {
	var gotPath, gotRawQuery string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotRawQuery = r.URL.RawQuery
		if _, err := w.Write([]byte(`{}`)); err != nil {
			t.Errorf("write response: %v", err)
		}
	}))
	defer ts.Close()

	fs := &SftpServer{filerAddr: pb.ServerAddress(strings.TrimPrefix(ts.URL, "http://"))}

	malicious := "/home/alice/steal?cp.from=/home/bob/secret.txt"
	if err := fs.putFile(malicious, strings.NewReader("dummy"), nil, 0644, nil); err != nil {
		t.Fatalf("putFile: %v", err)
	}

	if gotRawQuery != "mode=644&refuseObjectLocked=true" {
		t.Errorf("filename leaked into query string: RawQuery=%q", gotRawQuery)
	}
	if gotPath != malicious {
		t.Errorf("path not delivered literally: got %q, want %q", gotPath, malicious)
	}
}

type fakeListFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	names          []string
	failFrom       int // ListEntries fails after sending this many entries, when > 0
	authKey        security.SigningKey
	authResultChan chan bool
}

func (f *fakeListFiler) checkAuth(ctx context.Context) error {
	if len(f.authKey) == 0 {
		return nil
	}
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get("authorization")
	valid := len(values) == 1 && strings.HasPrefix(values[0], security.BearerPrefix) &&
		security.IsFilerAdminToken(f.authKey, security.EncodedJwt(strings.TrimPrefix(values[0], security.BearerPrefix)))
	if f.authResultChan != nil {
		f.authResultChan <- valid
	}
	if !valid {
		return status.Error(codes.Unauthenticated, "missing or invalid filer authorization")
	}
	return nil
}

func (f *fakeListFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream grpc.ServerStreamingServer[filer_pb.ListEntriesResponse]) error {
	if err := f.checkAuth(stream.Context()); err != nil {
		return err
	}
	sent := 0
	for _, name := range f.names {
		if name <= req.StartFromFileName || sent >= int(req.Limit) {
			continue
		}
		if f.failFrom > 0 && sent == f.failFrom {
			return status.Error(codes.Unavailable, "filer went away")
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}}); err != nil {
			return err
		}
		sent++
	}
	return nil
}

func (f *fakeListFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if err := f.checkAuth(ctx); err != nil {
		return nil, err
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, Attributes: &filer_pb.FuseAttributes{}}}, nil
}

func sftpTestSigningKey(t *testing.T) security.SigningKey {
	t.Helper()
	bytes := make([]byte, 32)
	if _, err := rand.Read(bytes); err != nil {
		t.Fatal(err)
	}
	return security.SigningKey(hex.EncodeToString(bytes))
}

// serveGrpc serves filer on a fresh port until the test ends. It then drops the
// cached connection, which a later server on the same port would otherwise get.
func serveGrpc(t *testing.T, filer filer_pb.SeaweedFilerServer) pb.ServerAddress {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(srv, filer)
	go func() { _ = srv.Serve(lis) }()
	address := lis.Addr().String()
	t.Cleanup(func() {
		srv.Stop()
		pb.InvalidateGrpcConnection(address)
	})
	_, port, _ := net.SplitHostPort(address)
	return pb.ServerAddress("127.0.0.1:0." + port)
}

func newListTestServer(t *testing.T, filer *fakeListFiler) *SftpServer {
	t.Helper()
	return &SftpServer{
		filerAddr:      serveGrpc(t, filer),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username: "alice",
			HomeDir:  "/",
			Uid:      1001,
			Gid:      1001,
			// every entry under /d is listable except f00000
			Permissions: map[string][]string{"/d": {"list"}, "/d/f00000": {}},
		},
	}
}

func listNames(t *testing.T, fs *SftpServer) ([]string, error) {
	t.Helper()
	type result struct {
		lister sftp.ListerAt
		err    error
	}
	done := make(chan result, 1)
	go func() {
		lister, err := fs.listAllPages("/d")
		done <- result{lister, err}
	}()
	select {
	case r := <-done:
		if r.err != nil {
			return nil, r.err
		}
		infos := make([]os.FileInfo, 10000)
		n, _ := r.lister.ListAt(infos, 0)
		var names []string
		for _, fi := range infos[:n] {
			names = append(names, fi.Name())
		}
		return names, nil
	case <-time.After(10 * time.Second):
		t.Fatal("listing did not return")
		return nil, nil
	}
}

func fileNames(n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("f%05d", i)
	}
	return names
}

func TestListAllPagesReturnsStreamError(t *testing.T) {
	fs := newListTestServer(t, &fakeListFiler{names: fileNames(10), failFrom: 3})
	_, err := listNames(t, fs)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected the stream error, got %v", err)
	}
}

func TestListAllPagesContinuesPastHiddenEntries(t *testing.T) {
	fs := newListTestServer(t, &fakeListFiler{names: fileNames(defaultListLimit + 500)})
	names, err := listNames(t, fs)
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != defaultListLimit+499 {
		t.Fatalf("expected %d entries, got %d", defaultListLimit+499, len(names))
	}
	if names[0] != "f00001" || names[len(names)-1] != fmt.Sprintf("f%05d", defaultListLimit+499) {
		t.Fatalf("unexpected first/last entries %q, %q", names[0], names[len(names)-1])
	}
}

func TestListAllPagesContinuesPastFullyHiddenPage(t *testing.T) {
	const tail = 10
	fs := newListTestServer(t, &fakeListFiler{names: fileNames(defaultListLimit + tail)})
	// The whole first page is hidden from the user; only the tail is listable.
	for i := 0; i < defaultListLimit; i++ {
		fs.user.Permissions[fmt.Sprintf("/d/f%05d", i)] = []string{}
	}
	names, err := listNames(t, fs)
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != tail {
		t.Fatalf("expected the %d entries after the hidden page, got %d", tail, len(names))
	}
	if names[0] != fmt.Sprintf("f%05d", defaultListLimit) {
		t.Fatalf("unexpected first entry %q", names[0])
	}
}

func TestWithFilerClientSendsAdminToken(t *testing.T) {
	key := sftpTestSigningKey(t)
	t.Setenv("WEED_JWT_FILER_SIGNING_GRPC_KEY", string(key))
	t.Setenv("WEED_JWT_FILER_SIGNING_KEY", "")

	filer := &fakeListFiler{authKey: key, authResultChan: make(chan bool, 1)}
	fs := newListTestServer(t, filer)
	err := fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		_, err := client.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/", Name: "entry"})
		return err
	})
	if err != nil {
		t.Fatalf("WithFilerClient: %v", err)
	}
	select {
	case valid := <-filer.authResultChan:
		if !valid {
			t.Fatal("filer rejected the per-call admin token")
		}
	case <-time.After(time.Second):
		t.Fatal("filer did not receive the request")
	}
}

// An upload is signed with the filer key the configuration holds now, so a key
// rotation needs no restart, and is unsigned when there is no key.
func TestPutFileSignsWithTheCurrentFilerKey(t *testing.T) {
	var authorization string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authorization = r.Header.Get("Authorization")
		if _, err := w.Write([]byte(`{}`)); err != nil {
			t.Errorf("write response: %v", err)
		}
	}))
	defer ts.Close()
	fs := &SftpServer{filerAddr: pb.ServerAddress(strings.TrimPrefix(ts.URL, "http://"))}
	upload := func(key security.SigningKey) string {
		t.Helper()
		t.Setenv("WEED_JWT_FILER_SIGNING_KEY", string(key))
		if err := fs.putFile("/home/alice/f", strings.NewReader("data"), nil, 0644, nil); err != nil {
			t.Fatalf("putFile: %v", err)
		}
		return authorization
	}

	first, second := sftpTestSigningKey(t), sftpTestSigningKey(t)
	for _, tc := range []struct{ key, other security.SigningKey }{{first, second}, {second, first}} {
		token := security.EncodedJwt(strings.TrimPrefix(upload(tc.key), security.BearerPrefix))
		claims := &security.SeaweedFilerClaims{}
		if _, err := security.DecodeJwt(tc.key, token, claims); err != nil || claims.ExpiresAt == nil {
			t.Fatalf("upload token does not validate against the current key with an expiry: %v", err)
		}
		if _, err := security.DecodeJwt(tc.other, token, &security.SeaweedFilerClaims{}); err == nil {
			t.Fatal("upload token validates against the other key")
		}
	}
	if got := upload(nil); got != "" {
		t.Fatal("an upload without a filer key still carries a token")
	}
}

// The filer lists a missing directory, or a file, as empty; sftp must report it as missing.
func TestListAllPagesMissingDirectory(t *testing.T) {
	fs := newCopyTestServer(t, "", map[string]*filer_pb.Entry{
		"/home/d":       {Name: "d", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
		"/home/d/a.txt": {Name: "a.txt", Attributes: &filer_pb.FuseAttributes{}},
		"/home/empty":   {Name: "empty", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
	})
	fs.user.Permissions = map[string][]string{"/home": {"list"}}

	if _, err := fs.listAllPages("/home/missing"); err != os.ErrNotExist {
		t.Fatalf("missing directory: got %v, want os.ErrNotExist", err)
	}
	if _, err := fs.listAllPages("/home/d/a.txt"); err != os.ErrNotExist {
		t.Fatalf("file: got %v, want os.ErrNotExist", err)
	}
	lister, err := fs.listAllPages("/home/empty")
	if err != nil {
		t.Fatalf("empty directory: %v", err)
	}
	if n, _ := lister.ListAt(make([]os.FileInfo, 1), 0); n != 0 {
		t.Fatalf("empty directory: got %d entries, want 0", n)
	}
	lister, err = fs.listAllPages("/home/d")
	if err != nil {
		t.Fatalf("directory: %v", err)
	}
	infos := make([]os.FileInfo, 2)
	if n, _ := lister.ListAt(infos, 0); n != 1 || infos[0].Name() != "a.txt" {
		t.Fatalf("directory: got %d entries, want a.txt", n)
	}
}

func TestUploadFileMode(t *testing.T) {
	fs, _ := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/plain":         {Name: "plain", IsDirectory: true},
		"/buckets/plain/private": {Name: "private", Attributes: &filer_pb.FuseAttributes{FileMode: 0600}},
		"/buckets/plain/shared":  {Name: "shared", Attributes: &filer_pb.FuseAttributes{FileMode: 0664}},
		"/buckets/plain/unset":   {Name: "unset", Attributes: &filer_pb.FuseAttributes{}},
	})
	var gotMode string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMode = r.URL.Query().Get("mode")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(ts.Close)
	_, grpcPort, _ := net.SplitHostPort(fs.filerAddr.ToGrpcAddress())
	fs.filerAddr = pb.ServerAddress(strings.TrimPrefix(ts.URL, "http://") + "." + grpcPort)

	tests := []struct {
		name string
		req  *sftp.Request
		want string
	}{
		{"default", sftp.NewRequest("Put", "/plain/new"), "644"},
		{"overwrite keeps private mode", sftp.NewRequest("Put", "/plain/private"), "600"},
		{"overwrite keeps shared mode", sftp.NewRequest("Put", "/plain/shared"), "664"},
		{"overwrite of a file without a mode", sftp.NewRequest("Put", "/plain/unset"), "644"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.req.Flags |= 0x1a // write, create, truncate
			gotMode = ""
			w, err := fs.newFileWriter(tt.req)
			if err != nil {
				t.Fatalf("newFileWriter: %v", err)
			}
			if _, err := w.WriteAt([]byte("data"), 0); err != nil {
				t.Fatalf("write: %v", err)
			}
			if err := w.(io.Closer).Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			if gotMode != tt.want {
				t.Errorf("mode = %q, want %q", gotMode, tt.want)
			}
		})
	}
}

type captureCmd struct{ request *sftp.Request }

func (c *captureCmd) Filecmd(r *sftp.Request) error {
	c.request = r
	return nil
}

// setstatRequest returns the request pkg/sftp makes of an SSH_FXP_SETSTAT
// packet. A Request built by hand cannot carry attribute flags: AttrFlags and
// Attributes read an unexported field that only a parsed packet sets.
func setstatRequest(t *testing.T, name string, flags uint32, attrs ...uint32) *sftp.Request {
	t.Helper()
	packet := binary.BigEndian.AppendUint32([]byte{9, 0, 0, 0, 1}, uint32(len(name))) // SSH_FXP_SETSTAT, id 1
	packet = binary.BigEndian.AppendUint32(append(packet, name...), flags)
	for _, a := range attrs {
		packet = binary.BigEndian.AppendUint32(packet, a)
	}
	packet = append(binary.BigEndian.AppendUint32(nil, uint32(len(packet))), packet...)

	var c captureCmd
	replies := struct {
		io.Writer
		io.Closer
	}{io.Discard, io.NopCloser(nil)}
	err := sftp.NewRequestServer(pipeStream{bytes.NewReader(packet), replies}, sftp.Handlers{FileCmd: &c}).Serve()
	if c.request == nil {
		t.Fatalf("setstat packet not served: %v", err)
	}
	return c.request
}

// An fsetstat on an upload's handle, as "put -p" sends before closing, finds
// no entry yet: it has to wait for the upload and apply then, even when the
// upload took the bucket's default retention.
func TestSetstatOnBufferingUpload(t *testing.T) {
	fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/plain": {Name: "plain", IsDirectory: true},
	})
	var gotMode, gotBody string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		gotMode, gotBody = r.URL.Query().Get("mode"), string(body)
		fake.mu.Lock()
		entry := lockedEntry(path.Base(r.URL.Path), map[string]string{s3_constants.ExtObjectLockModeKey: s3_constants.RetentionModeCompliance, s3_constants.ExtRetentionUntilDateKey: retainUntil(time.Hour), extUploadIdKey: r.Header.Get(extUploadIdKey)})
		entry.Attributes = &filer_pb.FuseAttributes{FileMode: 0644, FileSize: uint64(len(body)), MtimeNs: 123}
		fake.entries[r.URL.Path] = entry
		fake.mu.Unlock()
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(ts.Close)
	_, grpcPort, _ := net.SplitHostPort(fs.filerAddr.ToGrpcAddress())
	fs.filerAddr = pb.ServerAddress(strings.TrimPrefix(ts.URL, "http://") + "." + grpcPort)

	open := sftp.NewRequest("Put", "/plain/new")
	open.Flags = 0x1a // write, create, truncate
	w, err := fs.newFileWriter(open)
	if err != nil {
		t.Fatalf("newFileWriter: %v", err)
	}
	if _, err := w.WriteAt([]byte("hello world"), 0); err != nil {
		t.Fatalf("write: %v", err)
	}
	const mtime = 1700000000
	// size (64 bits), permissions, times
	setstat := setstatRequest(t, "/plain/new", 0x1|0x4|0x8, 0, 5, 0100600, mtime, mtime)
	if err := fs.dispatchCmd(setstat); err != nil {
		t.Fatalf("setstat before close: %v", err)
	}
	if err := w.(io.Closer).Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if gotMode != "600" || gotBody != "hello" {
		t.Errorf("uploaded mode %q body %q, want 600 and the body cut to 5 bytes", gotMode, gotBody)
	}
	got := fake.lastUpdate.GetEntry().GetAttributes()
	if got.GetMtime() != mtime || got.GetMtimeNs() != 0 || os.FileMode(got.GetFileMode()).Perm() != 0600 {
		t.Errorf("stored mtime %d.%09d mode %o, want %d.000000000 and 600", got.GetMtime(), got.GetMtimeNs(), got.GetFileMode(), mtime)
	}
	if fs.openUpload("/buckets/plain/new") != nil {
		t.Error("closed upload is still tracked")
	}

	// The client was told the setstat worked, so losing it must fail the close.
	fake.mu.Lock()
	fake.updateErr = errors.New("update refused")
	fake.mu.Unlock()
	open.Filepath, setstat.Filepath = "/plain/other", "/plain/other"
	w, err = fs.newFileWriter(open)
	if err != nil {
		t.Fatalf("newFileWriter: %v", err)
	}
	if err := fs.dispatchCmd(setstat); err != nil {
		t.Fatalf("setstat before close: %v", err)
	}
	if err := w.(io.Closer).Close(); err == nil {
		t.Error("close succeeded although the queued attributes were not stored")
	}
}

// The mount shows owner and mode to local users, so as with chown(2) and
// chmod(2) only a superuser gives a file away or makes the file of another
// user setuid. A write permission on the path is enough for the rest.
func TestSetstatOwnerNeedsSuperuser(t *testing.T) {
	const uidGid, permissions = 0x2, 0x4
	setstat := func(name string, flags uint32, attrs ...uint32) *sftp.Request {
		return setstatRequest(t, "/b/"+name, flags, attrs...)
	}
	tests := []struct {
		name    string
		request *sftp.Request
		allowed bool // for alice, uid and gid 1000
	}{
		{"own file to root", setstat("own", uidGid, 0, 0), false},
		{"own file to another group", setstat("own", uidGid, 1000, 0), false},
		{"own file, same owner", setstat("own", uidGid, 1000, 1000), true},
		{"own file setuid", setstat("own", permissions, 0104755), true},
		{"file of root taken over", setstat("roots", uidGid, 1000, 1000), false},
		{"file of root, plain mode", setstat("roots", permissions, 0100600), true},
		{"file of root setuid", setstat("roots", permissions, 0104755), false},
		{"file of root setgid", setstat("roots", permissions, 0102755), false},
		{"file of root stays setuid", setstat("roots-setuid", permissions, 0104700), true},
		{"own file of root's group setuid", setstat("own-roots-group", permissions, 0104755), true},
		{"own file of root's group setgid", setstat("own-roots-group", permissions, 0102755), false},
	}
	for _, username := range []string{"alice", "root"} {
		for _, tt := range tests {
			t.Run(username+" "+tt.name, func(t *testing.T) {
				fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
					"/buckets/b":                 {Name: "b", IsDirectory: true},
					"/buckets/b/own":             {Name: "own", Attributes: &filer_pb.FuseAttributes{Uid: 1000, Gid: 1000, FileMode: 0644}},
					"/buckets/b/roots":           {Name: "roots", Attributes: &filer_pb.FuseAttributes{FileMode: 0644}},
					"/buckets/b/roots-setuid":    {Name: "roots-setuid", Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeSetuid | 0755)}},
					"/buckets/b/own-roots-group": {Name: "own-roots-group", Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
				})
				fs.user.Username = username
				err := fs.dispatchCmd(tt.request)
				if allowed := tt.allowed || username == "root"; allowed != (err == nil) || allowed != (fake.lastUpdate != nil) {
					t.Errorf("err %v, stored %v; want allowed %v", err, fake.lastUpdate != nil, allowed)
				}
			})
		}
	}

	t.Run("open upload", func(t *testing.T) {
		fs, _ := newLockTestServer(t, map[string]*filer_pb.Entry{"/buckets/b": {Name: "b", IsDirectory: true}})
		open := sftp.NewRequest("Put", "/b/new")
		open.Flags = 0x1a // write, create, truncate
		if _, err := fs.newFileWriter(open); err != nil {
			t.Fatal(err)
		}
		if err := fs.dispatchCmd(setstat("new", uidGid, 0, 0)); !errors.Is(err, errPermissionDenied) {
			t.Errorf("chown of an open upload to root: %v", err)
		}
		if err := fs.dispatchCmd(setstat("new", uidGid|permissions, 1000, 1000, 0100600)); err != nil {
			t.Errorf("chown of an open upload to its own user: %v", err)
		}
	})

	// overwrite opens a file of uid 1000 to overwrite it, and returns what is
	// stored once change was done with the handle open.
	overwrite := func(t *testing.T, username string, change func(rw *rwTest, f *sftp.File)) *filer_pb.FuseAttributes {
		rw := newRWTest(t, PermAll)
		rw.fs.user.Username = username
		stored := rw.fake.entries["/buckets/b/rw.txt"].Attributes
		stored.Uid, stored.Gid = 1000, 1000
		f, err := rw.client.OpenFile("/b/rw.txt", os.O_WRONLY|os.O_TRUNC)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("new")); err != nil {
			t.Fatal(err)
		}
		change(rw, f)
		if err := f.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		if got := rw.uploads(); len(got) != 1 || got[0] != "new" {
			t.Fatalf("uploaded %q, want the new content", got)
		}
		return rw.fake.lastUpdate.Entry.Attributes
	}
	t.Run("the last owner root sets counts", func(t *testing.T) {
		got := overwrite(t, "root", func(_ *rwTest, f *sftp.File) {
			for _, id := range []int{0, 1000} {
				if err := f.Chown(id, id); err != nil {
					t.Fatalf("chown to %d: %v", id, err)
				}
			}
		})
		if got.Uid != 1000 || got.Gid != 1000 {
			t.Errorf("owner %d:%d, want 1000:1000", got.Uid, got.Gid)
		}
	})
	const setID = os.ModeSetuid | os.ModeSetgid
	for _, tt := range []struct {
		name     string
		uid, gid uint32
		mode     os.FileMode // of the file when it changes hands
		want     os.FileMode
	}{
		{"to another user", 0, 0, 0644, 0755},
		{"to another user, setuid", 0, 0, setID | 0755, 0755},
		{"to another group", 1000, 0, 0644, os.ModeSetuid | 0755},
	} {
		t.Run("file goes "+tt.name+" while open", func(t *testing.T) {
			got := overwrite(t, "alice", func(rw *rwTest, f *sftp.File) {
				if err := f.Chmod(setID | 0755); err != nil {
					t.Fatalf("setuid on an own file: %v", err)
				}
				rw.fake.mu.Lock()
				defer rw.fake.mu.Unlock()
				taken := proto.Clone(rw.fake.entries["/buckets/b/rw.txt"]).(*filer_pb.Entry)
				taken.Attributes.Uid, taken.Attributes.Gid, taken.Attributes.FileMode = tt.uid, tt.gid, uint32(tt.mode)
				rw.fake.entries["/buckets/b/rw.txt"] = taken
			})
			if mode := os.FileMode(got.FileMode); got.Uid != tt.uid || got.Gid != tt.gid || mode != tt.want {
				t.Errorf("owner %d:%d mode %v, want %d:%d %v", got.Uid, got.Gid, mode, tt.uid, tt.gid, tt.want)
			}
		})
	}
	t.Run("setuid file of root", func(t *testing.T) {
		rw := newRWTest(t, PermAll)
		rw.fs.user.Username = "alice"
		rw.fake.entries["/buckets/b/rw.txt"].Attributes.FileMode = uint32(os.ModeSetuid | 0755)
		f, err := rw.client.OpenFile("/b/rw.txt", os.O_WRONLY|os.O_TRUNC)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Chmod(os.ModeSetuid | 0700); err != nil {
			t.Fatalf("chmod that adds nothing: %v", err)
		}
		if info, err := rw.client.Stat("/b/rw.txt"); err != nil || info.Mode() != 0700 {
			t.Errorf("open upload: mode %v, %v, want 0700", info, err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if mode := os.FileMode(rw.fake.lastUpdate.Entry.Attributes.FileMode); mode != 0700 {
			t.Errorf("stored: mode %v, want 0700", mode)
		}
	})
}

// A setstat names only the path, so it can't pick between two uploads open
// on the same one and goes to the stored entry instead.
func TestSetstatWithTwoUploadsOnOnePath(t *testing.T) {
	fs, _ := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/plain": {Name: "plain", IsDirectory: true},
	})
	open := func() io.WriteCloser {
		req := sftp.NewRequest("Put", "/plain/new")
		req.Flags = 0x1a // write, create, truncate
		w, err := fs.newFileWriter(req)
		if err != nil {
			t.Fatalf("newFileWriter: %v", err)
		}
		return w.(io.WriteCloser)
	}
	first, second := open(), open()
	if fs.openUpload("/buckets/plain/new") != nil {
		t.Fatal("setstat routed to one of two open uploads")
	}
	_ = second.Close()
	if got := fs.openUpload("/buckets/plain/new"); got != first {
		t.Fatalf("open upload = %p, want the remaining one %p", got, first)
	}
	_ = first.Close()
}

// Stat and listings must report the uid/gid stored in the filer.
func TestStatAndListReportOwner(t *testing.T) {
	fs := newCopyTestServer(t, "", map[string]*filer_pb.Entry{
		"//home":  {Name: "home", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0o755}},
		"/home/f": {Name: "f", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Uid: 1234, Gid: 5678}},
	})
	fs.user.Permissions = map[string][]string{"/": {"read", "list"}}
	for _, req := range []*sftp.Request{sftp.NewRequest("Stat", "/home/f"), sftp.NewRequest("List", "/home")} {
		lister, err := fs.listDir(req)
		if err != nil {
			t.Fatalf("%s: %v", req.Method, err)
		}
		infos := make([]os.FileInfo, 1)
		if n, _ := lister.ListAt(infos, 0); n != 1 {
			t.Fatalf("%s returned %d entries, want 1", req.Method, n)
		}
		owner, ok := infos[0].(sftp.FileInfoUidGid)
		if !ok || owner.Uid() != 1234 || owner.Gid() != 5678 {
			t.Errorf("%s: owner not reported as 1234/5678 (%T)", req.Method, infos[0])
		}
	}
}
