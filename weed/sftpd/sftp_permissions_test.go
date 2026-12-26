package sftpd

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path"
	"strings"
	"testing"

	"github.com/pkg/sftp"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security/user"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestPathWithin(t *testing.T) {
	tests := []struct {
		base      string
		candidate string
		want      bool
	}{
		{"/tenants/alice", "/tenants/alice", true},
		{"/tenants/alice", "/tenants/alice/file.txt", true},
		{"/tenants/alice", "/tenants/alice/sub/dir", true},
		{"/tenants/alice", "/tenants/alice-archive", false},
		{"/tenants/alice", "/tenants/alice-archive/secret.txt", false},
		{"/tenants/alice", "/tenants/alice2", false},
		{"/tenants/alice", "/tenants", false},
		{"/tenants/alice/", "/tenants/alice/file.txt", true},
		{"/tenants/alice", "/tenants/alice/../alice-archive", false},
		{"/tenants/alice", "/tenants/alice/..", false},
		{"/", "/", true},
		{"/", "/anything", true},
	}
	for _, tt := range tests {
		if got := pathWithin(tt.base, tt.candidate); got != tt.want {
			t.Errorf("pathWithin(%q, %q) = %v, want %v", tt.base, tt.candidate, got, tt.want)
		}
	}
}

func TestHasExplicitPermissionSiblingPrefix(t *testing.T) {
	u := &user.User{
		Username: "scoped",
		HomeDir:  "/",
		Permissions: map[string][]string{
			"/tenants/alice": {"read", "write", "list"},
		},
	}

	if !HasExplicitPermission(u, "/tenants/alice/file.txt", PermRead, false) {
		t.Error("expected read permission under /tenants/alice")
	}
	if HasExplicitPermission(u, "/tenants/alice-archive/secret.txt", PermRead, false) {
		t.Error("ACL for /tenants/alice must not grant read on sibling /tenants/alice-archive")
	}
	if HasExplicitPermission(u, "/tenants/alice-archive/secret.txt", PermWrite, false) {
		t.Error("ACL for /tenants/alice must not grant write on sibling /tenants/alice-archive")
	}
}

func TestIsPathInHomeDirectorySiblingPrefix(t *testing.T) {
	u := &user.User{Username: "alice", HomeDir: "/tenants/alice"}

	if !isPathInHomeDirectory(u, "/tenants/alice/file.txt") {
		t.Error("expected /tenants/alice/file.txt to be within home /tenants/alice")
	}
	if isPathInHomeDirectory(u, "/tenants/alice-archive/secret.txt") {
		t.Error("home /tenants/alice must not match sibling /tenants/alice-archive")
	}
}

// newFileWriter must honor a more specific ACL on the target file, not just
// the parent directory's: a file the user cannot write stays read-only even
// in a writable directory. Missing paths still defer to the parent directory.
func TestNewFileWriterChecksTargetFile(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &permissionTestFiler{entries: map[string]*filer_pb.Entry{
		"/":                       {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0755}},
		"/home":                   {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0755}},
		"/home/alice":             {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/locked.txt":  {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
		"/home/alice/ok.txt":      {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
		"/home/alice/nested":      {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/nested/ok.f": {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
	}}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	_, port, _ := net.SplitHostPort(lis.Addr().String())
	fs := &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/home/alice",
			Permissions: map[string][]string{
				"/home/alice":            {"readwrite"},
				"/home/alice/locked.txt": {"read"},
			},
		},
	}

	write := func(path string) error {
		w, err := fs.newFileWriter(uploadRequest(path))
		if writer, ok := w.(*SeaweedSftpFileWriter); ok {
			_ = os.Remove(writer.tmpFile.Name())
			_ = writer.tmpFile.Close()
		}
		return err
	}

	if err := write("/locked.txt"); err == nil {
		t.Error("expected write denial on a file with an explicit read-only ACL")
	}
	if err := write("/ok.txt"); err != nil {
		t.Errorf("expected write under the directory ACL, got %v", err)
	}
	if err := write("/new.txt"); err != nil {
		t.Errorf("expected write on a new file in a writable dir, got %v", err)
	}
	if err := write("/nested/new.txt"); err != nil {
		t.Errorf("expected write on a new file under a missing intermediate check, got %v", err)
	}
	delete(filer.entries, "/home/alice/nested")
	delete(filer.entries, "/home/alice/nested/ok.f")
	if err := fs.checkFilePermission("/home/alice/gone/deeper.txt", "write"); err != nil {
		t.Errorf("expected write when ancestors resolve to the writable dir, got %v", err)
	}
	// The missing folder itself is not created on the way.
	if err := write("/gone/deeper.txt"); err != os.ErrNotExist {
		t.Errorf("expected os.ErrNotExist under a missing folder, got %v", err)
	}
}

// makeDir and a committed upload must refuse a parent that is missing, and a
// parent removed while an upload buffered must fail the close too.
func TestRequireParentDirEnforced(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &permissionTestFiler{entries: map[string]*filer_pb.Entry{
		"/":               {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0755}},
		"/home":           {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0755}},
		"/home/alice":     {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/d":   {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/a.t": {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
	}}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	_, port, _ := net.SplitHostPort(lis.Addr().String())
	fs := &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/home/alice",
			Permissions: map[string][]string{
				"/home/alice": {"*"},
			},
		},
	}

	if err := fs.makeDir("/home/alice/missing/new"); err != os.ErrNotExist {
		t.Fatalf("mkdir under a missing parent: got %v, want os.ErrNotExist", err)
	}
	if _, ok := filer.entries["/home/alice/missing"]; ok {
		t.Error("mkdir created the missing parent")
	}
	if _, ok := filer.entries["/home/alice/missing/new"]; ok {
		t.Error("mkdir created a directory under a missing parent")
	}

	if err := fs.renameEntry("/home/alice/a.t", "/home/alice/missing/b.t", true); err != os.ErrNotExist {
		t.Fatalf("rename into a missing folder: got %v, want os.ErrNotExist", err)
	}
	if _, ok := filer.entries["/home/alice/missing/b.t"]; ok {
		t.Error("rename moved a file into a missing folder")
	}

	if err := fs.makeDir("/home/alice/d/new"); err != nil {
		t.Fatalf("mkdir under an existing parent: %v", err)
	}
	if _, ok := filer.entries["/home/alice/d/new"]; !ok {
		t.Error("mkdir under an existing parent did not create the entry")
	}

	w, err := fs.newFileWriter(uploadRequest("/d/f.txt"))
	if err != nil {
		t.Fatalf("open upload under an existing parent: %v", err)
	}
	writer, ok := w.(*SeaweedSftpFileWriter)
	if !ok {
		t.Fatalf("unexpected writer type %T", w)
	}
	delete(filer.entries, "/home/alice/d")
	if err := writer.Close(); err != os.ErrNotExist {
		t.Errorf("upload closing after its parent was removed: got %v, want os.ErrNotExist", err)
	}
}

// mkdir of a taken name fails instead of replacing the entry, file or
// directory alike: the create is exclusive, so a concurrent creator wins.
func TestMakeDirExistingPath(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &permissionTestFiler{entries: map[string]*filer_pb.Entry{
		"/":               {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0755}},
		"/home":           {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0755}},
		"/home/alice":     {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/d":   {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/a.t": {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
	}}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	_, port, _ := net.SplitHostPort(lis.Addr().String())
	fs := &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/home/alice",
			Permissions: map[string][]string{
				"/home/alice": {"*"},
			},
		},
	}

	if err := fs.makeDir("/home/alice/d"); err != os.ErrExist {
		t.Fatalf("mkdir of an existing directory: got %v, want os.ErrExist", err)
	}
	if err := fs.makeDir("/home/alice/a.t"); err != os.ErrExist {
		t.Fatalf("mkdir of an existing file: got %v, want os.ErrExist", err)
	}
	if got := filer.entries["/home/alice/d"].Attributes.FileMode; got != 0755 {
		t.Errorf("existing directory was overwritten: mode %o", got)
	}
	if filer.entries["/home/alice/a.t"].IsDirectory {
		t.Error("existing file was overwritten by a directory")
	}
}

// A request naming a path that is not valid UTF-8 fails without touching the
// entry under the "_"-substituted name.
func TestInvalidUTF8NameRejected(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &permissionTestFiler{entries: map[string]*filer_pb.Entry{
		"/":               {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0755}},
		"/home":           {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0755}},
		"/home/alice":     {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/a.t": {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
		"/home/alice/b_":  {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
	}}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	_, port, _ := net.SplitHostPort(lis.Addr().String())
	fs := &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/home/alice",
			Permissions: map[string][]string{
				"/home/alice": {"*"},
			},
		},
	}

	rename := sftp.NewRequest("Rename", "/a.t")
	rename.Target = "/a\xfe"
	for name, call := range map[string]func() error{
		"Mkdir":   func() error { return fs.Filecmd(sftp.NewRequest("Mkdir", "/d\xfe")) },
		"Rename":  func() error { return fs.Filecmd(rename) },
		"Setstat": func() error { return fs.Filecmd(sftp.NewRequest("Setstat", "/b\xfe")) },
		"Put": func() error {
			w, err := fs.Filewrite(sftp.NewRequest("Put", "/f\xfe"))
			if err == nil {
				err = w.(io.Closer).Close()
			}
			return err
		},
		"Stat": func() error {
			_, err := fs.Filelist(sftp.NewRequest("Stat", "/b\xfe"))
			return err
		},
	} {
		if err := call(); !errors.Is(err, sftp.ErrSSHFxBadMessage) {
			t.Errorf("%s: got %v, want %v", name, err, sftp.ErrSSHFxBadMessage)
		}
	}
	if len(filer.entries) != 5 || filer.entries["/home/alice/a.t"] == nil {
		t.Errorf("filer entries changed: %v", filer.entries)
	}
}

// renameEntry must honor a more specific ACL on an existing target: renaming
// over a read-only file deletes it, so it requires delete permission on the
// target file itself, not only write permission on the target directory.
func TestRenameEntryChecksTargetFile(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &permissionTestFiler{entries: map[string]*filer_pb.Entry{
		"/home/alice":            {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/own.txt":    {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
		"/home/alice/ok.txt":     {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
		"/home/alice/locked.txt": {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
	}}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	_, port, _ := net.SplitHostPort(lis.Addr().String())
	fs := &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/home/alice",
			Permissions: map[string][]string{
				"/home/alice":            {"read", "write", "list", "delete", "rename"},
				"/home/alice/locked.txt": {"read", "list"},
			},
		},
	}

	renameDenied := func(src, dst string) bool {
		return errors.Is(fs.renameEntry(src, dst, true), os.ErrPermission)
	}

	if !renameDenied("/home/alice/own.txt", "/home/alice/locked.txt") {
		t.Error("expected rename over a read-only file to be denied")
	}
	if err := fs.renameEntry("/home/alice/own.txt", "/home/alice/ok.txt", true); err != nil {
		t.Errorf("expected rename over a writable file to succeed, got %v", err)
	}
	if err := fs.renameEntry("/home/alice/ok.txt", "/home/alice/new.txt", true); err != nil {
		t.Errorf("expected rename onto a new path in a writable dir to succeed, got %v", err)
	}
	if err := fs.renameEntry("/home/alice/new.txt", "/home/alice/new.txt", true); err != nil {
		t.Errorf("expected a no-op rename to skip the target delete check, got %v", err)
	}
}

// Renaming a directory must not strand a more specific ACL configured under
// it: after /sub moves to /sub2, /sub/ro.txt no longer matches its read-only
// ACL, so the move is denied unless the destination grants no new access.
func TestRenameEntryKeepsNestedAcl(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &permissionTestFiler{entries: map[string]*filer_pb.Entry{
		"/home/alice":            {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/sub":        {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/sub/ro.txt": {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
	}}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	_, port, _ := net.SplitHostPort(lis.Addr().String())
	fs := &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/home/alice",
			Permissions: map[string][]string{
				"/home/alice":            {"read", "write", "list", "delete", "rename"},
				"/home/alice/sub/ro.txt": {"read", "list"},
			},
		},
	}

	if err := fs.renameEntry("/home/alice/sub", "/home/alice/sub2", true); !errors.Is(err, os.ErrPermission) {
		t.Errorf("expected rename that strands the /sub/ro.txt ACL to be denied, got %v", err)
	}
	delete(fs.user.Permissions, "/home/alice/sub/ro.txt")
	if err := fs.renameEntry("/home/alice/sub", "/home/alice/sub2", true); err != nil {
		t.Errorf("expected rename without a nested carve-out to succeed, got %v", err)
	}
}

func TestCheckFilePermissionMissingAncestorsTerminates(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &permissionTestFiler{entries: map[string]*filer_pb.Entry{}}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	_, port, _ := net.SplitHostPort(lis.Addr().String())
	fs := &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user:           &user.User{Username: "alice", Uid: 1000, HomeDir: "/home/alice"},
	}
	if err := fs.checkFilePermission("/a/b/c", "write"); err == nil {
		t.Error("expected denial when no ancestor exists")
	}
}

type permissionTestFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	entries   map[string]*filer_pb.Entry
	lookupErr map[string]error
	// createBeforeRename inserts an entry at the rename target inside the RPC,
	// simulating a file a concurrent connection creates after the checks ran.
	createBeforeRename map[string]*filer_pb.Entry
}

func (f *permissionTestFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	key := req.Directory + "/" + req.Name
	if err, ok := f.lookupErr[key]; ok {
		return nil, err
	}
	if entry, ok := f.entries[key]; ok {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
	}
	return nil, status.Error(codes.NotFound, "no entry is found")
}

func (f *permissionTestFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream grpc.ServerStreamingServer[filer_pb.ListEntriesResponse]) error {
	for p, entry := range f.entries {
		if dir, name := path.Split(p); strings.TrimSuffix(dir, "/") == req.Directory && name > req.StartFromFileName {
			child := proto.Clone(entry).(*filer_pb.Entry)
			child.Name = name
			if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: child}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (f *permissionTestFiler) AtomicRenameEntry(_ context.Context, req *filer_pb.AtomicRenameEntryRequest) (*filer_pb.AtomicRenameEntryResponse, error) {
	oldKey := req.OldDirectory + "/" + req.OldName
	entry, ok := f.entries[oldKey]
	if !ok {
		return nil, status.Error(codes.NotFound, "no entry is found")
	}
	newKey := req.NewDirectory + "/" + req.NewName
	if created, ok := f.createBeforeRename[newKey]; ok {
		f.entries[newKey] = created
	}
	if req.FailIfTargetExists {
		if _, exists := f.entries[newKey]; exists && newKey != oldKey {
			return nil, status.Error(codes.AlreadyExists, "entry already exists")
		}
	}
	delete(f.entries, oldKey)
	f.entries[newKey] = entry
	return &filer_pb.AtomicRenameEntryResponse{}, nil
}

func (f *permissionTestFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	key := req.Directory + "/" + req.Entry.Name
	if req.OExcl {
		if _, ok := f.entries[key]; ok {
			return &filer_pb.CreateEntryResponse{
				Error:     "entry already exists",
				ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS,
			}, nil
		}
	}
	f.entries[key] = req.Entry
	return &filer_pb.CreateEntryResponse{}, nil
}

// checkRenameKeepsAcl also compares the moved root (inherited restrictions) and
// ACL paths configured under the destination (deeper grants), while configured
// paths without a real entry do not block the rename.
func TestRenameEntryKeepsInheritedAndDestinationAcl(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &permissionTestFiler{entries: map[string]*filer_pb.Entry{
		"/home/alice":                   {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/restricted":        {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/restricted/sub":    {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/sub":               {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/sub/locked":        {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/sub/locked/secret": {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
		"/home/alice/sub3":              {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
	}}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	_, port, _ := net.SplitHostPort(lis.Addr().String())
	fs := &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/home/alice",
			Permissions: map[string][]string{
				"/home/alice":                    {"read", "write", "list", "delete", "rename"},
				"/home/alice/restricted":         {"read", "list", "rename"},
				"/home/alice/sub/locked":         {"read", "list"},
				"/home/alice/sub2/locked":        {"read", "list"},
				"/home/alice/sub2/locked/secret": {"read", "write", "list", "delete"},
				"/home/alice/sub3/ghost.txt":     {"read", "list"},
			},
		},
	}

	if err := fs.renameEntry("/home/alice/restricted/sub", "/home/alice/sub5", true); !errors.Is(err, os.ErrPermission) {
		t.Errorf("expected rename escaping the inherited restricted ACL to be denied, got %v", err)
	}
	if err := fs.renameEntry("/home/alice/sub", "/home/alice/sub2", true); !errors.Is(err, os.ErrPermission) {
		t.Errorf("expected rename into a deeper destination grant to be denied, got %v", err)
	}
	if err := fs.renameEntry("/home/alice/sub3", "/home/alice/sub4", true); err != nil {
		t.Errorf("expected rename with a missing reserved ACL child to succeed, got %v", err)
	}
}

// A rename onto a name that does not exist needs no delete access unless a
// configured ACL restricts that name itself. Without the scoped check a user
// holding write+rename but not delete could no longer move files to new names.
func TestRenameEntryNewNameNeedsNoDelete(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &permissionTestFiler{entries: map[string]*filer_pb.Entry{
		"/home/alice":               {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/own.txt":       {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
		"/home/alice/existing.txt":  {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
		"/home/alice/removable.txt": {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
	}}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	_, port, _ := net.SplitHostPort(lis.Addr().String())
	fs := &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/home/alice",
			Permissions: map[string][]string{
				"/home/alice":               {"read", "write", "list", "rename"},
				"/home/alice/reserved.txt":  {"read", "list"},
				"/home/alice/managed.txt":   {"read", "write", "list", "delete"},
				"/home/alice/removable.txt": {"read", "write", "list", "delete", "rename"},
			},
		},
	}

	if err := fs.renameEntry("/home/alice/own.txt", "/home/alice/new.txt", true); err != nil {
		t.Errorf("expected rename to a new name without delete access to succeed, got %v", err)
	}
	if err := fs.renameEntry("/home/alice/new.txt", "/home/alice/existing.txt", true); !errors.Is(err, os.ErrPermission) {
		t.Errorf("expected rename over an existing file without delete access to be denied, got %v", err)
	}
	if err := fs.renameEntry("/home/alice/new.txt", "/home/alice/reserved.txt", true); !errors.Is(err, os.ErrPermission) {
		t.Errorf("expected rename onto a delete-protected configured name to be denied, got %v", err)
	}
	if err := fs.renameEntry("/home/alice/removable.txt", "/home/alice/managed.txt", true); err != nil {
		t.Errorf("expected rename onto a configured name that grants delete to succeed, got %v", err)
	}
}

// checkRenameKeepsAcl fails closed: a lookup error on a configured ACL path is
// not proof that the entry is missing, so it must stop the rename instead of
// skipping the comparison.
func TestRenameEntryFailsClosedOnLookupError(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &permissionTestFiler{
		entries: map[string]*filer_pb.Entry{
			"/home/alice":            {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
			"/home/alice/sub":        {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
			"/home/alice/sub/ro.txt": {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
		},
		lookupErr: map[string]error{
			"/home/alice/sub/ro.txt": status.Error(codes.Unavailable, "filer unavailable"),
		},
	}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	_, port, _ := net.SplitHostPort(lis.Addr().String())
	fs := &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/home/alice",
			Permissions: map[string][]string{
				"/home/alice":            {"read", "write", "list", "delete", "rename"},
				"/home/alice/sub/ro.txt": {"read", "list"},
			},
		},
	}

	err = fs.renameEntry("/home/alice/sub", "/home/alice/sub2", true)
	if err == nil || errors.Is(err, os.ErrPermission) {
		t.Errorf("expected rename to fail closed on a lookup error, got %v", err)
	}
	delete(filer.lookupErr, "/home/alice/sub/ro.txt")
	if err := fs.renameEntry("/home/alice/sub", "/home/alice/sub2", true); !errors.Is(err, os.ErrPermission) {
		t.Errorf("expected the stranded ACL check to deny the rename once the lookup succeeds, got %v", err)
	}
}

// A rename must not grant access the source side lacked, including read and
// directory listing: moving a subtree whose ACL withholds read/list into a
// readable destination would expose its contents.
func TestRenameEntryKeepsReadAndListAcl(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &permissionTestFiler{entries: map[string]*filer_pb.Entry{
		"/home/alice":              {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/noread":       {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/noread/f.txt": {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
	}}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	_, port, _ := net.SplitHostPort(lis.Addr().String())
	fs := &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/home/alice",
			Permissions: map[string][]string{
				"/home/alice":        {"read", "write", "list", "delete", "rename"},
				"/home/alice/noread": {"write", "delete", "rename"},
			},
		},
	}

	if err := fs.renameEntry("/home/alice/noread", "/home/alice/visible", true); !errors.Is(err, os.ErrPermission) {
		t.Errorf("expected rename that grants read/list on the moved directory to be denied, got %v", err)
	}
}

// A moved directory carries file children whose ACLs resolve with
// isDirectory=false, where list does not count as read. Moving a directory
// that grants list but not read into a readable destination must be denied:
// its file children would become readable even though the directory check
// passes.
func TestRenameEntryKeepsFileChildAcl(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &permissionTestFiler{entries: map[string]*filer_pb.Entry{
		"/home/alice":                    {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/private":            {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
		"/home/alice/private/secret.txt": {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
	}}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	_, port, _ := net.SplitHostPort(lis.Addr().String())
	fs := &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/home/alice",
			Permissions: map[string][]string{
				"/home/alice":         {"read", "write", "list", "delete", "rename"},
				"/home/alice/private": {"list", "write", "delete", "rename"},
			},
		},
	}

	if err := fs.renameEntry("/home/alice/private", "/home/alice/public", true); !errors.Is(err, os.ErrPermission) {
		t.Errorf("expected rename that grants read on file children to be denied, got %v", err)
	}
	fs.user.Permissions["/home/alice/public"] = []string{"list", "write", "delete", "rename"}
	if err := fs.renameEntry("/home/alice/private", "/home/alice/public", true); err != nil {
		t.Errorf("expected rename onto an equally restricted ACL to succeed, got %v", err)
	}
}

// A rename onto a new name needs no delete access, but a target created in the
// gap between the check and the move must not be silently overwritten: the
// filer is asked to fail the rename when the target appears.
func TestRenameEntryRejectsConcurrentTarget(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &permissionTestFiler{
		entries: map[string]*filer_pb.Entry{
			"/home/alice":         {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0755}},
			"/home/alice/own.txt": {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
		},
		createBeforeRename: map[string]*filer_pb.Entry{
			"/home/alice/taken.txt": {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: 0644}},
		},
	}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	_, port, _ := net.SplitHostPort(lis.Addr().String())
	fs := &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/home/alice",
			Permissions: map[string][]string{
				"/home/alice": {"read", "write", "list", "rename"},
			},
		},
	}

	if err := fs.renameEntry("/home/alice/own.txt", "/home/alice/free.txt", true); err != nil {
		t.Errorf("expected rename to a name that stays absent to succeed, got %v", err)
	}
	if err := fs.renameEntry("/home/alice/free.txt", "/home/alice/taken.txt", true); err == nil {
		t.Error("expected rename to fail when the target appears concurrently and the user lacks delete access")
	}
}

// SSH_FXP_RENAME must not replace an existing file; posix-rename@openssh.com does.
func TestRenameReplacesOnlyWithPosixRename(t *testing.T) {
	for _, c := range []struct {
		name     string
		rename   func(*sftp.Client, string, string) error
		target   string
		replaced bool
		fails    bool
	}{
		{name: "rename onto a file", rename: (*sftp.Client).Rename, target: "/data/b", fails: true},
		{name: "rename to a new name", rename: (*sftp.Client).Rename, target: "/data/c"},
		{name: "rename onto itself", rename: (*sftp.Client).Rename, target: "/data/a"},
		{name: "posix-rename onto a file", rename: (*sftp.Client).PosixRename, target: "/data/b", replaced: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			a := &filer_pb.Entry{Name: "a", Attributes: &filer_pb.FuseAttributes{}}
			b := &filer_pb.Entry{Name: "b", Attributes: &filer_pb.FuseAttributes{}}
			filer := &permissionTestFiler{entries: map[string]*filer_pb.Entry{
				"//data":  {Name: "data", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
				"/data/a": a,
				"/data/b": b,
			}}
			grpcServer := grpc.NewServer()
			filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
			go func() { _ = grpcServer.Serve(lis) }()
			t.Cleanup(grpcServer.Stop)

			_, port, _ := net.SplitHostPort(lis.Addr().String())
			client := newTestClient(t, &SftpServer{
				filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
				grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
				user:           &user.User{Username: "root", HomeDir: "/"},
			})

			if err := c.rename(client, "/data/a", c.target); (err != nil) != c.fails {
				t.Fatalf("rename: %v, want failure %v", err, c.fails)
			}
			if kept := filer.entries["/data/b"] == b; kept == c.replaced {
				t.Errorf("target kept = %v, want %v", kept, !c.replaced)
			}
		})
	}
}

// A directory that still holds the target of a symlink it replaced is checked
// as itself, and a dangling symlink is refused instead of panicking.
func TestCheckFilePermissionFollowsOnlySymlinks(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	filer := &permissionTestFiler{entries: map[string]*filer_pb.Entry{
		"/":             {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0755}},
		"/data":         {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0755}},
		"/data/secret":  {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 2000, FileMode: uint32(os.ModeDir | 0700)}},
		"/data/dir":     {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: uint32(os.ModeDir | 0771), SymlinkTarget: "/data/secret"}},
		"/data/link":    {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: uint32(os.ModeSymlink | 0777), SymlinkTarget: "/data/secret"}},
		"/data/dangles": {Attributes: &filer_pb.FuseAttributes{Uid: 1000, FileMode: uint32(os.ModeSymlink | 0777), SymlinkTarget: "/data/missing"}},
	}}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filer)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	_, port, _ := net.SplitHostPort(lis.Addr().String())
	fs := &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user:           &user.User{Username: "alice", Uid: 1000, Gid: 1000, HomeDir: "/home/alice"},
	}

	if err := fs.CheckFilePermission("/data/dir", PermList); err != nil {
		t.Errorf("directory checked as its stale target: %v", err)
	}
	if err := fs.CheckFilePermission("/data/link", PermList); err == nil {
		t.Error("symlink not checked as its target")
	}
	if err := fs.CheckFilePermission("/data/dangles", PermRead); err == nil {
		t.Error("dangling symlink allowed")
	}
}

// Reading a folder must fail, not look like an empty file: clients that don't
// stat first would otherwise save an empty download.
func TestReadFolderFails(t *testing.T) {
	fs := newCopyTestServer(t, "", map[string]*filer_pb.Entry{
		"/home/dir": {Name: "dir", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
	})
	fs.user.Permissions = map[string][]string{"/": {"*"}}
	if _, err := fs.readFile(sftp.NewRequest("Get", "/home/dir")); err == nil {
		t.Fatal("reading a folder succeeded, want an error")
	}
}

// A symlink stores no content, and the read does not follow it, so it would
// download as an empty file too.
func TestReadSymlinkFails(t *testing.T) {
	fs := newCopyTestServer(t, "", map[string]*filer_pb.Entry{
		"/home/link": {Name: "link", Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeSymlink | 0777), SymlinkTarget: "/home/file"}},
		"/home/file": {Name: "file", Content: []byte("data"), Attributes: &filer_pb.FuseAttributes{FileSize: 4}},
	})
	fs.user.Permissions = map[string][]string{"/": {"*"}}
	if _, err := fs.readFile(sftp.NewRequest("Get", "/home/link")); !errors.Is(err, sftp.ErrSSHFxOpUnsupported) {
		t.Fatalf("reading a symlink: got %v, want OP_UNSUPPORTED", err)
	}
}

// Clients such as rclone tell a refusal from a transient failure by the
// status code, so every permission denial has to reach them as
// PERMISSION_DENIED.
func TestPermissionDenialsAnswerPermissionDenied(t *testing.T) {
	for _, c := range []struct {
		name  string
		perms string
		op    func(*sftp.Client) error
	}{
		{"remove", PermRead, func(c *sftp.Client) error { return c.Remove("/b/rw.txt") }},
		{"mkdir", PermRead, func(c *sftp.Client) error { return c.Mkdir("/b/dir") }},
		{"rename", PermRead, func(c *sftp.Client) error { return c.Rename("/b/rw.txt", "/b/moved.txt") }},
		{"chmod", PermRead, func(c *sftp.Client) error { return c.Chmod("/b/rw.txt", 0o600) }},
		{"create", PermRead, func(c *sftp.Client) error {
			_, err := c.OpenFile("/b/new.txt", os.O_WRONLY|os.O_CREATE)
			return err
		}},
		{"open for read", PermWrite, func(c *sftp.Client) error {
			_, err := c.Open("/b/rw.txt")
			return err
		}},
		{"read on a read-write handle", PermWrite, func(c *sftp.Client) error {
			f, err := c.OpenFile("/b/rw.txt", os.O_RDWR)
			if err != nil {
				return err
			}
			defer f.Close()
			_, err = f.ReadAt(make([]byte, 2), 0)
			return err
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			rw := newRWTest(t, c.perms)
			// The client reports PERMISSION_DENIED as os.ErrPermission and
			// any other status as a *sftp.StatusError.
			if err := c.op(rw.client); !errors.Is(err, os.ErrPermission) {
				t.Fatalf("got %#v, want PERMISSION_DENIED", err)
			}
		})
	}
}

// A symlink is listed, statted and removed as itself, wherever its target
// points, and listing reads no entry a second time.
func TestListAndRemoveSymlinks(t *testing.T) {
	link := func(name, target string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeSymlink | 0777), SymlinkTarget: target}}
	}
	for _, username := range []string{"root", "alice"} {
		t.Run(username, func(t *testing.T) {
			fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
				"/buckets/b":          {Name: "b", IsDirectory: true},
				"/buckets/b/file":     {Name: "file"},
				"/buckets/b/relative": link("relative", "file"),
				"/buckets/b/dangling": link("dangling", "/nowhere"),
			})
			fs.user.Username = username
			lookups := 0
			fake.afterLookup = func(string) { lookups++ }
			client := newTestClient(t, fs)

			infos, err := client.ReadDir("/b")
			var names []string
			for _, info := range infos {
				names = append(names, info.Name())
			}
			if err != nil || strings.Join(names, " ") != "dangling file relative" {
				t.Fatalf("listing = %v, %v", names, err)
			}
			if lookups > 1 {
				t.Errorf("listing did %d lookups", lookups)
			}
			for _, name := range []string{"relative", "dangling"} {
				if info, err := client.Lstat("/b/" + name); err != nil || info.Mode()&os.ModeSymlink == 0 {
					t.Errorf("lstat %s: %v, %v", name, info, err)
				}
				if err := client.Remove("/b/" + name); err != nil {
					t.Errorf("remove %s: %v", name, err)
				}
			}
			var deleted []string
			for _, req := range fake.deleteRequests() {
				deleted = append(deleted, req.Name)
			}
			if strings.Join(deleted, " ") != "relative dangling" {
				t.Errorf("deleted %v, want both links", deleted)
			}
		})
	}
}

// Renaming a link moves the link, and renaming onto one replaces the link, so
// both are decided on the link wherever it points.
func TestRenameSymlinks(t *testing.T) {
	link := func(name, target string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeSymlink | 0777), SymlinkTarget: target}}
	}
	for _, username := range []string{"root", "alice"} {
		t.Run(username, func(t *testing.T) {
			fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
				"/buckets/b":          {Name: "b", IsDirectory: true},
				"/buckets/b/file":     {Name: "file"},
				"/buckets/b/relative": link("relative", "file"),
				"/buckets/b/dangling": link("dangling", "/nowhere"),
			})
			fs.user.Username = username
			client := newTestClient(t, fs)

			if err := client.Rename("/b/relative", "/b/moved"); err != nil {
				t.Errorf("rename relative: %v", err)
			}
			if err := client.PosixRename("/b/file", "/b/dangling"); err != nil {
				t.Errorf("rename onto dangling: %v", err)
			}
			var renames []string
			for _, req := range fake.renameRequests() {
				renames = append(renames, req.OldDirectory+"/"+req.OldName+">"+req.NewDirectory+"/"+req.NewName)
			}
			if want := "/buckets/b/relative>/buckets/b/moved /buckets/b/file>/buckets/b/dangling"; strings.Join(renames, " ") != want {
				t.Errorf("renames %v, want %s", renames, want)
			}
		})
	}
}
