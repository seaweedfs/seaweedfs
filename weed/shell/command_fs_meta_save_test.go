package shell

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type fsMetaSaveTestFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	entries   map[string]*filer_pb.Entry
	children  map[string][]*filer_pb.Entry
	lookupErr map[string]error
	listErr   map[string]error
}

func (s *fsMetaSaveTestFilerServer) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	fullPath := string(util.JoinPath(req.Directory, req.Name))
	if err, ok := s.lookupErr[fullPath]; ok {
		return nil, err
	}
	if entry, ok := s.entries[fullPath]; ok {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
	}
	return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
}

func (s *fsMetaSaveTestFilerServer) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if err, ok := s.listErr[req.Directory]; ok {
		return err
	}
	for _, entry := range s.children[req.Directory] {
		if req.StartFromFileName != "" {
			if req.InclusiveStartFrom {
				if entry.Name < req.StartFromFileName {
					continue
				}
			} else if entry.Name <= req.StartFromFileName {
				continue
			}
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return nil
}

func readSavedMetaGzip(t *testing.T, filePath string) []*filer_pb.FullEntry {
	t.Helper()

	f, err := os.Open(filePath)
	require.NoError(t, err)
	defer f.Close()

	gr, err := gzip.NewReader(f)
	require.NoError(t, err)
	defer gr.Close()

	var entries []*filer_pb.FullEntry
	sizeBuf := make([]byte, 4)
	for {
		_, err := io.ReadFull(gr, sizeBuf)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)

		data := make([]byte, util.BytesToUint32(sizeBuf))
		_, err = io.ReadFull(gr, data)
		require.NoError(t, err)

		fullEntry := &filer_pb.FullEntry{}
		require.NoError(t, proto.Unmarshal(data, fullEntry))
		entries = append(entries, fullEntry)
	}
	return entries
}

func assertOnlyExpectedFiles(t *testing.T, dir string, expected ...string) {
	t.Helper()

	dirEntries, err := os.ReadDir(dir)
	require.NoError(t, err)

	var names []string
	for _, e := range dirEntries {
		names = append(names, e.Name())
	}
	assert.ElementsMatch(t, expected, names)
}

func newFsMetaSaveTestCommandEnv(t *testing.T, filerServer filer_pb.SeaweedFilerServer) (*CommandEnv, func()) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filerServer)
	go func() {
		_ = grpcServer.Serve(listener)
	}()

	grpcPort := listener.Addr().(*net.TCPAddr).Port
	pb.InvalidateGrpcConnection(listener.Addr().String())

	cleanup := func() {
		pb.InvalidateGrpcConnection(listener.Addr().String())
		grpcServer.Stop()
		_ = listener.Close()
	}

	return &CommandEnv{
		option: &ShellOptions{
			FilerAddress:   pb.ServerAddress(fmt.Sprintf("127.0.0.1:8888.%d", grpcPort)),
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
			Directory:      "/",
		},
	}, cleanup
}

func TestFsMetaSaveMissingNonRootPreservesExistingBackup(t *testing.T) {
	filerServer := &fsMetaSaveTestFilerServer{}
	commandEnv, cleanup := newFsMetaSaveTestCommandEnv(t, filerServer)
	defer cleanup()

	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "copy.meta.gz")
	original := []byte("existing-valid-backup-bytes")
	require.NoError(t, os.WriteFile(outPath, original, 0644))

	var out bytes.Buffer
	err := (&commandFsMetaSave{}).Do([]string{"-o", outPath, "/buckets/typo-directory"}, commandEnv, &out)
	require.Error(t, err)
	assert.True(t, errors.Is(err, filer_pb.ErrNotFound), "expected ErrNotFound, got: %v", err)
	assert.Contains(t, err.Error(), "/buckets/typo-directory")
	assert.NotContains(t, out.String(), "is saved to")

	got, readErr := os.ReadFile(outPath)
	require.NoError(t, readErr)
	assert.Equal(t, original, got)
	assertOnlyExpectedFiles(t, tmpDir, "copy.meta.gz")
}

func TestFsMetaSaveMissingPathIsFoundBeforeOpeningOutput(t *testing.T) {
	commandEnv, cleanup := newFsMetaSaveTestCommandEnv(t, &fsMetaSaveTestFilerServer{})
	defer cleanup()

	outPath := filepath.Join(t.TempDir(), "missing", "copy.meta.gz")
	err := (&commandFsMetaSave{}).Do([]string{"-o", outPath, "/buckets/typo-directory"}, commandEnv, io.Discard)
	require.ErrorIs(t, err, filer_pb.ErrNotFound)
}

func TestFsMetaSaveExistingEmptyDirectorySucceeds(t *testing.T) {
	filerServer := &fsMetaSaveTestFilerServer{
		entries: map[string]*filer_pb.Entry{
			"/buckets/emptybucket": {Name: "emptybucket", IsDirectory: true},
		},
	}
	commandEnv, cleanup := newFsMetaSaveTestCommandEnv(t, filerServer)
	defer cleanup()

	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "empty.meta.gz")

	var out bytes.Buffer
	err := (&commandFsMetaSave{}).Do([]string{"-o", outPath, "/buckets/emptybucket"}, commandEnv, &out)
	require.NoError(t, err)
	assert.Contains(t, out.String(), "total 1 directories, 0 files")

	saved := readSavedMetaGzip(t, outPath)
	require.Len(t, saved, 1)
	assert.Equal(t, "/buckets", saved[0].Dir)
	assert.Equal(t, "emptybucket", saved[0].Entry.Name)
	assert.True(t, saved[0].Entry.IsDirectory)
	assertOnlyExpectedFiles(t, tmpDir, "empty.meta.gz")
}

func TestFsMetaSaveImplicitPrefixWithChildrenSucceeds(t *testing.T) {
	filerServer := &fsMetaSaveTestFilerServer{
		children: map[string][]*filer_pb.Entry{
			"/auto/parent": {
				{Name: "sample.txt", IsDirectory: false},
			},
		},
	}
	commandEnv, cleanup := newFsMetaSaveTestCommandEnv(t, filerServer)
	defer cleanup()

	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "implicit.meta.gz")

	var out bytes.Buffer
	err := (&commandFsMetaSave{}).Do([]string{"-o", outPath, "/auto/parent"}, commandEnv, &out)
	require.NoError(t, err)
	assert.Contains(t, out.String(), "total 0 directories, 1 files")

	saved := readSavedMetaGzip(t, outPath)
	require.Len(t, saved, 1)
	assert.Equal(t, "/auto/parent", saved[0].Dir)
	assert.Equal(t, "sample.txt", saved[0].Entry.Name)
	assert.False(t, saved[0].Entry.IsDirectory)
	assertOnlyExpectedFiles(t, tmpDir, "implicit.meta.gz")
}

// snapshotFilerServer can read its store in one snapshot.
type snapshotFilerServer struct {
	*fsMetaSaveTestFilerServer
	snapshot []*filer_pb.TraverseBfsMetadataResponse
	requests []*filer_pb.TraverseBfsMetadataRequest
	modes    []string
}

func (s *snapshotFilerServer) TraverseBfsMetadata(req *filer_pb.TraverseBfsMetadataRequest, stream filer_pb.SeaweedFiler_TraverseBfsMetadataServer) error {
	s.requests = append(s.requests, req)
	md, _ := metadata.FromIncomingContext(stream.Context())
	s.modes = append(s.modes, md.Get(filer_pb.TraverseModeHeaderKey)...)
	if err := stream.SendHeader(metadata.Pairs(filer_pb.TraverseModeHeaderKey, filer_pb.TraverseModeSnapshot)); err != nil {
		return err
	}
	for _, resp := range s.snapshot {
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
	return nil
}

// A walk would miss a file that is renamed meanwhile, or save it under both names.
func TestFsMetaSaveSavesOneSnapshot(t *testing.T) {
	directory := &filer_pb.Entry{Name: "dir", IsDirectory: true}
	server := &snapshotFilerServer{
		fsMetaSaveTestFilerServer: &fsMetaSaveTestFilerServer{
			entries: map[string]*filer_pb.Entry{"/": {IsDirectory: true}},
			listErr: map[string]error{"/": errors.New("nothing is listed")},
		},
		snapshot: []*filer_pb.TraverseBfsMetadataResponse{
			{Directory: "/", Entry: &filer_pb.Entry{IsDirectory: true}},
			{Directory: "/", Entry: directory},
			{Directory: "/dir", Entry: &filer_pb.Entry{Name: "file"}},
		},
	}
	commandEnv, cleanup := newFsMetaSaveTestCommandEnv(t, server)
	defer cleanup()
	saved := filepath.Join(t.TempDir(), "saved.meta.gz")
	require.NoError(t, (&commandFsMetaSave{}).Do([]string{"-o", saved, "/"}, commandEnv, io.Discard))

	var paths []string
	for _, entry := range readSavedMetaGzip(t, saved) {
		paths = append(paths, string(util.JoinPath(entry.Dir, entry.Entry.Name)))
	}
	assert.Equal(t, []string{"/", "/dir", "/dir/file"}, paths)
	// fs.meta.load makes the entries in the order they are in, and the log is not saved
	assert.Equal(t, []string{filer_pb.TraverseModeSnapshotAsListed}, server.modes)
	require.Len(t, server.requests, 1)
	assert.Equal(t, []string{filer.SystemLogDir}, server.requests[0].ExcludedPrefixes)
}

// The filer looks a directory up by its exact path.
func TestFsMetaSaveCleansThePath(t *testing.T) {
	server := &snapshotFilerServer{fsMetaSaveTestFilerServer: &fsMetaSaveTestFilerServer{
		entries: map[string]*filer_pb.Entry{"/a/b": {Name: "b", IsDirectory: true}},
	}, snapshot: []*filer_pb.TraverseBfsMetadataResponse{{Directory: "/a", Entry: &filer_pb.Entry{Name: "b", IsDirectory: true}}}}
	commandEnv, cleanup := newFsMetaSaveTestCommandEnv(t, server)
	defer cleanup()
	for _, path := range []string{"/a/b/", "/a//b"} {
		require.NoError(t, (&commandFsMetaSave{}).Do([]string{"-o", filepath.Join(t.TempDir(), "saved.meta"), path}, commandEnv, io.Discard))
		assert.Equal(t, "/a/b", server.requests[len(server.requests)-1].Directory, path)
	}
}

func TestFsMetaSaveEmptyRootSucceeds(t *testing.T) {
	filerServer := &fsMetaSaveTestFilerServer{}
	commandEnv, cleanup := newFsMetaSaveTestCommandEnv(t, filerServer)
	defer cleanup()

	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "root.meta.gz")

	var out bytes.Buffer
	err := (&commandFsMetaSave{}).Do([]string{"-o", outPath, "/"}, commandEnv, &out)
	require.NoError(t, err)
	assert.Contains(t, out.String(), "total 0 directories, 0 files")

	saved := readSavedMetaGzip(t, outPath)
	assert.Empty(t, saved)
	assertOnlyExpectedFiles(t, tmpDir, "root.meta.gz")
}

func TestFsMetaSaveLookupErrorPreservesExistingBackup(t *testing.T) {
	filerServer := &fsMetaSaveTestFilerServer{
		lookupErr: map[string]error{
			"/buckets/secret": status.Error(codes.PermissionDenied, "permission denied"),
		},
	}
	commandEnv, cleanup := newFsMetaSaveTestCommandEnv(t, filerServer)
	defer cleanup()

	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "copy.meta.gz")
	original := []byte("previous-good-backup")
	require.NoError(t, os.WriteFile(outPath, original, 0644))

	var out bytes.Buffer
	err := (&commandFsMetaSave{}).Do([]string{"-o", outPath, "/buckets/secret"}, commandEnv, &out)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "permission denied")

	got, readErr := os.ReadFile(outPath)
	require.NoError(t, readErr)
	assert.Equal(t, original, got)
	assertOnlyExpectedFiles(t, tmpDir, "copy.meta.gz")
}

func TestFsMetaSaveListErrorPreservesExistingBackup(t *testing.T) {
	filerServer := &fsMetaSaveTestFilerServer{
		entries: map[string]*filer_pb.Entry{
			"/buckets/metabucket": {Name: "metabucket", IsDirectory: true},
		},
		listErr: map[string]error{
			"/buckets/metabucket": status.Error(codes.Internal, "store unavailable"),
		},
	}
	commandEnv, cleanup := newFsMetaSaveTestCommandEnv(t, filerServer)
	defer cleanup()

	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "copy.meta.gz")
	original := []byte("previous-good-backup")
	require.NoError(t, os.WriteFile(outPath, original, 0644))

	var out bytes.Buffer
	err := (&commandFsMetaSave{}).Do([]string{"-o", outPath, "/buckets/metabucket"}, commandEnv, &out)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "store unavailable")

	got, readErr := os.ReadFile(outPath)
	require.NoError(t, readErr)
	assert.Equal(t, original, got)
	assertOnlyExpectedFiles(t, tmpDir, "copy.meta.gz")
}

func TestFsMetaSaveKeepsSymlinkedOutput(t *testing.T) {
	filerServer := &fsMetaSaveTestFilerServer{
		entries: map[string]*filer_pb.Entry{
			"/buckets/emptybucket": {Name: "emptybucket", IsDirectory: true},
		},
	}
	commandEnv, cleanup := newFsMetaSaveTestCommandEnv(t, filerServer)
	defer cleanup()

	tmpDir := t.TempDir()
	realPath := filepath.Join(tmpDir, "real.meta.gz")
	linkPath := filepath.Join(tmpDir, "link.meta.gz")
	require.NoError(t, os.WriteFile(realPath, []byte("old"), 0644))
	if err := os.Symlink(realPath, linkPath); err != nil {
		t.Skipf("symlinks not supported: %v", err)
	}

	var out bytes.Buffer
	require.NoError(t, (&commandFsMetaSave{}).Do([]string{"-o", linkPath, "/buckets/emptybucket"}, commandEnv, &out))

	info, err := os.Lstat(linkPath)
	require.NoError(t, err)
	assert.NotZero(t, info.Mode()&os.ModeSymlink, "symlink must stay a symlink")
	assert.Len(t, readSavedMetaGzip(t, realPath), 1)
}

func TestFsMetaSaveSymlinkUsesRequestedNameForGzip(t *testing.T) {
	filerServer := &fsMetaSaveTestFilerServer{
		entries: map[string]*filer_pb.Entry{
			"/buckets/emptybucket": {Name: "emptybucket", IsDirectory: true},
		},
	}
	commandEnv, cleanup := newFsMetaSaveTestCommandEnv(t, filerServer)
	defer cleanup()

	tmpDir := t.TempDir()
	realPath := filepath.Join(tmpDir, "target.meta")
	linkPath := filepath.Join(tmpDir, "copy.meta.gz")
	require.NoError(t, os.WriteFile(realPath, []byte("old"), 0644))
	if err := os.Symlink(realPath, linkPath); err != nil {
		t.Skipf("symlinks not supported: %v", err)
	}

	var out bytes.Buffer
	require.NoError(t, (&commandFsMetaSave{}).Do([]string{"-o", linkPath, "/buckets/emptybucket"}, commandEnv, &out))

	info, err := os.Lstat(linkPath)
	require.NoError(t, err)
	assert.NotZero(t, info.Mode()&os.ModeSymlink, "symlink must stay a symlink")
	assert.Len(t, readSavedMetaGzip(t, linkPath), 1)
}

func TestFsMetaSaveDanglingSymlinkCreatesTarget(t *testing.T) {
	filerServer := &fsMetaSaveTestFilerServer{
		entries: map[string]*filer_pb.Entry{
			"/buckets/emptybucket": {Name: "emptybucket", IsDirectory: true},
		},
	}
	commandEnv, cleanup := newFsMetaSaveTestCommandEnv(t, filerServer)
	defer cleanup()

	tmpDir := t.TempDir()
	targetPath := filepath.Join(tmpDir, "target.meta.gz")
	linkPath := filepath.Join(tmpDir, "copy.meta.gz")
	if err := os.Symlink(targetPath, linkPath); err != nil {
		t.Skipf("symlinks not supported: %v", err)
	}

	var out bytes.Buffer
	require.NoError(t, (&commandFsMetaSave{}).Do([]string{"-o", linkPath, "/buckets/emptybucket"}, commandEnv, &out))

	info, err := os.Lstat(linkPath)
	require.NoError(t, err)
	assert.NotZero(t, info.Mode()&os.ModeSymlink, "dangling symlink must stay a symlink")
	assert.Len(t, readSavedMetaGzip(t, targetPath), 1)
}

func TestFsMetaSavePreservesBackupOnFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "copy.meta")
	failure := errors.New("traversal failed")
	save := func(w io.Writer) error {
		_, err := io.WriteString(w, "partial")
		require.NoError(t, err)
		return failure
	}

	require.ErrorIs(t, saveMetaFile(path, save), failure)
	require.NoFileExists(t, path)

	require.NoError(t, os.WriteFile(path, []byte("previous"), 0600))
	require.ErrorIs(t, saveMetaFile(path, save), failure)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "previous", string(data))
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, files, 1)
}

func TestFsMetaSaveFailedExportIsNotAValidGzip(t *testing.T) {
	failure := errors.New("traversal failed")
	var out bytes.Buffer
	require.ErrorIs(t, writeMetaOutput("copy.meta.gz", &out, func(io.Writer) error { return failure }), failure)
	require.Empty(t, out.Bytes())
}

func TestFsMetaSaveReplacesGzipBackup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "copy.meta.gz")
	require.NoError(t, os.WriteFile(path, []byte("previous"), 0644))
	var before os.FileInfo

	require.NoError(t, saveMetaFile(path, func(w io.Writer) error {
		require.NoError(t, os.Chmod(path, 0600))
		var err error
		before, err = os.Stat(path)
		require.NoError(t, err)
		_, err = io.WriteString(w, "new backup")
		return err
	}))

	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	after, err := f.Stat()
	require.NoError(t, err)
	require.Equal(t, before.Mode().Perm(), after.Mode().Perm())
	r, err := gzip.NewReader(f)
	require.NoError(t, err)
	defer r.Close()
	data, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, "new backup", string(data))
}

func TestFsMetaSaveGzipCloseFailureKeepsBackup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "copy.meta.gz")
	require.NoError(t, os.WriteFile(path, []byte("previous"), 0600))
	err := saveMetaFile(path, func(w io.Writer) error {
		// The first compressed write will happen during Close.
		reader, writer := io.Pipe()
		require.NoError(t, reader.Close())
		w.(*gzip.Writer).Reset(writer)
		return nil
	})
	require.ErrorIs(t, err, io.ErrClosedPipe)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "previous", string(data))
}

func TestFsMetaSaveWritesBackupInPlace(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "copy.meta")
	alias := filepath.Join(dir, "alias")
	require.NoError(t, os.WriteFile(path, []byte("old"), 0640))
	require.NoError(t, os.Link(path, alias))
	before, err := os.Stat(path)
	require.NoError(t, err)

	require.NoError(t, saveMetaFile(path, func(w io.Writer) error {
		_, err := io.WriteString(w, "new")
		return err
	}))

	after, err := os.Stat(path)
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after))
	require.Equal(t, before.Mode(), after.Mode())
	data, err := os.ReadFile(alias)
	require.NoError(t, err)
	require.Equal(t, "new", string(data))
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, files, 2)
}

func TestFsMetaSaveStagesElsewhereInReadOnlyDir(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can write a read-only directory")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "copy.meta")
	require.NoError(t, os.WriteFile(path, []byte("old"), 0600))
	require.NoError(t, os.Chmod(dir, 0500))
	defer os.Chmod(dir, 0700)

	require.NoError(t, saveMetaFile(path, func(w io.Writer) error {
		_, err := io.WriteString(w, "new")
		return err
	}))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "new", string(data))
}
