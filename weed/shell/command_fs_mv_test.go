package shell

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type fsMvTestFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer

	lookupReq *filer_pb.LookupDirectoryEntryRequest
	renameReq *filer_pb.AtomicRenameEntryRequest
	renameErr error
}

func (s *fsMvTestFilerServer) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	s.lookupReq = req
	// the filer looks up the joined path, so an empty name means the directory
	path := util.JoinPath(req.Directory, req.Name)
	if path == "/" || path == "/dst/dir" {
		return &filer_pb.LookupDirectoryEntryResponse{
			Entry: &filer_pb.Entry{
				Name:        path.Name(),
				IsDirectory: true,
				Attributes:  &filer_pb.FuseAttributes{},
			},
		}, nil
	}
	if req.Directory == "/unreachable" {
		return nil, status.Error(codes.Internal, "store is down")
	}
	return nil, status.Error(codes.NotFound, "not found")
}

func (s *fsMvTestFilerServer) AtomicRenameEntry(_ context.Context, req *filer_pb.AtomicRenameEntryRequest) (*filer_pb.AtomicRenameEntryResponse, error) {
	s.renameReq = req
	if s.renameErr != nil {
		return nil, s.renameErr
	}
	return &filer_pb.AtomicRenameEntryResponse{}, nil
}

func TestFsMvMovesIntoExistingDestinationDirectory(t *testing.T) {
	filerServer := &fsMvTestFilerServer{}
	commandEnv, cleanup := newFsTestCommandEnv(t, filerServer)
	defer cleanup()

	var output bytes.Buffer
	err := (&commandFsMv{}).Do([]string{"/src/file", "/dst/dir"}, commandEnv, &output)
	if err != nil {
		t.Fatalf("fs.mv returned error: %v", err)
	}

	if filerServer.lookupReq == nil {
		t.Fatal("expected fs.mv to look up destination entry")
	}
	if filerServer.lookupReq.Directory != "/dst" || filerServer.lookupReq.Name != "dir" {
		t.Fatalf("destination lookup = directory %q name %q, want /dst dir", filerServer.lookupReq.Directory, filerServer.lookupReq.Name)
	}
	if filerServer.renameReq == nil {
		t.Fatal("expected fs.mv to issue rename")
	}
	if filerServer.renameReq.NewDirectory != "/dst/dir" || filerServer.renameReq.NewName != "file" {
		t.Fatalf("rename target = directory %q name %q, want /dst/dir file", filerServer.renameReq.NewDirectory, filerServer.renameReq.NewName)
	}
}

func TestFsMvTakesASourceWithATrailingSlash(t *testing.T) {
	filerServer := &fsMvTestFilerServer{}
	commandEnv, cleanup := newFsTestCommandEnv(t, filerServer)
	defer cleanup()

	if err := (&commandFsMv{}).Do([]string{"/src/dir/", "/dst/dir"}, commandEnv, &bytes.Buffer{}); err != nil {
		t.Fatalf("fs.mv returned error: %v", err)
	}
	if filerServer.renameReq.OldDirectory != "/src" || filerServer.renameReq.OldName != "dir" {
		t.Fatalf("rename source = directory %q name %q, want /src dir", filerServer.renameReq.OldDirectory, filerServer.renameReq.OldName)
	}
}

func TestFsMvTakesADestinationWithATrailingSlash(t *testing.T) {
	filerServer := &fsMvTestFilerServer{}
	commandEnv, cleanup := newFsTestCommandEnv(t, filerServer)
	defer cleanup()

	for _, c := range []struct{ destination, newDirectory, newName string }{
		{"/dst/new/", "/dst", "new"},
		{"/dst/new//", "/dst", "new"},
		{"/dst/dir/", "/dst/dir", "sub"},
		{"/", "/", "sub"},
	} {
		filerServer.renameReq = nil
		if err := (&commandFsMv{}).Do([]string{"/src/sub", c.destination}, commandEnv, &bytes.Buffer{}); err != nil {
			t.Fatalf("fs.mv to %s returned error: %v", c.destination, err)
		}
		if filerServer.renameReq == nil {
			t.Fatalf("fs.mv to %s did not issue a rename", c.destination)
		}
		if filerServer.renameReq.NewDirectory != c.newDirectory || filerServer.renameReq.NewName != c.newName {
			t.Errorf("fs.mv to %s: rename target = directory %q name %q, want %s %s", c.destination,
				filerServer.renameReq.NewDirectory, filerServer.renameReq.NewName, c.newDirectory, c.newName)
		}
	}
}

func TestFsMvPrintsOnlyMovesThatHappened(t *testing.T) {
	filerServer := &fsMvTestFilerServer{}
	commandEnv, cleanup := newFsTestCommandEnv(t, filerServer)
	defer cleanup()

	var output bytes.Buffer
	if err := (&commandFsMv{}).Do([]string{"/src/file", "/dst/new"}, commandEnv, &output); err != nil {
		t.Fatalf("fs.mv returned error: %v", err)
	}
	if want := "move: /src/file => /dst/new\n"; output.String() != want {
		t.Fatalf("fs.mv printed %q, want %q", output.String(), want)
	}

	output.Reset()
	filerServer.renameErr = status.Error(codes.Unknown, "no entry is found in filer store")
	if err := (&commandFsMv{}).Do([]string{"/src/missing", "/dst/new"}, commandEnv, &output); err == nil {
		t.Fatal("fs.mv returned no error for a rename that failed")
	}
	if output.Len() > 0 {
		t.Fatalf("fs.mv printed %q for a rename that failed", output.String())
	}
}

func TestFsMvStopsWhenTheDestinationLookupFails(t *testing.T) {
	filerServer := &fsMvTestFilerServer{}
	commandEnv, cleanup := newFsTestCommandEnv(t, filerServer)
	defer cleanup()

	if err := (&commandFsMv{}).Do([]string{"/src/file", "/unreachable/dir"}, commandEnv, &bytes.Buffer{}); err == nil {
		t.Fatal("fs.mv returned no error for a destination it could not look up")
	}
	if filerServer.renameReq != nil {
		t.Fatalf("fs.mv renamed to directory %q name %q without knowing the destination", filerServer.renameReq.NewDirectory, filerServer.renameReq.NewName)
	}
}

var fsTestEnvs atomic.Int32

func newFsTestCommandEnv(t *testing.T, filerServer filer_pb.SeaweedFilerServer) (*CommandEnv, func()) {
	t.Helper()

	socketDir, err := os.MkdirTemp("", "swmv-")
	if err != nil {
		t.Fatalf("create socket dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })

	socketPath := filepath.Join(socketDir, "filer.sock")
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatalf("listen unix socket: %v", err)
	}

	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filerServer)
	go func() {
		_ = grpcServer.Serve(listener)
	}()

	// Each env gets an address of its own: the gRPC connection to an address is
	// cached, and one left over from an env whose server stopped would be reused.
	// An earlier test's TCP server on the same port can have left one too.
	grpcPort := 47000 + int(fsTestEnvs.Add(1))
	pb.RegisterLocalGrpcSocket("127.0.0.1", grpcPort, socketPath)
	pb.InvalidateGrpcConnection(fmt.Sprintf("127.0.0.1:%d", grpcPort))

	cleanup := func() {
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
