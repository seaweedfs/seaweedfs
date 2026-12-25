package shell

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fsRmTestFilerServer holds /d/ok, /d/refused (whose delete the filer answers
// with an error) and /d/unreachable (whose delete fails as a call); any other
// path is missing.
type fsRmTestFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer

	mu      sync.Mutex
	deleted []string
}

func (s *fsRmTestFilerServer) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if req.Directory == "/d" && (req.Name == "ok" || req.Name == "refused" || req.Name == "unreachable") {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, Attributes: &filer_pb.FuseAttributes{}}}, nil
	}
	return nil, status.Error(codes.NotFound, "not found")
}

func (s *fsRmTestFilerServer) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	s.mu.Lock()
	s.deleted = append(s.deleted, req.Directory+"/"+req.Name)
	s.mu.Unlock()
	switch req.Name {
	case "refused":
		return &filer_pb.DeleteEntryResponse{Error: "fail to delete non-empty folder"}, nil
	case "unreachable":
		return nil, status.Error(codes.Unavailable, "volume server unreachable")
	}
	return &filer_pb.DeleteEntryResponse{}, nil
}

// fs.rm printed why an entry could not be removed and still returned success,
// so `weed shell` exited 0 and a script running it went on. Each entry is
// still attempted, and the command now fails when one is not removed.
func TestFsRmFailsWhenAnEntryIsNotRemoved(t *testing.T) {
	filerServer := &fsRmTestFilerServer{}
	commandEnv, cleanup := newFsTestCommandEnv(t, filerServer)
	defer cleanup()

	for _, tt := range []struct {
		name    string
		args    []string
		wantErr string // "" for success
		deleted []string
	}{
		{name: "removed", args: []string{"/d/ok"}, deleted: []string{"/d/ok"}},
		{name: "refused by the filer", args: []string{"/d/refused", "/d/ok"}, wantErr: "could not remove 1 of 2 entries, the first /d/refused: fail to delete non-empty folder",
			deleted: []string{"/d/refused", "/d/ok"}},
		{name: "delete call failed", args: []string{"/d/ok", "/d/unreachable"}, wantErr: "could not remove 1 of 2 entries, the first /d/unreachable:",
			deleted: []string{"/d/ok", "/d/unreachable"}},
		{name: "missing", args: []string{"/d/missing", "/d/ok"}, wantErr: "could not remove 1 of 2 entries, the first /d/missing:", deleted: []string{"/d/ok"}},
		{name: "missing with -f", args: []string{"-rf", "/d/missing", "/d/ok"}, deleted: []string{"/d/ok"}},
		{name: "empty path", args: []string{"-rf", "", "/d/ok"}, wantErr: "could not remove 1 of 2 entries, the first : the path is empty", deleted: []string{"/d/ok"}},
		{name: "refused with -f", args: []string{"-rf", "/d/refused"}, wantErr: "could not remove 1 of 1 entries", deleted: []string{"/d/refused"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			filerServer.mu.Lock()
			filerServer.deleted = nil
			filerServer.mu.Unlock()

			var output bytes.Buffer
			err := (&commandFsRm{}).Do(tt.args, commandEnv, &output)
			if tt.wantErr == "" && err != nil {
				t.Fatalf("fs.rm %v = %v, want success; output:\n%s", tt.args, err, output.String())
			}
			if tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
				t.Fatalf("fs.rm %v = %v, want an error containing %q; output:\n%s", tt.args, err, tt.wantErr, output.String())
			}
			filerServer.mu.Lock()
			defer filerServer.mu.Unlock()
			if strings.Join(filerServer.deleted, " ") != strings.Join(tt.deleted, " ") {
				t.Fatalf("deleted %v, want %v", filerServer.deleted, tt.deleted)
			}
		})
	}
}
