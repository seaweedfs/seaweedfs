package shell

import (
	"context"
	"io"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// cachedFileFiler holds cached files under its remote mounts and refuses
// updates. It cannot list the directories in unreadable.
type cachedFileFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mapping    []byte
	entries    map[string][]*filer_pb.Entry
	unreadable map[string]bool
}

func (s *cachedFileFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if req.Name != filer.REMOTE_STORAGE_MOUNT_FILE {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, Content: s.mapping}}, nil
}

func (s *cachedFileFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if s.unreadable[req.Directory] {
		return status.Error(codes.Internal, "listing failed")
	}
	if req.StartFromFileName != "" {
		return nil
	}
	for _, entry := range s.entries[req.Directory] {
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return nil
}

func newUncacheTestCommandEnv(t *testing.T, filerServer *cachedFileFiler, mounts ...string) *CommandEnv {
	mappings := &remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{}}
	for _, mount := range mounts {
		mappings.Mappings[mount] = &remote_pb.RemoteStorageLocation{Name: "r"}
	}
	var err error
	filerServer.mapping, err = proto.Marshal(mappings)
	require.NoError(t, err)
	commandEnv, cleanup := newFsTestCommandEnv(t, filerServer)
	t.Cleanup(cleanup)
	return commandEnv
}

func cachedFile(name string) *filer_pb.Entry {
	return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}, RemoteEntry: &filer_pb.RemoteEntry{LastLocalSyncTsNs: 1}}
}

func TestRemoteUncacheFails(t *testing.T) {
	commandEnv := newUncacheTestCommandEnv(t, &cachedFileFiler{
		entries: map[string][]*filer_pb.Entry{
			"/m": {cachedFile("f"), {Name: "sub", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}},
			"/n": {cachedFile("g")},
		},
		unreadable: map[string]bool{"/m/sub": true},
	}, "/m", "/n")

	for _, tt := range []struct {
		name     string
		args     []string
		wantErrs []string
	}{
		{"not mounted", []string{"-dir=/x"}, []string{"/x is not mounted"}},
		{"a name that starts like a mount", []string{"-dir=/more"}, []string{"/more is not mounted"}},
		{"one mount", []string{"-dir=/n"}, []string{"failed to uncache 1 file(s) under /n"}},
		{"the listing fails too", []string{"-dir=/m"}, []string{"failed to uncache 1 file(s) under /m", "listing failed"}},
		{"all mounts", nil, []string{"failed to uncache 1 file(s) under /m", "failed to uncache 1 file(s) under /n"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := (&commandRemoteUncache{}).Do(tt.args, commandEnv, io.Discard)
			for _, wantErr := range tt.wantErrs {
				assert.ErrorContains(t, err, wantErr)
			}
		})
	}
}

func TestRemoteUncacheUnderARootMount(t *testing.T) {
	commandEnv := newUncacheTestCommandEnv(t, &cachedFileFiler{
		entries: map[string][]*filer_pb.Entry{"/m": {cachedFile("f")}},
	}, "/")

	err := (&commandRemoteUncache{}).Do([]string{"-dir=/m"}, commandEnv, io.Discard)

	assert.ErrorContains(t, err, "failed to uncache 1 file(s) under /m")
}

func TestFsMetaLoadWithoutAFileFails(t *testing.T) {
	for _, args := range [][]string{nil, {"-v=false"}, {"-dirPrefix=/a", "-concurrency=2"}} {
		err := (&commandFsMetaLoad{}).Do(args, nil, io.Discard)
		assert.EqualError(t, err, "missing a metadata file", "args %q", args)
	}
}
