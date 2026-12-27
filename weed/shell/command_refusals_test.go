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

// cachedFileFiler has a remote mounted on /m holding one cached file, and
// refuses updates.
type cachedFileFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mapping []byte
}

func (s *cachedFileFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if req.Name != filer.REMOTE_STORAGE_MOUNT_FILE {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, Content: s.mapping}}, nil
}

func (s *cachedFileFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if req.Directory != "/m" || req.StartFromFileName != "" {
		return nil
	}
	return stream.Send(&filer_pb.ListEntriesResponse{Entry: &filer_pb.Entry{
		Name:        "f",
		Attributes:  &filer_pb.FuseAttributes{},
		RemoteEntry: &filer_pb.RemoteEntry{LastLocalSyncTsNs: 1},
	}})
}

func TestRemoteUncacheFails(t *testing.T) {
	mapping, err := proto.Marshal(&remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{"/m": {Name: "r"}}})
	require.NoError(t, err)
	commandEnv, cleanup := newFsTestCommandEnv(t, &cachedFileFiler{mapping: mapping})
	defer cleanup()

	for _, tt := range []struct {
		name    string
		args    []string
		wantErr string
	}{
		{"not mounted", []string{"-dir=/nosuch"}, "/nosuch is not mounted"},
		{"one mount", []string{"-dir=/m"}, "failed to uncache 1 file(s) under /m"},
		{"all mounts", nil, "failed to uncache 1 file(s) under /m"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := (&commandRemoteUncache{}).Do(tt.args, commandEnv, io.Discard)
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestFsMetaLoadWithoutAFileFails(t *testing.T) {
	err := (&commandFsMetaLoad{}).Do(nil, nil, io.Discard)
	assert.EqualError(t, err, "missing a metadata file")
}
