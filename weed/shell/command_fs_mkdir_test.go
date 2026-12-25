package shell

import (
	"bytes"
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fsMkdirTestFilerServer holds one directory with a quota. A create replaces
// it unless it is exclusive.
type fsMkdirTestFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	existing *filer_pb.Entry
}

func (s *fsMkdirTestFilerServer) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	if req.OExcl {
		return &filer_pb.CreateEntryResponse{ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS, Error: "entry already exists"}, nil
	}
	s.existing = req.Entry
	return &filer_pb.CreateEntryResponse{}, nil
}

func TestFsMkdirKeepsAnExistingDirectory(t *testing.T) {
	filerServer := &fsMkdirTestFilerServer{existing: &filer_pb.Entry{Name: "b", IsDirectory: true, Quota: 1024}}
	commandEnv, cleanup := newFsTestCommandEnv(t, filerServer)
	defer cleanup()

	err := (&commandFsMkdir{}).Do([]string{"/buckets/b"}, commandEnv, &bytes.Buffer{})

	require.EqualError(t, err, "/buckets/b already exists")
	assert.EqualValues(t, 1024, filerServer.existing.Quota)
}
