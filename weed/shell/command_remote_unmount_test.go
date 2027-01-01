package shell

import (
	"context"
	"io"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// unmountFiler keeps the mount table and notes the deletes.
type unmountFiler struct {
	cachedFileFiler
	meanwhile []byte // the table that somebody else saves before the first write
	deletes   []*filer_pb.DeleteEntryRequest
}

func (s *unmountFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if req.Directory == "/buckets" {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}}, nil
	}
	return s.cachedFileFiler.LookupDirectoryEntry(ctx, req)
}

func (s *unmountFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	if req.Entry.Name != filer.REMOTE_STORAGE_MOUNT_FILE {
		return &filer_pb.CreateEntryResponse{}, nil
	}
	if s.meanwhile != nil {
		s.mapping, s.meanwhile = s.meanwhile, nil
	}
	if string(req.Condition.GetClauses()[0].ExpectedEntry.GetContent()) != string(s.mapping) {
		return &filer_pb.CreateEntryResponse{Error: "changed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
	}
	s.mapping = req.Entry.Content
	return &filer_pb.CreateEntryResponse{}, nil
}

func (s *unmountFiler) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	s.deletes = append(s.deletes, req)
	return &filer_pb.DeleteEntryResponse{}, nil
}

func (s *unmountFiler) KvPut(context.Context, *filer_pb.KvPutRequest) (*filer_pb.KvPutResponse, error) {
	return &filer_pb.KvPutResponse{}, nil
}

func mountTable(t *testing.T, buckets map[string]string) []byte {
	mappings := &remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{}}
	for dir, bucket := range buckets {
		mappings.Mappings[dir] = &remote_pb.RemoteStorageLocation{Name: "cloud", Bucket: bucket, Path: "/"}
	}
	content, err := proto.Marshal(mappings)
	require.NoError(t, err)
	return content
}

func TestRemoteUnmountKeepsTheRemote(t *testing.T) {
	for _, tc := range []struct {
		name            string
		mounts          map[string]string
		meanwhile       map[string]string
		left            []string
		refused, purged bool
	}{
		{name: "only mount", mounts: map[string]string{"/buckets/a": "a"}, purged: true},
		{name: "another mount is added meanwhile", mounts: map[string]string{"/buckets/a": "a"}, meanwhile: map[string]string{"/buckets/a": "a", "/buckets/b": "b"}, left: []string{"/buckets/b"}, purged: true},
		{name: "mounted elsewhere meanwhile", mounts: map[string]string{"/buckets/a": "a"}, meanwhile: map[string]string{"/buckets/a": "other"}, left: []string{"/buckets/a"}, refused: true},
		{name: "another mount inside", mounts: map[string]string{"/buckets/a": "a", "/buckets/a/sub": "sub"}, left: []string{"/buckets/a", "/buckets/a/sub"}, refused: true},
		{name: "another mount is made inside meanwhile", mounts: map[string]string{"/buckets/a": "a"}, meanwhile: map[string]string{"/buckets/a": "a", "/buckets/a/sub": "sub"}, left: []string{"/buckets/a", "/buckets/a/sub"}, refused: true},
		{name: "another mount beside", mounts: map[string]string{"/buckets/a": "a", "/buckets/ab": "ab"}, left: []string{"/buckets/ab"}, purged: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &unmountFiler{cachedFileFiler: cachedFileFiler{mapping: mountTable(t, tc.mounts)}}
			if tc.meanwhile != nil {
				s.meanwhile = mountTable(t, tc.meanwhile)
			}
			env, cleanup := newFsTestCommandEnv(t, s)
			defer cleanup()
			err := (&commandRemoteUnmount{}).Do([]string{"-dir=/buckets/a"}, env, io.Discard)
			require.Equal(t, tc.refused, err != nil, "%v", err)

			table, err := filer.UnmarshalRemoteStorageMappings(s.mapping)
			require.NoError(t, err)
			require.Len(t, table.Mappings, len(tc.left))
			for _, dir := range tc.left {
				require.Contains(t, table.Mappings, dir)
			}
			if !tc.purged {
				require.Empty(t, s.deletes)
				return
			}
			require.Len(t, s.deletes, 1)
			require.True(t, s.deletes[0].KeepRemoteObject)
		})
	}
}
