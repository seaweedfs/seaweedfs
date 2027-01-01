package filersink

import (
	"context"
	"net"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// onePathFiler holds one entry, and refuses what a filer refuses.
type onePathFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	entry   *filer_pb.Entry
	hasKeys bool
}

func (f *onePathFiler) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if f.entry == nil {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: f.entry}, nil
}

func (f *onePathFiler) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	if f.hasKeys && !req.IsRecursive {
		return &filer_pb.DeleteEntryResponse{Error: filer.MsgFailDelNonEmptyFolder + ": " + req.Name}, nil
	}
	f.entry, f.hasKeys = nil, false
	return &filer_pb.DeleteEntryResponse{}, nil
}

func (f *onePathFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.entry = req.Entry
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (f *onePathFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	if f.entry.GetIsDirectory() && !req.Entry.IsDirectory {
		return &filer_pb.CreateEntryResponse{ErrorCode: filer_pb.FilerError_EXISTING_IS_DIRECTORY}, nil
	}
	f.entry = req.Entry
	return &filer_pb.CreateEntryResponse{}, nil
}

func sinkOn(t *testing.T, f *onePathFiler) *FilerSink {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, f)
	go server.Serve(listener)
	t.Cleanup(func() { server.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })
	return &FilerSink{
		grpcAddress:    listener.Addr().String(),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
		linkLocks:      util.NewLockTable[string](),
	}
}

func storedObject(onFolder bool) *filer_pb.Entry {
	entry := &filer_pb.Entry{Name: "k", Content: []byte("data"), Attributes: &filer_pb.FuseAttributes{FileSize: 4, Mime: "text/plain"}}
	if onFolder {
		entry.MarkPrefixObject()
	}
	return entry
}

func folderObject() *filer_pb.Entry {
	return &filer_pb.Entry{Name: "k", IsDirectory: true, Content: []byte("body"), Attributes: &filer_pb.FuseAttributes{Mime: s3_constants.FolderMimeType}}
}

func TestDeleteObjectLeavesOtherKeys(t *testing.T) {
	for _, tc := range []struct {
		name    string
		entry   *filer_pb.Entry
		hasKeys bool
		stays   bool
	}{
		{"missing", nil, false, false},
		{"object", storedObject(false), false, false},
		{"folder", &filer_pb.Entry{Name: "k", IsDirectory: true}, true, true},
		{"folder object", folderObject(), false, true},
		{"object on an empty folder", storedObject(true), false, false},
		{"object on a folder", storedObject(true), true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &onePathFiler{entry: tc.entry, hasKeys: tc.hasKeys}
			require.NoError(t, sinkOn(t, f).DeleteObject("/buckets/b/k", nil))
			require.Equal(t, tc.hasKeys, f.hasKeys)
			require.Equal(t, tc.stays, f.entry != nil)
			if tc.hasKeys {
				require.False(t, f.entry.IsDirectoryKeyObject())
				require.Zero(t, filer.FileSize(f.entry))
			}
		})
	}
}

func TestCreateEntryLatestOnFolder(t *testing.T) {
	version := &filer_pb.Entry{Name: "v_1", Content: []byte("data"), Attributes: &filer_pb.FuseAttributes{Mtime: 1, FileSize: 4}}

	f := &onePathFiler{entry: &filer_pb.Entry{Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Uid: 7}}, hasKeys: true}
	require.NoError(t, sinkOn(t, f).CreateEntryLatest("/buckets/b/k", version, nil))
	require.True(t, f.entry.IsPrefixObject())
	require.Equal(t, "data", string(f.entry.Content))
	require.EqualValues(t, 7, f.entry.Attributes.Uid)
	require.False(t, version.IsDirectory)

	f = &onePathFiler{entry: folderObject()}
	require.NoError(t, sinkOn(t, f).CreateEntryLatest("/buckets/b/k", version, nil))
	require.Equal(t, "body", string(f.entry.Content))
}
