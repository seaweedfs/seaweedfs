package dash

import (
	"cmp"
	"context"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// bucketTestFiler holds entries by path. A create replaces the entry at its
// path unless it is exclusive.
type bucketTestFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	buckets string // the folder of the buckets, /buckets if empty
	entries map[string]*filer_pb.Entry
	creates []string
	deletes []*filer_pb.DeleteEntryRequest
}

func (f *bucketTestFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if entry, found := f.entries[req.Directory+"/"+req.Name]; found {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
	}
	return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
}

func (f *bucketTestFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	key := req.Directory + "/" + req.Entry.Name
	f.creates = append(f.creates, key)
	if _, found := f.entries[key]; found && req.OExcl {
		return &filer_pb.CreateEntryResponse{ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS, Error: "entry already exists"}, nil
	}
	f.entries[key] = req.Entry
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *bucketTestFiler) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.deletes = append(f.deletes, req)
	return &filer_pb.DeleteEntryResponse{}, nil
}

func (f *bucketTestFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{DirBuckets: cmp.Or(f.buckets, "/buckets")}, nil
}

func newBucketTestAdmin(t *testing.T, filer *bucketTestFiler) *AdminServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, filer)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return &AdminServer{
		grpcDialOption:       grpc.WithTransportCredentials(insecure.NewCredentials()),
		cachedFilers:         []string{string(dashAuthAddress(listener.Addr().String()))},
		lastFilerUpdate:      time.Now(),
		filerCacheExpiration: time.Hour,
	}
}

func TestCreateBucketKeepsTheBucketsDirectory(t *testing.T) {
	filer := &bucketTestFiler{entries: map[string]*filer_pb.Entry{
		"//buckets": {Name: "buckets", IsDirectory: true, Extended: map[string][]byte{"xattr-user.team": []byte("a")}},
	}}

	require.NoError(t, newBucketTestAdmin(t, filer).CreateS3BucketWithQuota("new-bucket", 0, false))

	assert.Contains(t, filer.entries, "/buckets/new-bucket")
	assert.Equal(t, "a", string(filer.entries["//buckets"].Extended["xattr-user.team"]))
	assert.Equal(t, []string{"/buckets/new-bucket"}, filer.creates)
}

func TestCreateBucketCreatesAMissingBucketsDirectory(t *testing.T) {
	filer := &bucketTestFiler{entries: map[string]*filer_pb.Entry{}}

	require.NoError(t, newBucketTestAdmin(t, filer).CreateS3BucketWithQuota("new-bucket", 0, false))

	require.Contains(t, filer.entries, "//buckets")
	assert.True(t, filer.entries["//buckets"].IsDirectory)
	assert.Contains(t, filer.entries, "/buckets/new-bucket")
}

func TestCreateBucketRefusesABucketsPathThatIsAFile(t *testing.T) {
	file := &filer_pb.Entry{Name: "buckets", Attributes: &filer_pb.FuseAttributes{SymlinkTarget: "/elsewhere"}}
	filer := &bucketTestFiler{entries: map[string]*filer_pb.Entry{"//buckets": file}}

	err := newBucketTestAdmin(t, filer).CreateS3BucketWithQuota("new-bucket", 0, false)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "/buckets is not a directory")
	assert.Same(t, file, filer.entries["//buckets"])
	assert.Empty(t, filer.creates)
}

// The filer keeps a collection that other paths use, and then frees the
// bucket's own data only when asked to.
func TestDeleteBucketDeletesItsData(t *testing.T) {
	filer := &bucketTestFiler{entries: map[string]*filer_pb.Entry{"/buckets/b": {Name: "b", IsDirectory: true}}}
	require.NoError(t, newBucketTestAdmin(t, filer).DeleteS3Bucket("b"))
	require.Len(t, filer.deletes, 1)
	require.True(t, filer.deletes[0].IsDeleteData)
	require.True(t, filer.deletes[0].RefuseObjectLocked)
}
