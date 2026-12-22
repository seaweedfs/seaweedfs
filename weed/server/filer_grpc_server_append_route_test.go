package weed_server

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// newOwnStoreFilers starts two gRPC-serving filers, each on its own store,
// with the same two-member ring.
func newOwnStoreFilers(t *testing.T) (owner, other *FilerServer, ownerStore, otherStore *renameTestStore) {
	t.Helper()
	newServer := func() (*FilerServer, *renameTestStore, net.Listener) {
		store := newRenameTestStore()
		store.entries["/"] = newDirectoryEntry("/", 1)
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		return &FilerServer{
			filer:          newRenameTestFiler(t, store),
			option:         &FilerOption{},
			entryLockTable: util.NewLockTable[util.FullPath](),
			grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		}, store, lis
	}
	owner, ownerStore, ownerLis := newServer()
	other, otherStore, otherLis := newServer()
	addr := func(lis net.Listener) pb.ServerAddress {
		return pb.NewServerAddressWithGrpcPort(lis.Addr().String(), lis.Addr().(*net.TCPAddr).Port)
	}
	ring := []pb.ServerAddress{addr(ownerLis), addr(otherLis)}
	for _, s := range []struct {
		fs  *FilerServer
		lis net.Listener
	}{{owner, ownerLis}, {other, otherLis}} {
		withRing(s.fs, addr(s.lis), ring...)
		srv := grpc.NewServer()
		filer_pb.RegisterSeaweedFilerServer(srv, s.fs)
		go srv.Serve(s.lis)
		t.Cleanup(srv.Stop)
		pb.InvalidateGrpcConnection(addr(s.lis).ToGrpcAddress())
	}
	return owner, other, ownerStore, otherStore
}

// An append on a filer that keeps its own store is decided by the entry's
// write owner: this filer may not have replayed an append the owner made yet,
// and extending its own copy would drop that append when written back.
func TestAppendToEntryOnNonOwnerAppendsThroughOwner(t *testing.T) {
	owner, other, ownerStore, otherStore := newOwnStoreFilers(t)
	p := util.FullPath(ownerPath(t, owner, other))
	dir, name := p.DirAndName()
	ctx := context.Background()
	attr := filer.Attr{Mtime: time.Unix(1, 0), Crtime: time.Unix(1, 0), Mode: 0644}
	require.NoError(t, ownerStore.InsertEntry(ctx, &filer.Entry{FullPath: p, Attr: attr,
		Chunks: []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 10}}}))
	require.NoError(t, otherStore.InsertEntry(ctx, &filer.Entry{FullPath: p, Attr: attr}))

	resp, err := other.AppendToEntry(ctx, &filer_pb.AppendToEntryRequest{
		Directory: dir,
		EntryName: name,
		Chunks:    []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}},
		MustExist: true,
	})
	require.NoError(t, err)
	require.True(t, resp.ConditionsChecked)
	require.NotZero(t, resp.LogTsNs)

	got, err := ownerStore.FindEntry(ctx, p)
	require.NoError(t, err)
	require.Len(t, got.GetChunks(), 2)
	require.Equal(t, "3,02637037d6", got.GetChunks()[1].GetFileIdString())
	require.Equal(t, int64(10), got.GetChunks()[1].Offset)
	stale, err := otherStore.FindEntry(ctx, p)
	require.NoError(t, err)
	require.Empty(t, stale.GetChunks(), "the non-owner wrote the append to its own store")
}

// A refused condition on the owner reaches the caller with its code, not as
// an unknown outcome.
func TestAppendToEntryOnNonOwnerKeepsOwnerRefusal(t *testing.T) {
	owner, other, _, otherStore := newOwnStoreFilers(t)
	p := util.FullPath(ownerPath(t, owner, other))
	dir, name := p.DirAndName()
	require.NoError(t, otherStore.InsertEntry(context.Background(), &filer.Entry{FullPath: p, Attr: filer.Attr{Mode: 0644}}))

	_, err := other.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{
		Directory: dir,
		EntryName: name,
		Chunks:    []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}},
		MustExist: true,
	})
	require.Equal(t, codes.NotFound, status.Code(err), "%v", err)
	require.Empty(t, otherStore.entries[string(p)].GetChunks())
}
