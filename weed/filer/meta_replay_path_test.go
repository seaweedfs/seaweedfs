package filer

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// "b" of "/a/" is not "b" of "/a", which is what its directory and name make.
func TestReplayLeavesOutPathsWithEmptySegments(t *testing.T) {
	peers := newPeerFilers(t, "a:1", "b:2")
	a, b := peers[0], peers[1]
	ctx := context.Background()
	store := func(p *peerFiler, path util.FullPath, content string) {
		require.NoError(t, p.CreateEntry(ctx, &Entry{FullPath: path, Attr: Attr{Mode: 0644}, Content: []byte(content)}, nil, false, false, nil, false, 255))
	}
	content := func(p *peerFiler, path util.FullPath) string {
		entry, err := p.Store.FindEntry(ctx, path)
		require.NoError(t, err, path)
		return string(entry.Content)
	}

	store(a, "/a/b", "kept")
	b.follow(a)
	require.Equal(t, "kept", content(b, "/a/b"))

	store(a, "/a//b", "other")
	b.follow(a)
	require.Equal(t, "kept", content(b, "/a/b"))

	require.NoError(t, a.DeleteEntryMetaAndData(ctx, "/a//b", false, false, false, false, nil, time.Time{}))
	b.follow(a)
	require.Equal(t, "kept", content(a, "/a/b"))
	require.Equal(t, "kept", content(b, "/a/b"))

	require.NoError(t, a.DeleteEntryMetaAndData(ctx, "/a/b", false, false, false, false, nil, time.Time{}))
	b.follow(a)
	_, err := b.Store.FindEntry(ctx, "/a/b")
	require.ErrorIs(t, err, filer_pb.ErrNotFound)
}

type traversedPeer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	entries []*filer_pb.TraverseBfsMetadataResponse
}

func (s *traversedPeer) TraverseBfsMetadata(_ *filer_pb.TraverseBfsMetadataRequest, stream filer_pb.SeaweedFiler_TraverseBfsMetadataServer) error {
	for _, entry := range s.entries {
		if err := stream.Send(entry); err != nil {
			return err
		}
	}
	return nil
}

func TestTraversalLeavesOutPathsWithEmptySegments(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := pb.NewServerAddressWithGrpcPort(listener.Addr().String(), listener.Addr().(*net.TCPAddr).Port)
	entry := func(dir, name, content string) *filer_pb.TraverseBfsMetadataResponse {
		return &filer_pb.TraverseBfsMetadataResponse{Directory: dir, EntryTsNs: 1, Entry: &filer_pb.Entry{
			Name: name, Content: []byte(content), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, Mtime: 1}}}
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, &traversedPeer{entries: []*filer_pb.TraverseBfsMetadataResponse{
		entry("/a", "", "nameless"), entry("/a/", "b", "other"), entry("/a", "c", "kept"), entry("/", "d", "kept"),
	}})
	go server.Serve(listener)
	t.Cleanup(func() { server.Stop(); pb.InvalidateGrpcConnection(address.ToGrpcAddress()) })

	f := newPeerFilers(t, "a:1", address)[0]
	f.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	f.MetaAggregator.grpcDialOption = f.GrpcDialOption
	require.NoError(t, f.MetaAggregator.traversePeerMetadata(context.Background(), f.Filer, address))
	for _, p := range []util.FullPath{"/a", "/a/", "/a/b"} {
		_, err := f.Store.FindEntry(context.Background(), p)
		require.ErrorIs(t, err, filer_pb.ErrNotFound, p)
	}
	for _, p := range []util.FullPath{"/a/c", "/d"} {
		_, err := f.Store.FindEntry(context.Background(), p)
		require.NoError(t, err, p)
	}
}
