package pb

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

type namingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	address   ServerAddress
	signature int32
	owner     *namingFiler
	named     int32 // signature given for owner
	calls     atomic.Int32
}

func (f *namingFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Signature: f.signature}, nil
}

func (f *namingFiler) LookupDirectoryEntry(ctx context.Context, _ *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.calls.Add(1)
	if f.owner != nil {
		grpc.SetHeader(ctx, BucketOwnerHeader("/buckets/b", f.owner.address, f.named))
	}
	return &filer_pb.LookupDirectoryEntryResponse{LogSignature: f.signature}, nil
}

func (f *namingFiler) ListEntries(_ *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	f.calls.Add(1)
	return stream.Send(&filer_pb.ListEntriesResponse{SnapshotTsNs: int64(f.signature)})
}

func startNamingFiler(t *testing.T, signature int32) *namingFiler {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	f := &namingFiler{signature: signature, address: NewServerAddressWithGrpcPort("127.0.0.1:1", listener.Addr().(*net.TCPAddr).Port)}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, f)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return f
}

func TestClientGoesToTheOwnerOnceItIsReached(t *testing.T) {
	owner, filer, wrong := startNamingFiler(t, 1), startNamingFiler(t, 2), startNamingFiler(t, 3)
	filer.owner, filer.named = owner, owner.signature
	wrong.owner, wrong.named = owner, 99 // the address means another filer to this client
	creds := grpc.WithTransportCredentials(insecure.NewCredentials())
	ctx := context.Background()
	lookup := func(at *namingFiler, dir, name string) (by int32) {
		require.NoError(t, WithFilerClient(false, 0, at.address, creds, func(client filer_pb.SeaweedFilerClient) error {
			resp, err := client.LookupDirectoryEntry(ctx, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
			by = resp.GetLogSignature()
			return err
		}))
		return by
	}
	require.Equal(t, filer.signature, lookup(filer, "/buckets/b", "f"))
	require.Eventually(t, func() bool { return lookup(filer, "/buckets/b", "f") == owner.signature }, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, filer.signature, lookup(filer, "/buckets/bb", "f"))
	require.Equal(t, filer.signature, lookup(filer, "/buckets", "c"))
	require.NoError(t, WithFilerClient(false, 0, filer.address, creds, func(client filer_pb.SeaweedFilerClient) error {
		for dir, want := range map[string]int32{"/buckets/b": owner.signature, "/buckets": filer.signature} {
			stream, err := client.ListEntries(ctx, &filer_pb.ListEntriesRequest{Directory: dir})
			require.NoError(t, err)
			resp, err := stream.Recv()
			require.NoError(t, err)
			require.Equal(t, int64(want), resp.SnapshotTsNs, dir)
		}
		return nil
	}))

	for range 20 {
		require.Equal(t, wrong.signature, lookup(wrong, "/buckets/b", "f"))
		time.Sleep(5 * time.Millisecond)
	}
}
