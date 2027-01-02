package pb

import (
	"context"
	"net"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
)

type listingMaster struct {
	master_pb.UnimplementedSeaweedServer
	filer ServerAddress
}

func (m *listingMaster) ListClusterNodes(context.Context, *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	return &master_pb.ListClusterNodesResponse{ClusterNodes: []*master_pb.ListClusterNodesResponse_ClusterNode{{Address: string(m.filer)}}}, nil
}

type askedFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	token string
}

func (f *askedFiler) GetFilerConfiguration(ctx context.Context, _ *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	f.token = strings.TrimPrefix(metadata.ValueFromIncomingContext(ctx, "authorization")[0], security.BearerPrefix)
	return &filer_pb.GetFilerConfigurationResponse{}, nil
}

func TestFilerThatTheMasterListsGetsItsOwnToken(t *testing.T) {
	t.Setenv("WEED_JWT_FILER_SIGNING_KEY", "listed-filer-test-key")
	t.Setenv("WEED_JWT_FILER_SIGNING_GRPC_KEY", "listed-filer-test-key")
	serve := func(register func(*grpc.Server)) ServerAddress {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		server := grpc.NewServer()
		register(server)
		go server.Serve(lis)
		t.Cleanup(server.Stop)
		return NewServerAddressWithGrpcPort(lis.Addr().String(), lis.Addr().(*net.TCPAddr).Port)
	}
	filer := &askedFiler{}
	address := serve(func(s *grpc.Server) { filer_pb.RegisterSeaweedFilerServer(s, filer) })
	master := serve(func(s *grpc.Server) { master_pb.RegisterSeaweedServer(s, &listingMaster{filer: address}) })
	dial := grpc.WithTransportCredentials(insecure.NewCredentials())

	accepted := func() bool {
		require.NoError(t, WithGrpcFilerClient(false, 0, address, dial, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
			_, err := client.GetFilerConfiguration(t.Context(), &filer_pb.GetFilerConfigurationRequest{})
			return err
		}))
		return security.IsFilerAdminToken(security.SigningKey("listed-filer-test-key"), security.EncodedJwt(filer.token))
	}
	list := func(clientType string) {
		require.NoError(t, WithMasterClient(t.Context(), false, master, dial, false, func(client master_pb.SeaweedClient) error {
			_, err := client.ListClusterNodes(t.Context(), &master_pb.ListClusterNodesRequest{ClientType: clientType})
			return err
		}))
	}
	require.True(t, accepted(), "a filer given by hand gets a token that names none: %s", filer.token)
	list("broker")
	require.True(t, accepted())
	list(filerClientType)
	require.False(t, accepted(), "another filer accepts the token that the listed one got")
	security.ServePeerAddress(address.ToGrpcAddress())
	require.True(t, accepted(), "the listed filer refuses its token")
}
