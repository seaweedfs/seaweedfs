package filer_etc

import (
	"context"
	"net"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// forgivingDeleteFiler answers the delete of a missing entry with success, as
// the filer does.
type forgivingDeleteFiler struct{ *policyTestFilerServer }

func (s forgivingDeleteFiler) DeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	resp, err := s.policyTestFilerServer.DeleteEntry(ctx, req)
	if status.Code(err) == codes.NotFound {
		return &filer_pb.DeleteEntryResponse{}, nil
	}
	return resp, err
}

func TestFilerEtcStoreDeleteServiceAccount(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := pb.NewGrpcServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, forgivingDeleteFiler{newPolicyTestFilerServer()})
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	store := &FilerEtcStore{}
	store.SetFilerAddressFunc(func() pb.ServerAddress {
		return pb.NewServerAddress("127.0.0.1", 1, lis.Addr().(*net.TCPAddr).Port)
	}, grpc.WithTransportCredentials(insecure.NewCredentials()))
	ctx := context.Background()

	account := &iam_pb.ServiceAccount{Id: "sa:alice:0a1b", ParentUser: "alice"}
	require.NoError(t, store.CreateServiceAccount(ctx, account))
	require.NoError(t, store.DeleteServiceAccount(ctx, account.Id))
	assert.ErrorIs(t, store.DeleteServiceAccount(ctx, account.Id), credential.ErrServiceAccountNotFound)
}
