package shell

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type userDeleteTestIamServer struct {
	iam_pb.UnimplementedSeaweedIdentityAccessManagementServer

	mu              sync.Mutex
	serviceAccounts []*iam_pb.ServiceAccount
	deleted         []string
}

func (s *userDeleteTestIamServer) ListServiceAccounts(context.Context, *iam_pb.ListServiceAccountsRequest) (*iam_pb.ListServiceAccountsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &iam_pb.ListServiceAccountsResponse{ServiceAccounts: s.serviceAccounts}, nil
}

func (s *userDeleteTestIamServer) DeleteUser(_ context.Context, req *iam_pb.DeleteUserRequest) (*iam_pb.DeleteUserResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleted = append(s.deleted, req.Username)
	return &iam_pb.DeleteUserResponse{}, nil
}

func (s *userDeleteTestIamServer) deletedUsers() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.deleted...)
}

func TestS3UserDeleteRefusedWithServiceAccounts(t *testing.T) {
	iamServer := &userDeleteTestIamServer{serviceAccounts: []*iam_pb.ServiceAccount{
		{Id: "sa-1", ParentUser: "alice"},
		{Id: "sa-2", ParentUser: "carol"},
	}}
	commandEnv := newUserDeleteTestCommandEnv(t, iamServer)

	var output bytes.Buffer
	err := (&commandS3UserDelete{}).Do([]string{"-name", "alice"}, commandEnv, &output)
	require.ErrorContains(t, err, "cannot delete user alice: user has 1 service account(s)")
	require.ErrorContains(t, err, "sa-1")
	require.Empty(t, iamServer.deletedUsers())

	// Another user's service account does not matter.
	require.NoError(t, (&commandS3UserDelete{}).Do([]string{"-name", "bob"}, commandEnv, &output))
	require.Equal(t, []string{"bob"}, iamServer.deletedUsers())
}

var userDeleteTestPort atomic.Int32

func newUserDeleteTestCommandEnv(t *testing.T, iamServer iam_pb.SeaweedIdentityAccessManagementServer) *CommandEnv {
	t.Helper()

	socketDir, err := os.MkdirTemp("", "swuserdel-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })

	socketPath := filepath.Join(socketDir, "filer.sock")
	listener, err := net.Listen("unix", socketPath)
	require.NoError(t, err)

	grpcServer := grpc.NewServer()
	iam_pb.RegisterSeaweedIdentityAccessManagementServer(grpcServer, iamServer)
	if filerServer, ok := iamServer.(filer_pb.SeaweedFilerServer); ok {
		filer_pb.RegisterSeaweedFilerServer(grpcServer, filerServer)
	}
	go func() {
		_ = grpcServer.Serve(listener)
	}()
	t.Cleanup(grpcServer.Stop)

	grpcPort := 46000 + int(userDeleteTestPort.Add(1))
	pb.RegisterLocalGrpcSocket("127.0.0.1", grpcPort, socketPath)
	// An earlier test's TCP server can have had this port and left a dead
	// connection cached for it.
	pb.InvalidateGrpcConnection(fmt.Sprintf("127.0.0.1:%d", grpcPort))

	return &CommandEnv{
		option: &ShellOptions{
			FilerAddress:   pb.ServerAddress(fmt.Sprintf("127.0.0.1:8888.%d", grpcPort)),
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
			Directory:      "/",
		},
	}
}
