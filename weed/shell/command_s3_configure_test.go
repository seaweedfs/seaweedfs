package shell

import (
	"context"
	"io"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// noUserIamServer knows no user and records the users it is asked to create or delete.
type noUserIamServer struct {
	iam_pb.UnimplementedSeaweedIdentityAccessManagementServer
	created []string
	deleted []string
}

func (s *noUserIamServer) GetUser(_ context.Context, req *iam_pb.GetUserRequest) (*iam_pb.GetUserResponse, error) {
	return nil, status.Errorf(codes.NotFound, "user %s not found", req.Username)
}

func (s *noUserIamServer) CreateUser(_ context.Context, req *iam_pb.CreateUserRequest) (*iam_pb.CreateUserResponse, error) {
	s.created = append(s.created, req.Identity.Name)
	return &iam_pb.CreateUserResponse{}, nil
}

func (s *noUserIamServer) DeleteUser(_ context.Context, req *iam_pb.DeleteUserRequest) (*iam_pb.DeleteUserResponse, error) {
	s.deleted = append(s.deleted, req.Username)
	return nil, status.Errorf(codes.NotFound, "user %s not found", req.Username)
}

func TestS3ConfigureDeleteDoesNotCreateAnUnknownUser(t *testing.T) {
	iamServer := &noUserIamServer{}
	commandEnv := newUserDeleteTestCommandEnv(t, iamServer)

	for _, args := range [][]string{
		{"-user=typo", "-access_key=key", "-delete", "-apply"},
		{"-user=typo", "-actions=Read", "-buckets=b", "-delete", "-apply"},
		{"-user=typo", "-policies=p", "-delete"},
	} {
		err := (&commandS3Configure{}).Do(args, commandEnv, io.Discard)
		assert.ErrorContains(t, err, "user typo not found", "%v", args)
	}
	require.Empty(t, iamServer.created)
}

func TestS3ConfigureDeleteOfAWholeUnknownUserReachesTheFiler(t *testing.T) {
	iamServer := &noUserIamServer{}
	commandEnv := newUserDeleteTestCommandEnv(t, iamServer)

	err := (&commandS3Configure{}).Do([]string{"-user=gone", "-delete", "-apply"}, commandEnv, io.Discard)
	assert.Equal(t, codes.NotFound, status.Code(err))
	assert.Equal(t, []string{"gone"}, iamServer.deleted)
	assert.Empty(t, iamServer.created)
}
