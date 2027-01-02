package shell

import (
	"bytes"
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type keyRotateTestIamServer struct {
	iam_pb.UnimplementedSeaweedIdentityAccessManagementServer
	created *iam_pb.Credential
}

func (s *keyRotateTestIamServer) CreateAccessKey(_ context.Context, req *iam_pb.CreateAccessKeyRequest) (*iam_pb.CreateAccessKeyResponse, error) {
	s.created = req.Credential
	return &iam_pb.CreateAccessKeyResponse{}, nil
}

func (s *keyRotateTestIamServer) DeleteAccessKey(_ context.Context, req *iam_pb.DeleteAccessKeyRequest) (*iam_pb.DeleteAccessKeyResponse, error) {
	return nil, status.Errorf(codes.NotFound, "access key %s not found", req.AccessKey)
}

func TestS3AccessKeyRotateShowsNewKeyWhenOldOneStays(t *testing.T) {
	iamServer := &keyRotateTestIamServer{}
	commandEnv := newUserDeleteTestCommandEnv(t, iamServer)

	var output bytes.Buffer
	err := (&commandS3AccessKeyRotate{}).Do([]string{"-user", "alice", "-access_key", "MISTYPED"}, commandEnv, &output)
	require.ErrorContains(t, err, "access key MISTYPED not found")
	require.Contains(t, output.String(), iamServer.created.AccessKey)
	require.Contains(t, output.String(), iamServer.created.SecretKey, "the new key is valid, and nobody can read its secret later")
	require.NotContains(t, output.String(), "deleted")
}
