package shell

import (
	"bytes"
	"context"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// provisionTestIamServer keeps users and policies as the IAM service of a filer does.
type provisionTestIamServer struct {
	iam_pb.UnimplementedSeaweedIdentityAccessManagementServer

	mu         sync.Mutex
	users      map[string]*iam_pb.Identity
	policies   map[string]string
	refuseUser bool
}

func (s *provisionTestIamServer) GetUser(_ context.Context, req *iam_pb.GetUserRequest) (*iam_pb.GetUserResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if user := s.users[req.Username]; user != nil {
		return &iam_pb.GetUserResponse{Identity: user}, nil
	}
	return nil, status.Error(codes.NotFound, "no such user")
}

func (s *provisionTestIamServer) CreateUser(_ context.Context, req *iam_pb.CreateUserRequest) (*iam_pb.CreateUserResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.refuseUser {
		return nil, status.Error(codes.Unavailable, "no filer")
	}
	s.users[req.Identity.Name] = req.Identity
	return &iam_pb.CreateUserResponse{}, nil
}

func (s *provisionTestIamServer) PutPolicy(_ context.Context, req *iam_pb.PutPolicyRequest) (*iam_pb.PutPolicyResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, found := s.policies[req.Name]; found && req.CreateOnly {
		return nil, status.Error(codes.AlreadyExists, "policy already exists")
	}
	s.policies[req.Name] = req.Content
	return &iam_pb.PutPolicyResponse{}, nil
}

func (s *provisionTestIamServer) GetPolicy(_ context.Context, req *iam_pb.GetPolicyRequest) (*iam_pb.GetPolicyResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &iam_pb.GetPolicyResponse{Name: req.Name, Content: s.policies[req.Name]}, nil
}

func (s *provisionTestIamServer) DeletePolicy(_ context.Context, req *iam_pb.DeletePolicyRequest) (*iam_pb.DeletePolicyResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.policies, req.Name)
	return &iam_pb.DeletePolicyResponse{}, nil
}

func TestS3UserProvisionKeepsAPolicyOfTheName(t *testing.T) {
	iamServer := &provisionTestIamServer{users: map[string]*iam_pb.Identity{}, policies: map[string]string{}}
	commandEnv := newUserDeleteTestCommandEnv(t, iamServer)
	provision := func(bucket, user, role string) error {
		var output bytes.Buffer
		return (&commandS3UserProvision{}).Do([]string{"-name", user, "-bucket", bucket, "-role", role}, commandEnv, &output)
	}

	require.NoError(t, provision("photos", "raw-alice", "readonly"))
	require.NoError(t, provision("photos", "raw-alice", "readonly"), "the same again")
	first := iamServer.policies["photos-raw-alice-readonly"]
	require.NotEmpty(t, first)

	// the same policy name for another bucket and user
	require.ErrorContains(t, provision("photos-raw", "alice", "readonly"), "already exists with another document")
	require.Equal(t, first, iamServer.policies["photos-raw-alice-readonly"])
	require.NotContains(t, iamServer.users, "alice")

	// A policy from before stays when the user cannot be created.
	delete(iamServer.users, "raw-alice")
	iamServer.refuseUser = true
	require.Error(t, provision("photos", "raw-alice", "readonly"))
	require.Equal(t, first, iamServer.policies["photos-raw-alice-readonly"])
}
