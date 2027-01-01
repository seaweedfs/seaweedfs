package shell

import (
	"context"
	"io"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// changingIamServer has one user, which somebody else disables and tags after the next read.
type changingIamServer struct {
	iam_pb.UnimplementedSeaweedIdentityAccessManagementServer

	mu    sync.Mutex
	user  *iam_pb.Identity
	reads int
}

func (s *changingIamServer) GetUser(context.Context, *iam_pb.GetUserRequest) (*iam_pb.GetUserResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	read := proto.Clone(s.user).(*iam_pb.Identity)
	s.user.Disabled = true
	s.user.Tags = []*iam_pb.UserTag{{Key: "other"}}
	s.reads++
	return &iam_pb.GetUserResponse{Identity: read}, nil
}

func (s *changingIamServer) UpdateUser(_ context.Context, req *iam_pb.UpdateUserRequest) (*iam_pb.UpdateUserResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.Stored != nil && !proto.Equal(req.Stored, s.user) {
		return nil, status.Error(codes.Aborted, "changed meanwhile")
	}
	s.user = req.Identity
	return &iam_pb.UpdateUserResponse{}, nil
}

func (s *changingIamServer) GetPolicy(_ context.Context, req *iam_pb.GetPolicyRequest) (*iam_pb.GetPolicyResponse, error) {
	return &iam_pb.GetPolicyResponse{Name: req.Name, Content: "{}"}, nil
}

func (s *changingIamServer) PutPolicy(context.Context, *iam_pb.PutPolicyRequest) (*iam_pb.PutPolicyResponse, error) {
	return &iam_pb.PutPolicyResponse{}, nil
}

// A command changes what it is about, and leaves what somebody else changed after it has read
// the user.
func TestS3UserCommandsKeepOtherChanges(t *testing.T) {
	for _, tt := range []struct {
		command command
		args    []string
		user    string
		want    func(user *iam_pb.Identity)
	}{
		{&commandS3PolicyAttach{}, []string{"-policy", "new", "-user", "alice"}, "alice",
			func(user *iam_pb.Identity) { user.PolicyNames = []string{"old", "new"} }},
		{&commandS3PolicyDetach{}, []string{"-policy", "old", "-user", "alice"}, "alice",
			func(user *iam_pb.Identity) { user.PolicyNames = nil }},
		{&commandS3BucketAccess{}, []string{"-name", "b", "-user", "alice", "-access", "Read"}, "alice",
			func(user *iam_pb.Identity) { user.Actions = []string{"Read:b"} }},
		{&commandS3AnonymousSet{}, []string{"-bucket", "b", "-access", "Read"}, anonymousUserName,
			func(user *iam_pb.Identity) { user.Actions = []string{"Read:b"} }},
		{&commandS3Configure{}, []string{"-user", "alice", "-actions", "Read", "-buckets", "b", "-apply"}, "alice",
			func(user *iam_pb.Identity) { user.Actions = []string{"Read:b"} }},
		{&commandS3UserProvision{}, []string{"-name", "alice", "-bucket", "b", "-role", "readonly"}, "alice",
			func(user *iam_pb.Identity) { user.PolicyNames = []string{"old", "b-alice-readonly"} }},
		{&commandS3UserDisable{}, []string{"-name", "alice"}, "alice", func(*iam_pb.Identity) {}},
	} {
		t.Run(tt.command.Name(), func(t *testing.T) {
			server := &changingIamServer{user: &iam_pb.Identity{Name: tt.user, PolicyNames: []string{"old"}}}
			want := &iam_pb.Identity{Name: tt.user, PolicyNames: []string{"old"}, Disabled: true, Tags: []*iam_pb.UserTag{{Key: "other"}}}
			tt.want(want)
			require.NoError(t, tt.command.Do(tt.args, newUserDeleteTestCommandEnv(t, server), io.Discard))
			require.Equal(t, want.String(), server.user.String())
		})
	}
}
