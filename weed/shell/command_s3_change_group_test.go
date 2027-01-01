package shell

import (
	"context"
	"io"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// groupIamServer is the IAM service of a filer where somebody else changes something after the
// first read of the configuration.
type groupIamServer struct {
	iam_pb.UnimplementedSeaweedIdentityAccessManagementServer
	cm    *credential.CredentialManager
	other func()
}

func (s *groupIamServer) GetConfiguration(ctx context.Context, _ *iam_pb.GetConfigurationRequest) (*iam_pb.GetConfigurationResponse, error) {
	config, err := s.cm.LoadConfiguration(ctx)
	if other := s.other; other != nil {
		s.other = nil
		other()
	}
	return &iam_pb.GetConfigurationResponse{Configuration: config}, err
}

func (s *groupIamServer) PutConfiguration(ctx context.Context, req *iam_pb.PutConfigurationRequest) (*iam_pb.PutConfigurationResponse, error) {
	return &iam_pb.PutConfigurationResponse{}, s.cm.SaveConfiguration(ctx, req.Configuration)
}

func (s *groupIamServer) GetUser(ctx context.Context, req *iam_pb.GetUserRequest) (*iam_pb.GetUserResponse, error) {
	user, err := s.cm.GetUser(ctx, req.Username)
	return &iam_pb.GetUserResponse{Identity: user}, err
}

func (s *groupIamServer) ListGroupInlinePolicies(ctx context.Context, req *iam_pb.ListGroupInlinePoliciesRequest) (*iam_pb.ListPoliciesResponse, error) {
	names, err := s.cm.ListGroupInlinePolicies(ctx, req.GroupName)
	resp := &iam_pb.ListPoliciesResponse{}
	for _, name := range names {
		resp.Policies = append(resp.Policies, &iam_pb.Policy{Name: name})
	}
	return resp, err
}

func (s *groupIamServer) ChangeGroup(ctx context.Context, req *iam_pb.ChangeGroupRequest) (*iam_pb.ChangeGroupResponse, error) {
	name := req.Group.GetName()
	if req.Stored != nil {
		name = req.Stored.Name
	}
	stored, _ := s.cm.GetGroup(ctx, name)
	if !proto.Equal(stored, req.Stored) {
		return nil, status.Error(codes.Aborted, "changed meanwhile")
	}
	var err error
	switch {
	case stored == nil:
		err = s.cm.CreateGroup(ctx, req.Group)
	case req.Group == nil:
		err = s.cm.DeleteGroup(ctx, name)
	default:
		err = s.cm.UpdateGroup(ctx, req.Group)
	}
	return &iam_pb.ChangeGroupResponse{}, err
}

// earlierIamServer is the service of a filer without ChangeGroup. It keeps what it is sent.
type earlierIamServer struct {
	*groupIamServer
	config *iam_pb.S3ApiConfiguration
}

func (s *earlierIamServer) ChangeGroup(context.Context, *iam_pb.ChangeGroupRequest) (*iam_pb.ChangeGroupResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unknown method ChangeGroup")
}

func (s *earlierIamServer) PutConfiguration(_ context.Context, req *iam_pb.PutConfigurationRequest) (*iam_pb.PutConfigurationResponse, error) {
	s.config = req.Configuration
	return &iam_pb.PutConfigurationResponse{}, nil
}

func newGroupTestServer(t *testing.T) *groupIamServer {
	t.Helper()
	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	cm := &credential.CredentialManager{Store: store}
	ctx := context.Background()
	for _, name := range []string{"alice", "bob", "carol"} {
		require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: name, PolicyNames: []string{"old"}}))
	}
	require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"bob"}}))
	require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "empty"}))
	return &groupIamServer{cm: cm}
}

var groupChanges = []struct {
	command command
	args    []string
	group   string
	want    []string // members, nil if the group is deleted
}{
	{&commandS3GroupCreate{}, []string{"-name", "new"}, "new", []string{}},
	{&commandS3GroupDelete{}, []string{"-name", "empty"}, "empty", nil},
	{&commandS3GroupAddUser{}, []string{"-group", "devs", "-user", "alice"}, "devs", []string{"bob", "alice"}},
	{&commandS3GroupRemoveUser{}, []string{"-group", "devs", "-user", "bob"}, "devs", []string{}},
}

func requireGroup(t *testing.T, cm *credential.CredentialManager, name string, members []string) {
	t.Helper()
	group, err := cm.GetGroup(context.Background(), name)
	if members == nil {
		require.ErrorIs(t, err, credential.ErrGroupNotFound)
		return
	}
	require.NoError(t, err)
	require.ElementsMatch(t, members, group.Members)
}

// A command for a group leaves the users and the other groups alone, and keeps what somebody else
// changed after it has read them.
func TestS3GroupCommandsKeepOtherChanges(t *testing.T) {
	ctx := context.Background()
	for _, tt := range groupChanges {
		t.Run(tt.command.Name(), func(t *testing.T) {
			server := newGroupTestServer(t)
			cm := server.cm
			server.other = func() {
				require.NoError(t, cm.ChangeUser(ctx, "alice", func(alice *iam_pb.Identity) error {
					alice.PolicyNames = nil
					return nil
				}))
				require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "dave"}))
				require.NoError(t, cm.ChangeGroup(ctx, "devs", func(devs *iam_pb.Group) error {
					devs.Members = append(devs.Members, "carol")
					return nil
				}))
			}
			require.NoError(t, tt.command.Do(tt.args, newUserDeleteTestCommandEnv(t, server), io.Discard))

			alice, err := cm.GetUser(ctx, "alice")
			require.NoError(t, err)
			require.Empty(t, alice.PolicyNames)
			_, err = cm.GetUser(ctx, "dave")
			require.NoError(t, err)
			want := tt.want
			if tt.group == "devs" {
				want = append([]string{"carol"}, want...)
			} else {
				requireGroup(t, cm, "devs", []string{"bob", "carol"})
			}
			requireGroup(t, cm, tt.group, want)
		})
	}
}

func TestS3GroupDeleteWithInlinePolicy(t *testing.T) {
	ctx := context.Background()
	server := newGroupTestServer(t)
	cm := server.cm
	require.NoError(t, cm.PutGroupInlinePolicy(ctx, "empty", "guard", policy_engine.PolicyDocument{Version: "2012-10-17"}))
	env := newUserDeleteTestCommandEnv(t, server)
	err := (&commandS3GroupDelete{}).Do([]string{"-name", "empty"}, env, io.Discard)
	require.ErrorContains(t, err, "has 1 inline policy(ies)")
	requireGroup(t, cm, "empty", []string{})

	require.NoError(t, cm.DeleteGroupInlinePolicy(ctx, "empty", "guard"))
	require.NoError(t, (&commandS3GroupDelete{}).Do([]string{"-name", "empty"}, env, io.Discard))
}

// What the commands send to a filer without ChangeGroup.
func TestS3GroupCommandsWithAnEarlierFiler(t *testing.T) {
	for _, tt := range groupChanges {
		t.Run(tt.command.Name(), func(t *testing.T) {
			saved := &earlierIamServer{groupIamServer: newGroupTestServer(t)}
			require.NoError(t, tt.command.Do(tt.args, newUserDeleteTestCommandEnv(t, saved), io.Discard))
			require.Len(t, saved.config.Identities, 3)
			groups := map[string][]string{}
			for _, g := range saved.config.Groups {
				groups[g.Name] = g.Members
			}
			members, found := groups[tt.group]
			require.Equal(t, tt.want != nil, found)
			require.ElementsMatch(t, tt.want, members)
		})
	}
}
