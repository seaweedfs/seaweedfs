package dash

import (
	"context"
	"fmt"
	"net"
	"reflect"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	_ "github.com/seaweedfs/seaweedfs/weed/credential/grpc"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/security"
	weed_server "github.com/seaweedfs/seaweedfs/weed/server"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// newAdminOfFiler returns an admin server that reaches the store through the
// IAM service of a filer, as in production.
func newAdminOfFiler(t *testing.T, service func(filer *credential.CredentialManager) iam_pb.SeaweedIdentityAccessManagementServer) (*AdminServer, *credential.CredentialManager) {
	t.Helper()
	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	filer := &credential.CredentialManager{Store: store}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	iam_pb.RegisterSeaweedIdentityAccessManagementServer(server, service(filer))
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	cm, err := credential.NewCredentialManager(credential.StoreTypeGrpc, nil, "")
	require.NoError(t, err)
	address := pb.ServerAddress(fmt.Sprintf("127.0.0.1:0.%d", listener.Addr().(*net.TCPAddr).Port))
	cm.Store.(interface {
		SetFilerAddressFunc(func() pb.ServerAddress, grpc.DialOption)
	}).SetFilerAddressFunc(func() pb.ServerAddress { return address }, grpc.WithTransportCredentials(insecure.NewCredentials()))
	return &AdminServer{credentialManager: cm}, filer
}

func iamServiceOf(filer *credential.CredentialManager) iam_pb.SeaweedIdentityAccessManagementServer {
	return weed_server.NewIamGrpcServer(filer, security.NewGuard(nil, "", 0, "", 0, "", ""))
}

func allow(action string, resources ...string) policy_engine.PolicyDocument {
	return policy_engine.PolicyDocument{Version: "2012-10-17", Statement: []policy_engine.PolicyStatement{{
		Effect: policy_engine.PolicyEffectAllow, Action: policy_engine.NewStringOrStringSlice(action),
		Resource: policy_engine.NewStringOrStringSlicePtr(resources...),
	}}}
}

func TestUserDetailsShowEverySourceOfPermissions(t *testing.T) {
	ctx := context.Background()
	s, filer := newAdminOfFiler(t, iamServiceOf)
	require.NoError(t, filer.PutPolicy(ctx, "managed", allow("s3:GetObject", "arn:aws:s3:::a/*")))
	require.NoError(t, filer.CreateUser(ctx, &iam_pb.Identity{Name: "alice", Actions: []string{"Read:a"}}))
	require.NoError(t, filer.CreateUser(ctx, &iam_pb.Identity{Name: "bob", Actions: []string{"Read:a"}}))
	require.NoError(t, filer.PutUserInlinePolicy(ctx, "alice", "own", allow("s3:*", "arn:aws:s3:::a")))
	require.NoError(t, filer.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice"}, PolicyNames: []string{"managed"}}))
	require.NoError(t, filer.PutGroupInlinePolicy(ctx, "devs", "shared", allow("s3:*", "arn:aws:s3:::b")))
	require.NoError(t, filer.CreateGroup(ctx, &iam_pb.Group{Name: "off", Members: []string{"bob"}, PolicyNames: []string{"managed"}, Disabled: true}))

	details, err := s.GetObjectStoreUserDetails("alice")
	require.NoError(t, err)
	require.Empty(t, details.PoliciesError)
	require.True(t, details.PoliciesDecide)
	require.Equal(t, []string{"Read:a"}, details.Actions)
	require.Empty(t, details.PolicyNames)
	require.Equal(t, []string{"own"}, details.InlinePolicyNames)
	require.Equal(t, []string{"devs"}, details.Groups)
	require.Equal(t, []string{"policy managed of group devs", "inline policy shared of group devs"}, details.GroupPolicies)

	details, err = s.GetObjectStoreUserDetails("bob")
	require.NoError(t, err)
	require.False(t, details.PoliciesDecide)
	require.Equal(t, []string{"off"}, details.Groups)
}

// Taking a bucket away from a user tells what still gives access to it, and
// leaves that alone.
func TestUpdateUserTellsWhatStillGivesAccess(t *testing.T) {
	ctx := context.Background()
	s, filer := newAdminOfFiler(t, iamServiceOf)
	require.NoError(t, filer.CreateUser(ctx, &iam_pb.Identity{Name: "alice", Actions: []string{"Read:a", "List:a", "Read:b"}}))
	require.NoError(t, filer.PutUserInlinePolicy(ctx, "alice", "own", allow("s3:GetObject", "arn:aws:s3:::a/*", "arn:aws:s3:::b/*")))

	user, err := s.UpdateObjectStoreUser("alice", UpdateUserRequest{Actions: []string{"Read:b"}})
	require.NoError(t, err)
	require.Empty(t, user.AccessLeftError)
	want := []AccessLeft{{Source: "inline policy own", Actions: []string{"s3:GetObject"}, Buckets: []string{"a"}}}
	require.Equal(t, want, user.AccessLeft)
	policies, err := filer.ListUserInlinePolicies(ctx, "alice")
	require.NoError(t, err)
	require.Equal(t, []string{"own"}, policies)

	// Nothing is taken away here.
	user, err = s.UpdateObjectStoreUser("alice", UpdateUserRequest{Actions: []string{"Read:b", "Write:b"}})
	require.NoError(t, err)
	require.Empty(t, user.AccessLeft)

	user, err = s.UpdateUserPolicies("alice", nil)
	require.NoError(t, err)
	require.Equal(t, []AccessLeft{{Source: "inline policy own", Actions: []string{"s3:GetObject"}, Buckets: []string{"b"}}}, user.AccessLeft)
}

// olderFiler does not know the calls for inline policies yet.
type olderFiler struct {
	iam_pb.SeaweedIdentityAccessManagementServer
}

func (olderFiler) ListUserInlinePolicies(ctx context.Context, req *iam_pb.ListUserInlinePoliciesRequest) (*iam_pb.ListPoliciesResponse, error) {
	return iam_pb.UnimplementedSeaweedIdentityAccessManagementServer{}.ListUserInlinePolicies(ctx, req)
}

func TestInlinePoliciesThatCannotBeReadAreNotNone(t *testing.T) {
	s, filer := newAdminOfFiler(t, func(filer *credential.CredentialManager) iam_pb.SeaweedIdentityAccessManagementServer {
		return olderFiler{iamServiceOf(filer)}
	})
	require.NoError(t, filer.CreateUser(context.Background(), &iam_pb.Identity{Name: "alice", Actions: []string{"Read:a"}}))

	details, err := s.GetObjectStoreUserDetails("alice")
	require.NoError(t, err)
	require.Contains(t, details.PoliciesError, "inline policies of alice")
	user, err := s.UpdateObjectStoreUser("alice", UpdateUserRequest{Actions: []string{}})
	require.NoError(t, err)
	require.Contains(t, user.AccessLeftError, "inline policies of alice")
}

func TestAccessLeftFindsTheBucket(t *testing.T) {
	deny := allow("s3:*", "*")
	deny.Statement[0].Effect = policy_engine.PolicyEffectDeny
	except := allow("s3:*")
	except.Statement[0].Resource, except.Statement[0].NotResource = nil, policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::x/*")
	for i, tc := range []struct {
		before, after []string
		policy        *policy_engine.PolicyDocument
		buckets       []string
		actions       []string
	}{
		{before: []string{"Read:a"}, after: []string{"Read"}, buckets: []string{"a"}, actions: []string{"Read"}},
		{before: []string{"Read:a"}, after: []string{"Admin"}, buckets: []string{"a"}, actions: []string{"Admin"}},
		{before: []string{"Read:a/x"}, after: []string{"Write:a*"}, buckets: []string{"a"}, actions: []string{"Write:a*"}},
		{before: []string{"Read:a", "Write:a"}, after: []string{"Read:a"}},
		{before: []string{"Read:a"}, after: []string{"Read:b", "s3tables:*"}},
		{before: []string{"Read"}, after: []string{"Read:a"}},
		{before: []string{"Read", "iam:*"}, after: []string{"Read"}},
		// A pattern is compared with the others.
		{before: []string{"Read:photo*", "Read"}, after: []string{"Read"}, buckets: []string{"photo*"}, actions: []string{"Read"}},
		{before: []string{"Read:arn:aws:s3:::photo*/x", "Read"}, after: []string{"Read"}, buckets: []string{"photo*"}, actions: []string{"Read"}},
		{before: []string{"Read:photo*", "Write:*s"}, after: []string{"Write:*s"}, buckets: []string{"photo*"}, actions: []string{"Write:*s"}},
		{before: []string{"Read:photo?", "Read:photo*"}, after: []string{"Read:photo*"}, buckets: []string{"photo?"}, actions: []string{"Read:photo*"}},
		{before: []string{"Read:photo*", "Write:logs*"}, after: []string{"Write:logs*"}},
		{before: []string{"Read:photo*", "Write:photo*"}, after: []string{"Read:photo*"}},
		{before: []string{"Read:photo*"}, after: []string{"Read:photos", "Read:photos-*", "Read:photo?/x"}},
		{before: []string{"Read:*", "Read"}, after: []string{"Read"}},
		{before: []string{"Read"}, after: []string{"Read:photo*"}},
		{before: []string{"Read:photo*"}, policy: new(allow("s3:*", "arn:aws:s3:::photos/*")), buckets: []string{"photo*"}, actions: []string{"s3:*"}},
		{before: []string{"Read:photo*"}, policy: new(allow("s3:*", "arn:aws:s3:::*s/x")), buckets: []string{"photo*"}, actions: []string{"s3:*"}},
		{before: []string{"Read:photo*"}, policy: new(allow("s3:*", "arn:aws:s3:::logs/photos", "arn:aws:s3:::phot"))},
		// Only the ARNs of other services name the type of the resource.
		{before: []string{"Read:bucket"}, policy: new(allow("s3:*", "arn:aws:s3:::bucket/private/*")), buckets: []string{"bucket"}, actions: []string{"s3:*"}},
		{before: []string{"Read:private"}, policy: new(allow("s3:*", "arn:aws:s3:::bucket/private/*"))},
		{before: []string{"Read:arn:aws:s3:::bucket/private/*"}, after: []string{"Write"}, buckets: []string{"bucket"}, actions: []string{"Write"}},
		{before: []string{"s3tables:GetTable:arn:aws:s3tables:us-east-1:1:bucket/a/table/x"}, after: []string{"s3tables:*"}, buckets: []string{"a"}, actions: []string{"s3tables:*"}},
		{before: []string{"s3vectors:GetIndex:a"}, policy: new(allow("*", "arn:aws:*:us-east-1:1:bucket/a/index/x")), buckets: []string{"a"}, actions: []string{"*"}},
		// With a policy, only Admin for all buckets still counts.
		{before: []string{"Read:a"}, after: []string{"Read"}, policy: new(allow("s3:*", "arn:aws:s3:::b/*"))},
		{before: []string{"Read:a"}, after: []string{"Admin"}, policy: new(allow("s3:*", "arn:aws:s3:::b/*")), buckets: []string{"a"}, actions: []string{"Admin"}},
		{before: []string{"Read:a", "Read:b"}, policy: new(allow("s3:*", "*")), buckets: []string{"a", "b"}, actions: []string{"s3:*"}},
		{before: []string{"Read"}, policy: new(allow("*", "arn:aws:s3:::a")), buckets: []string{"*"}, actions: []string{"*"}},
		{before: []string{"Read:abc"}, policy: new(allow("s3:Get*", "arn:aws:s3:::a*")), buckets: []string{"abc"}, actions: []string{"s3:Get*"}},
		{before: []string{"Read:abc"}, policy: new(allow("s3:Get*", "arn:aws:s3:::a?c/logs/*")), buckets: []string{"abc"}, actions: []string{"s3:Get*"}},
		{before: []string{"Read:abc"}, policy: new(allow("s3:Get*", "arn:aws:s3:::${aws:username}/*")), buckets: []string{"abc"}, actions: []string{"s3:Get*"}},
		{before: []string{"Read:abc"}, policy: new(allow("s3:Get*", "arn:aws:s3:::ab", "arn:aws:s3:::ab/*", "arn:aws:s3:::abcd/*"))},
		{before: []string{"Read:a"}, policy: &except, buckets: []string{"a"}, actions: []string{"s3:*"}},
		{before: []string{"Read:a"}, policy: &deny},
		{before: []string{"Read:a"}, policy: new(allow("s3:ListAllMyBuckets", "*"))},
		{before: []string{"Read:a"}, policy: new(allow("s3tables:*", "*"))},
		{before: []string{"s3tables:GetTable:a"}, policy: new(allow("s3tables:*", "arn:aws:s3tables:us-east-1:1:bucket/a/table/*")), buckets: []string{"a"}, actions: []string{"s3tables:*"}},
		{before: []string{"s3tables:GetTable:a"}, policy: new(allow("*", "arn:aws:s3:::a/*"))},
		// What is for all of S3 is for tables and vectors too.
		{before: []string{"s3tables:GetTable:a"}, after: []string{"s3:*"}, buckets: []string{"a"}, actions: []string{"s3:*"}},
		{before: []string{"s3tables:GetTable:a"}, after: []string{"s3:*:a", "s3:GetObject"}},
		{before: []string{"Admin"}, after: []string{"Read:b"}, policy: new(allow("s3tables:*", "arn:aws:s3tables:us-east-1:1:bucket/a/table/*")), buckets: []string{"*"}, actions: []string{"s3tables:*"}},
		{before: []string{"s3:*"}, policy: new(allow("s3vectors:*", "*")), buckets: []string{"*"}, actions: []string{"s3vectors:*"}},
		{before: []string{"Admin"}, after: []string{"Read:b"}},
	} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			s := newAdminServerWithMemoryStore(t)
			identity := &iam_pb.Identity{Name: "access-left", Actions: tc.after}
			if tc.policy != nil {
				require.NoError(t, s.credentialManager.PutPolicy(t.Context(), "access-left", *tc.policy))
				identity.PolicyNames = []string{"access-left"}
			}
			left, err := s.accessLeft(t.Context(), identity, tc.before)
			require.NoError(t, err)
			var buckets, actions []string
			for _, source := range left {
				buckets = append(buckets, source.Buckets...)
				actions = append(actions, source.Actions...)
			}
			if !reflect.DeepEqual(buckets, tc.buckets) || !slices.Equal(actions, tc.actions) {
				t.Errorf("from %q to %q: %q on %q, want %q on %q", tc.before, tc.after, actions, buckets, tc.actions, tc.buckets)
			}
		})
	}
}
