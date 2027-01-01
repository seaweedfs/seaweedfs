package credential_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// s3Cache is an S3 server that knows only what it was told. Like the real one, it reads the inline
// policies and the service accounts of a user from the store when it is told of the user.
type s3Cache struct {
	s3_pb.UnimplementedSeaweedS3IamCacheServer
	store    *memory.MemoryStore
	mu       sync.Mutex
	users    map[string]string
	groups   map[string]string
	policies map[string]string
	refused  string // the name of a user that the server fails to take
}

func (c *s3Cache) userNow(ctx context.Context, user *iam_pb.Identity) string {
	what := user.String()
	inline, _ := c.store.LoadInlinePolicies(ctx)
	for _, name := range slices.Sorted(maps.Keys(inline[user.Name])) {
		document, _ := json.Marshal(inline[user.Name][name])
		what += " " + name + string(document)
	}
	accounts, _ := c.store.ListServiceAccounts(ctx)
	for _, account := range accounts {
		if account.ParentUser == user.Name && !account.Disabled {
			what += " " + account.Credential.AccessKey
		}
	}
	return what
}

func (c *s3Cache) groupNow(ctx context.Context, group *iam_pb.Group) string {
	what := group.String()
	inline, _ := c.store.LoadGroupInlinePolicies(ctx)
	for _, name := range slices.Sorted(maps.Keys(inline[group.Name])) {
		document, _ := json.Marshal(inline[group.Name][name])
		what += " " + name + string(document)
	}
	return what
}

func (c *s3Cache) PutIdentity(ctx context.Context, req *iam_pb.PutIdentityRequest) (*iam_pb.PutIdentityResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if req.Identity.Name == c.refused {
		return nil, errors.New("refused")
	}
	c.users[req.Identity.Name] = c.userNow(ctx, req.Identity)
	return &iam_pb.PutIdentityResponse{}, nil
}

func (c *s3Cache) RemoveIdentity(_ context.Context, req *iam_pb.RemoveIdentityRequest) (*iam_pb.RemoveIdentityResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.users, req.Username)
	return &iam_pb.RemoveIdentityResponse{}, nil
}

func (c *s3Cache) PutGroup(ctx context.Context, req *iam_pb.PutGroupRequest) (*iam_pb.PutGroupResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.groups[req.Group.Name] = c.groupNow(ctx, req.Group)
	return &iam_pb.PutGroupResponse{}, nil
}

func (c *s3Cache) RemoveGroup(_ context.Context, req *iam_pb.RemoveGroupRequest) (*iam_pb.RemoveGroupResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.groups, req.GroupName)
	return &iam_pb.RemoveGroupResponse{}, nil
}

func (c *s3Cache) PutPolicy(_ context.Context, req *iam_pb.PutPolicyRequest) (*iam_pb.PutPolicyResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.policies[req.Name] = req.Content
	return &iam_pb.PutPolicyResponse{}, nil
}

func (c *s3Cache) DeletePolicy(_ context.Context, req *iam_pb.DeletePolicyRequest) (*iam_pb.DeletePolicyResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.policies, req.Name)
	return &iam_pb.DeletePolicyResponse{}, nil
}

// checkUpToDate compares what the server was told with what is stored.
func (c *s3Cache) checkUpToDate(t *testing.T, after string) {
	t.Helper()
	ctx := context.Background()
	config, err := c.store.LoadConfiguration(ctx)
	require.NoError(t, err)
	users, groups, policies := map[string]string{}, map[string]string{}, map[string]string{}
	for _, user := range config.Identities {
		users[user.Name] = c.userNow(ctx, user)
	}
	names, err := c.store.ListGroups(ctx)
	require.NoError(t, err)
	for _, name := range names {
		group, err := c.store.GetGroup(ctx, name)
		require.NoError(t, err)
		groups[name] = c.groupNow(ctx, group)
	}
	stored, err := c.store.GetPolicies(ctx)
	require.NoError(t, err)
	for name, document := range stored {
		content, err := json.Marshal(document)
		require.NoError(t, err)
		policies[name] = string(content)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	assert.Equal(t, users, c.users, "users after %s", after)
	assert.Equal(t, groups, c.groups, "groups after %s", after)
	assert.Equal(t, policies, c.policies, "policies after %s", after)
}

// startS3Cache returns a cluster whose S3 server is an s3Cache, and a store that tells it of changes.
func startS3Cache(t *testing.T) (*s3Cluster, *s3Cache, *credential.PropagatingCredentialStore) {
	servers, store := startS3Cluster(t)
	cache := &s3Cache{store: servers.store, users: map[string]string{}, groups: map[string]string{}, policies: map[string]string{}}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := grpc.NewServer()
	s3_pb.RegisterSeaweedS3IamCacheServer(grpcServer, cache)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)
	servers.address = listener.Addr().String()
	return servers, cache, store
}

func policyFor(action string) policy_engine.PolicyDocument {
	return policy_engine.PolicyDocument{Version: "2012-10-17", Statement: []policy_engine.PolicyStatement{{
		Effect: policy_engine.PolicyEffectAllow, Action: policy_engine.NewStringOrStringSlice(action), Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::b/*"),
	}}}
}

func accountOf(user string, disabled bool) *iam_pb.ServiceAccount {
	return &iam_pb.ServiceAccount{Id: "sa:alice:1", ParentUser: user, Disabled: disabled, Credential: &iam_pb.Credential{AccessKey: "SAKEY", SecretKey: "s"}}
}

// Every method that writes what the S3 servers decide by tells them of it.
func TestEveryChangeReachesTheS3Servers(t *testing.T) {
	_, cache, s := startS3Cache(t)
	ctx := context.Background()
	steps := []struct {
		method string
		change func() error
	}{
		{"CreateUser", func() error { return s.CreateUser(ctx, &iam_pb.Identity{Name: "alice", Actions: []string{"Read"}}) }},
		{"CreateUser", func() error { return s.CreateUser(ctx, &iam_pb.Identity{Name: "bob"}) }},
		{"CreatePolicy", func() error { return s.CreatePolicy(ctx, "p", policyFor("s3:GetObject")) }},
		{"CreatePolicyWithDetails", func() error {
			return s.CreatePolicyWithDetails(ctx, "q", policyFor("s3:GetObject"), credential.PolicyDetails{Description: "d"})
		}},
		{"UpdatePolicy", func() error { return s.UpdatePolicy(ctx, "p", policyFor("s3:ListBucket")) }},
		{"PutPolicy", func() error { return s.PutPolicy(ctx, "p", policyFor("s3:PutObject")) }},
		{"AttachUserPolicy", func() error { return s.AttachUserPolicy(ctx, "alice", "p") }},
		{"DetachUserPolicy", func() error { return s.DetachUserPolicy(ctx, "alice", "p") }},
		{"DeletePolicy", func() error { return s.DeletePolicy(ctx, "p") }},
		{"CreateAccessKey", func() error {
			return s.CreateAccessKey(ctx, "alice", &iam_pb.Credential{AccessKey: "KEY", SecretKey: "s"})
		}},
		{"DeleteAccessKey", func() error { return s.DeleteAccessKey(ctx, "alice", "KEY") }},
		{"PutUserInlinePolicy", func() error { return s.PutUserInlinePolicy(ctx, "alice", "in", policyFor("s3:GetObject")) }},
		{"DeleteUserInlinePolicy", func() error { return s.DeleteUserInlinePolicy(ctx, "alice", "in") }},
		{"ChangeUser", func() error {
			return s.ChangeUser(ctx, "alice", func(user *iam_pb.Identity) error { user.Disabled = true; return nil })
		}},
		{"CreateServiceAccount", func() error { return s.CreateServiceAccount(ctx, accountOf("alice", false)) }},
		{"UpdateServiceAccount", func() error { return s.UpdateServiceAccount(ctx, "sa:alice:1", accountOf("alice", true)) }},
		{"UpdateServiceAccount", func() error { return s.UpdateServiceAccount(ctx, "sa:alice:1", accountOf("alice", false)) }},
		{"UpdateServiceAccount", func() error { return s.UpdateServiceAccount(ctx, "sa:alice:1", accountOf("bob", false)) }},
		{"DeleteServiceAccount", func() error { return s.DeleteServiceAccount(ctx, "sa:alice:1") }},
		{"UpdateUser", func() error { return s.UpdateUser(ctx, "alice", &iam_pb.Identity{Name: "carol"}) }},
		{"CreateGroup", func() error { return s.CreateGroup(ctx, &iam_pb.Group{Name: "ops", Members: []string{"bob"}}) }},
		{"PutGroupInlinePolicy", func() error { return s.PutGroupInlinePolicy(ctx, "ops", "in", policyFor("s3:GetObject")) }},
		{"DeleteGroupInlinePolicy", func() error { return s.DeleteGroupInlinePolicy(ctx, "ops", "in") }},
		{"UpdateGroup", func() error { return s.UpdateGroup(ctx, &iam_pb.Group{Name: "ops", Disabled: true}) }},
		{"ChangeGroup", func() error {
			return s.ChangeGroup(ctx, "ops", func(group *iam_pb.Group) error { group.Members = nil; return nil })
		}},
		{"DeleteGroup", func() error { return s.DeleteGroup(ctx, "ops") }},
		{"DeleteUser", func() error { return s.DeleteUser(ctx, "carol") }},
	}
	covered := map[string]bool{
		"SaveConfiguration":   true, // TestASavedConfigurationReachesTheS3Servers
		"ChangePolicyDetails": true, // the S3 servers do not use them
	}
	for _, step := range steps {
		require.NoError(t, step.change(), step.method)
		cache.checkUpToDate(t, step.method)
		covered[step.method] = true
	}
	methods := reflect.TypeFor[*credential.PropagatingCredentialStore]()
	for i := range methods.NumMethod() {
		name := methods.Method(i).Name
		for _, verb := range []string{"Create", "Put", "Update", "Change", "Delete", "Remove", "Attach", "Detach", "Save", "Rename"} {
			if strings.HasPrefix(name, verb) {
				assert.True(t, covered[name], "%s is not tested", name)
			}
		}
	}
}

// Another server changes the same thing while this one looks for the S3 servers.
func TestTheS3ServersAreToldWhatIsStoredByThen(t *testing.T) {
	ctx := context.Background()
	admin := &iam_pb.Identity{Name: "alice", Actions: []string{"Admin"}}
	for name, test := range map[string]struct {
		change, meanwhile func(s credential.CredentialStore) error
	}{
		"changed user": {
			func(s credential.CredentialStore) error { return s.UpdateUser(ctx, "alice", admin) },
			func(s credential.CredentialStore) error {
				return s.UpdateUser(ctx, "alice", &iam_pb.Identity{Name: "alice"})
			},
		},
		"deleted user": {
			func(s credential.CredentialStore) error { return s.UpdateUser(ctx, "alice", admin) },
			func(s credential.CredentialStore) error { return s.DeleteUser(ctx, "alice") },
		},
		"new user": {
			func(s credential.CredentialStore) error { return s.DeleteUser(ctx, "alice") },
			func(s credential.CredentialStore) error { return s.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}) },
		},
		"deleted group": {
			func(s credential.CredentialStore) error {
				return s.UpdateGroup(ctx, &iam_pb.Group{Name: "ops", Members: []string{"alice"}})
			},
			func(s credential.CredentialStore) error { return s.DeleteGroup(ctx, "ops") },
		},
		"changed policy": {
			func(s credential.CredentialStore) error { return s.PutPolicy(ctx, "p", policyFor("s3:*")) },
			func(s credential.CredentialStore) error { return s.PutPolicy(ctx, "p", policyFor("s3:GetObject")) },
		},
		"deleted policy": {
			func(s credential.CredentialStore) error { return s.PutPolicy(ctx, "p", policyFor("s3:*")) },
			func(s credential.CredentialStore) error { return s.DeletePolicy(ctx, "p") },
		},
		"configuration": {
			func(s credential.CredentialStore) error {
				config, err := s.LoadConfiguration(ctx)
				if err != nil {
					return err
				}
				return s.SaveConfiguration(ctx, config)
			},
			func(s credential.CredentialStore) error { return s.DeleteUser(ctx, "alice") },
		},
	} {
		t.Run(name, func(t *testing.T) {
			servers, cache, s := startS3Cache(t)
			require.NoError(t, s.CreateUser(ctx, admin))
			require.NoError(t, s.CreateGroup(ctx, &iam_pb.Group{Name: "ops"}))
			require.NoError(t, s.PutPolicy(ctx, "p", policyFor("s3:ListBucket")))
			servers.onListing = func() { assert.NoError(t, test.meanwhile(servers.store)) }
			require.NoError(t, test.change(s))
			cache.checkUpToDate(t, name)
		})
	}
}

// A user that an S3 server does not take does not keep it from hearing of the others.
func TestASavedConfigurationReachesTheS3Servers(t *testing.T) {
	_, cache, s := startS3Cache(t)
	ctx := context.Background()
	for _, name := range []string{"alice", "bob", "carol"} {
		require.NoError(t, s.CreateUser(ctx, &iam_pb.Identity{Name: name, Actions: []string{"Admin"}}))
		require.NoError(t, s.CreateGroup(ctx, &iam_pb.Group{Name: name, Members: []string{name}}))
	}
	cache.refused = "alice"
	require.NoError(t, s.SaveConfiguration(ctx, &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice", Actions: []string{"Admin"}}, {Name: "bob"}},
		Groups:     []*iam_pb.Group{{Name: "alice"}},
	}))
	// What is stored of alice did not change.
	cache.checkUpToDate(t, "SaveConfiguration")
}

// unreadableStore cannot be read once a change was written.
type unreadableStore struct {
	credential.CredentialStore
	err error
}

func (s *unreadableStore) GetUser(ctx context.Context, name string) (*iam_pb.Identity, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.CredentialStore.GetUser(ctx, name)
}

func (s *unreadableStore) GetGroup(ctx context.Context, name string) (*iam_pb.Group, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.CredentialStore.GetGroup(ctx, name)
}

func (s *unreadableStore) GetPolicy(ctx context.Context, name string) (*policy_engine.PolicyDocument, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.CredentialStore.GetPolicy(ctx, name)
}

func (s *unreadableStore) GetServiceAccount(context.Context, string) (*iam_pb.ServiceAccount, error) {
	return nil, errors.New("cannot be read")
}

func TestADeleteReachesTheS3ServersWhenTheStoreCannotBeRead(t *testing.T) {
	_, cache, s := startS3Cache(t)
	ctx := context.Background()
	store := &unreadableStore{CredentialStore: s.CredentialStore}
	s.CredentialStore = store
	require.NoError(t, s.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	require.NoError(t, s.CreateServiceAccount(ctx, accountOf("alice", false)))
	require.NoError(t, s.DeleteServiceAccount(ctx, "sa:alice:1"))
	cache.checkUpToDate(t, "DeleteServiceAccount")
	require.NoError(t, s.CreateGroup(ctx, &iam_pb.Group{Name: "ops"}))
	require.NoError(t, s.PutPolicy(ctx, "p", policyFor("s3:*")))
	store.err = errors.New("cannot be read")
	require.NoError(t, s.DeleteUser(ctx, "alice"))
	require.NoError(t, s.DeleteGroup(ctx, "ops"))
	require.NoError(t, s.DeletePolicy(ctx, "p"))
	cache.checkUpToDate(t, "the deletes")
}

func TestAChangeReachesTheS3ServersWhenTheClientLeaves(t *testing.T) {
	servers, cache, s := startS3Cache(t)
	require.NoError(t, s.CreateUser(context.Background(), &iam_pb.Identity{Name: "alice"}))
	ctx, leave := context.WithCancel(context.Background())
	servers.onListing = leave
	require.NoError(t, s.DeleteUser(ctx, "alice"))
	cache.checkUpToDate(t, "DeleteUser")
}

// nilRefusingStore refuses a record that is missing, as the Postgres store does.
type nilRefusingStore struct{ credential.CredentialStore }

func (nilRefusingStore) GetServiceAccount(context.Context, string) (*iam_pb.ServiceAccount, error) {
	return nil, credential.ErrServiceAccountNotFound
}

func (nilRefusingStore) UpdateServiceAccount(_ context.Context, _ string, sa *iam_pb.ServiceAccount) error {
	if sa == nil {
		return errors.New("service account is nil")
	}
	return nil
}

func TestTheStoreRefusesAMissingRecord(t *testing.T) {
	store := credential.NewPropagatingCredentialStore(nilRefusingStore{}, nil, nil)
	require.ErrorContains(t, store.UpdateServiceAccount(t.Context(), "sa", nil), "is nil")
}
