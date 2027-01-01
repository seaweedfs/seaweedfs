package weed_server

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const stsTestTrust = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` +
	`"Principal":{"Federated":"https://oidc.example"},"Action":["sts:AssumeRoleWithWebIdentity"],` +
	`"Condition":{"StringEquals":{"oidc:sub":"spiffe://example.org/ns/app/sa/app"}}}]}`

func newSTSTestServer(t *testing.T) (*IamGrpcServer, context.Context, *integration.MemoryOIDCProviderStore, *integration.MemoryRoleStore) {
	t.Helper()
	s := newTestIamGrpcServer(t)
	providers, roles := integration.NewMemoryOIDCProviderStore(), integration.NewMemoryRoleStore()
	s.SetSTSStores(providers, roles)
	doc := policy_engine.PolicyDocument{Version: "2012-10-17", Statement: []policy_engine.PolicyStatement{{
		Effect:   policy_engine.PolicyEffectAllow,
		Action:   policy_engine.NewStringOrStringSlice("s3:GetObject"),
		Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::bucket/*"),
	}}}
	require.NoError(t, s.credentialManager.PutPolicy(context.Background(), "read-bucket", doc))
	ctx := ctxWithBearer(string(security.GenJwtForFilerAdmin(security.SigningKey(testIamSigningKey), 60)))
	return s, ctx, providers, roles
}

func requireCode(t *testing.T, err error, code codes.Code) {
	t.Helper()
	require.Error(t, err, "expected %s", code)
	assert.Equal(t, code, status.Code(err), "error: %v", err)
}

func TestIamGrpc_OIDCProviderPutGetListDelete(t *testing.T) {
	s, ctx, _, _ := newSTSTestServer(t)
	put, err := s.PutOIDCProvider(ctx, &iam_pb.PutOIDCProviderRequest{
		IssuerUrl: "https://oidc.example", ClientIds: []string{"aud"}, AccountId: "111122223333",
	})
	require.NoError(t, err)
	assert.Equal(t, "arn:aws:iam::111122223333:oidc-provider/oidc.example", put.Arn)

	got, err := s.GetOIDCProvider(ctx, &iam_pb.GetOIDCProviderRequest{IssuerUrl: "https://oidc.example", AccountId: "111122223333"})
	require.NoError(t, err)
	assert.Equal(t, []string{"aud"}, got.Provider.ClientIds)

	list, err := s.ListOIDCProviders(ctx, &iam_pb.ListOIDCProvidersRequest{})
	require.NoError(t, err)
	require.Len(t, list.Providers, 1)

	_, err = s.DeleteOIDCProvider(ctx, &iam_pb.DeleteOIDCProviderRequest{IssuerUrl: "https://oidc.example", AccountId: "111122223333"})
	require.NoError(t, err)
	_, err = s.GetOIDCProvider(ctx, &iam_pb.GetOIDCProviderRequest{IssuerUrl: "https://oidc.example", AccountId: "111122223333"})
	requireCode(t, err, codes.NotFound)
	_, err = s.DeleteOIDCProvider(ctx, &iam_pb.DeleteOIDCProviderRequest{IssuerUrl: "https://oidc.example", AccountId: "111122223333"})
	requireCode(t, err, codes.NotFound)
}

// Put replaces what the request carries and keeps what it cannot express.
func TestIamGrpc_PutOIDCProviderKeepsWhatTheRequestCannotCarry(t *testing.T) {
	s, ctx, providers, _ := newSTSTestServer(t)
	created := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	arn, err := integration.DeriveOIDCProviderARN("", "https://oidc.example")
	require.NoError(t, err)
	require.NoError(t, providers.StoreProvider(context.Background(), "", &integration.OIDCProviderRecord{
		ARN: arn, URL: "https://oidc.example", ClientIDs: []string{"old"},
		Tags: map[string]string{"team": "infra"}, PolicyClaim: "policy", CreatedAt: created,
	}))

	_, err = s.PutOIDCProvider(ctx, &iam_pb.PutOIDCProviderRequest{IssuerUrl: "https://oidc.example", ClientIds: []string{"new"}})
	require.NoError(t, err)
	rec, err := providers.GetProviderByARN(context.Background(), "", arn)
	require.NoError(t, err)
	assert.Equal(t, []string{"new"}, rec.ClientIDs)
	assert.Equal(t, map[string]string{"team": "infra"}, rec.Tags)
	assert.Equal(t, "policy", rec.PolicyClaim)
	assert.True(t, rec.CreatedAt.Equal(created))
}

func TestIamGrpc_RolePutGetListDelete(t *testing.T) {
	s, ctx, _, roles := newSTSTestServer(t)
	put, err := s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{
		RoleName: "app", TrustPolicy: stsTestTrust, AttachedPolicies: []string{"read-bucket"}, MaxSessionDuration: 3600,
	}})
	require.NoError(t, err)
	assert.Equal(t, "arn:aws:iam:::role/app", put.RoleArn)

	stored, err := roles.GetRole(context.Background(), "", "app")
	require.NoError(t, err)
	assert.Equal(t, []string{"read-bucket"}, stored.AttachedPolicies)
	assert.False(t, stored.CreatedAt.IsZero())

	got, err := s.GetRole(ctx, &iam_pb.GetRoleRequest{RoleName: "app"})
	require.NoError(t, err)
	assert.Contains(t, got.Role.TrustPolicy, "spiffe://example.org/ns/app/sa/app")

	// Replacing keeps CreatedAt, and the inline policies and the tags, which it has no fields for.
	inline := map[string]*policy.PolicyDocument{"p": {Version: "2012-10-17", Statement: []policy.Statement{{
		Effect: "Deny", Action: []string{"s3:*"}, Resource: []string{"arn:aws:s3:::secret/*"},
	}}}}
	require.NoError(t, roles.UpdateRole(context.Background(), "", "app", func(role *integration.RoleDefinition) (*integration.RoleDefinition, error) {
		role.InlinePolicies = inline
		role.Tags = []*iam_pb.UserTag{{Key: "team", Value: "infra"}}
		return role, nil
	}))
	_, err = s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "app", TrustPolicy: stsTestTrust}})
	require.NoError(t, err)
	replaced, err := roles.GetRole(context.Background(), "", "app")
	require.NoError(t, err)
	assert.True(t, replaced.CreatedAt.Equal(stored.CreatedAt))
	assert.Empty(t, replaced.AttachedPolicies)
	assert.Equal(t, inline, replaced.InlinePolicies)
	require.Len(t, replaced.Tags, 1)
	assert.Equal(t, "infra", replaced.Tags[0].Value)
	assert.NotEmpty(t, stored.RoleId, "a created role has an ID")
	assert.Equal(t, stored.RoleId, replaced.RoleId, "replacing a role changed its ID")

	list, err := s.ListRoles(ctx, &iam_pb.ListRolesRequest{})
	require.NoError(t, err)
	require.Len(t, list.Roles, 1)

	_, err = s.DeleteRole(ctx, &iam_pb.DeleteRoleRequest{RoleName: "app"})
	require.NoError(t, err)
	_, err = s.GetRole(ctx, &iam_pb.GetRoleRequest{RoleName: "app"})
	requireCode(t, err, codes.NotFound)
	_, err = s.DeleteRole(ctx, &iam_pb.DeleteRoleRequest{RoleName: "app"})
	requireCode(t, err, codes.NotFound)

	_, err = s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "app", TrustPolicy: stsTestTrust}})
	require.NoError(t, err)
	recreated, err := roles.GetRole(context.Background(), "", "app")
	require.NoError(t, err)
	assert.NotEqual(t, stored.RoleId, recreated.RoleId, "a role created again under a deleted role's name reuses its ID")
	assert.Empty(t, recreated.InlinePolicies)
	assert.Empty(t, recreated.Tags)
}

// Replacing a role that was stored with another form of ARN does not rename it.
func TestIamGrpc_PutRoleKeepsTheStoredArn(t *testing.T) {
	s, ctx, _, roles := newSTSTestServer(t)
	const arn = "arn:aws:iam::role/app"
	for _, roleArn := range []string{arn, ""} {
		put, err := s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "app", RoleArn: roleArn, TrustPolicy: stsTestTrust}})
		require.NoError(t, err)
		assert.Equal(t, arn, put.RoleArn)
		stored, err := roles.GetRole(context.Background(), "", "app")
		require.NoError(t, err)
		assert.Equal(t, arn, stored.RoleArn)
	}
}

func TestIamGrpc_STSRefusals(t *testing.T) {
	s, ctx, _, _ := newSTSTestServer(t)
	cases := []struct {
		name string
		call func() error
		code codes.Code
	}{
		{"provider without client IDs", func() error {
			_, err := s.PutOIDCProvider(ctx, &iam_pb.PutOIDCProviderRequest{IssuerUrl: "https://oidc.example"})
			return err
		}, codes.InvalidArgument},
		{"provider with bad thumbprint", func() error {
			_, err := s.PutOIDCProvider(ctx, &iam_pb.PutOIDCProviderRequest{IssuerUrl: "https://oidc.example", ClientIds: []string{"a"}, Thumbprints: []string{"nope"}})
			return err
		}, codes.InvalidArgument},
		{"role without trust policy", func() error {
			_, err := s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "app"}})
			return err
		}, codes.InvalidArgument},
		{"role with malformed trust policy", func() error {
			_, err := s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "app", TrustPolicy: "{"}})
			return err
		}, codes.InvalidArgument},
		{"role with a misspelt condition", func() error {
			_, err := s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "app", TrustPolicy: strings.Replace(stsTestTrust, `"Condition"`, `"Conditions"`, 1)}})
			return err
		}, codes.InvalidArgument},
		{"policy with a misspelt condition", func() error {
			_, err := s.PutPolicy(ctx, &iam_pb.PutPolicyRequest{Name: "p", Content: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*","Conditions":{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}}]}`})
			return err
		}, codes.InvalidArgument},
		{"policy without a version", func() error {
			_, err := s.PutPolicy(ctx, &iam_pb.PutPolicyRequest{Name: "p", Content: `{"Statement":[{"Effect":"Deny","Action":"s3:DeleteObject","Resource":"*"}]}`})
			return err
		}, codes.InvalidArgument},
		{"policy without an action", func() error {
			_, err := s.PutPolicy(ctx, &iam_pb.PutPolicyRequest{Name: "p", Content: `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":null,"Resource":"*"}]}`})
			return err
		}, codes.InvalidArgument},
		{"role with session out of bounds", func() error {
			_, err := s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "app", TrustPolicy: stsTestTrust, MaxSessionDuration: 60}})
			return err
		}, codes.InvalidArgument},
		{"role name leaving the role store", func() error {
			_, err := s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "../identities/admin", TrustPolicy: stsTestTrust}})
			return err
		}, codes.InvalidArgument},
		{"role over the policy quota", func() error {
			policies := make([]string, integration.MaxManagedPoliciesPerRole+1)
			for i := range policies {
				policies[i] = "read-bucket"
			}
			_, err := s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "app", TrustPolicy: stsTestTrust, AttachedPolicies: policies}})
			return err
		}, codes.InvalidArgument},
		{"role whose ARN names another role", func() error {
			_, err := s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "app", RoleArn: "arn:aws:iam::role/admin", TrustPolicy: stsTestTrust}})
			return err
		}, codes.InvalidArgument},
		{"role whose ARN is not a role ARN", func() error {
			_, err := s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "app", RoleArn: "arn:aws:iam::user/app", TrustPolicy: stsTestTrust}})
			return err
		}, codes.InvalidArgument},
		{"role attaching a missing policy", func() error {
			_, err := s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "app", TrustPolicy: stsTestTrust, AttachedPolicies: []string{"nope"}}})
			return err
		}, codes.NotFound},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { requireCode(t, tc.call(), tc.code) })
	}
}

type unreadableProviders struct {
	*integration.MemoryOIDCProviderStore
}

func (unreadableProviders) GetProviderByARN(context.Context, string, string) (*integration.OIDCProviderRecord, error) {
	return nil, errors.New("lookup OIDC provider: filer unavailable")
}

// UpdateProvider reads the record first, as the filer store's does.
func (unreadableProviders) UpdateProvider(context.Context, string, string, integration.OIDCProviderUpdate) error {
	return errors.New("lookup OIDC provider: filer unavailable")
}

type unreadableRoles struct{ *integration.MemoryRoleStore }

func (unreadableRoles) GetRole(context.Context, string, string) (*integration.RoleDefinition, error) {
	return nil, errors.New("lookup role: filer unavailable")
}

// UpdateRole reads the role first, as the filer store's does.
func (unreadableRoles) UpdateRole(context.Context, string, string, integration.RoleUpdate) error {
	return errors.New("lookup role: filer unavailable")
}

// An unreadable store is not an absent entry: Put must not write over what it
// could not see (a config-file entry included), and Delete must not report
// success.
func TestIamGrpc_UnreadableStoreIsUnavailableNotAbsent(t *testing.T) {
	s, ctx, _, _ := newSTSTestServer(t)
	providers, roles := unreadableProviders{integration.NewMemoryOIDCProviderStore()}, unreadableRoles{integration.NewMemoryRoleStore()}
	s.SetSTSStores(providers, roles)

	_, err := s.PutOIDCProvider(ctx, &iam_pb.PutOIDCProviderRequest{IssuerUrl: "https://oidc.example", ClientIds: []string{"aud"}})
	requireCode(t, err, codes.Unavailable)
	_, err = s.DeleteOIDCProvider(ctx, &iam_pb.DeleteOIDCProviderRequest{IssuerUrl: "https://oidc.example"})
	requireCode(t, err, codes.Unavailable)
	_, err = s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "app", TrustPolicy: stsTestTrust}})
	requireCode(t, err, codes.Unavailable)
	_, err = s.DeleteRole(ctx, &iam_pb.DeleteRoleRequest{RoleName: "app"})
	requireCode(t, err, codes.Unavailable)

	recs, err := providers.ListProviders(context.Background(), "")
	require.NoError(t, err)
	assert.Empty(t, recs, "PutOIDCProvider wrote through a store it could not read")
	names, err := roles.ListRoles(context.Background(), "")
	require.NoError(t, err)
	assert.Empty(t, names, "PutRole wrote through a store it could not read")
}

func TestIamGrpc_STSRPCsWithoutStoresAreFailedPrecondition(t *testing.T) {
	s := newTestIamGrpcServer(t)
	ctx := ctxWithBearer(string(security.GenJwtForFilerAdmin(security.SigningKey(testIamSigningKey), 60)))
	_, err := s.ListOIDCProviders(ctx, &iam_pb.ListOIDCProvidersRequest{})
	requireCode(t, err, codes.FailedPrecondition)
	_, err = s.ListRoles(ctx, &iam_pb.ListRolesRequest{})
	requireCode(t, err, codes.FailedPrecondition)
}

func TestIamGrpc_STSRPCsRequireAuth(t *testing.T) {
	s, _, _, _ := newSTSTestServer(t)
	ctx := context.Background()
	calls := map[string]func() error{
		"PutOIDCProvider": func() error { _, err := s.PutOIDCProvider(ctx, &iam_pb.PutOIDCProviderRequest{}); return err },
		"GetOIDCProvider": func() error { _, err := s.GetOIDCProvider(ctx, &iam_pb.GetOIDCProviderRequest{}); return err },
		"DeleteOIDCProvider": func() error {
			_, err := s.DeleteOIDCProvider(ctx, &iam_pb.DeleteOIDCProviderRequest{})
			return err
		},
		"ListOIDCProviders": func() error { _, err := s.ListOIDCProviders(ctx, &iam_pb.ListOIDCProvidersRequest{}); return err },
		"PutRole":           func() error { _, err := s.PutRole(ctx, &iam_pb.PutRoleRequest{}); return err },
		"GetRole":           func() error { _, err := s.GetRole(ctx, &iam_pb.GetRoleRequest{}); return err },
		"DeleteRole":        func() error { _, err := s.DeleteRole(ctx, &iam_pb.DeleteRoleRequest{}); return err },
		"ListRoles":         func() error { _, err := s.ListRoles(ctx, &iam_pb.ListRolesRequest{}); return err },
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) { requireCode(t, call(), codes.Unauthenticated) })
	}
}

func TestIamGrpc_DeletePolicyAttachedToARoleIsRefused(t *testing.T) {
	s, ctx, _, _ := newSTSTestServer(t)
	_, err := s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{
		RoleName: "app", TrustPolicy: stsTestTrust, AttachedPolicies: []string{"read-bucket"},
	}})
	require.NoError(t, err)

	_, err = s.DeletePolicy(ctx, &iam_pb.DeletePolicyRequest{Name: "read-bucket"})
	requireCode(t, err, codes.FailedPrecondition)

	_, err = s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "app", TrustPolicy: stsTestTrust}})
	require.NoError(t, err)
	_, err = s.DeletePolicy(ctx, &iam_pb.DeletePolicyRequest{Name: "read-bucket"})
	assert.NoError(t, err, "a policy no role attaches could not be deleted")
}

func TestIamGrpc_DeletePolicyAttachedToAUserOrGroupIsRefused(t *testing.T) {
	s, ctx, _, _ := newSTSTestServer(t)
	cm := s.credentialManager
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	t.Cleanup(func() { assert.NoError(t, cm.DeleteUser(ctx, "alice")) }) // the tests share the memory store
	require.NoError(t, cm.AttachUserPolicy(ctx, "alice", "read-bucket"))
	require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "readers", PolicyNames: []string{"read-bucket"}}))

	_, err := s.DeletePolicy(ctx, &iam_pb.DeletePolicyRequest{Name: "read-bucket"})
	requireCode(t, err, codes.FailedPrecondition)
	require.NoError(t, cm.DetachUserPolicy(ctx, "alice", "read-bucket"))
	_, err = s.DeletePolicy(ctx, &iam_pb.DeletePolicyRequest{Name: "read-bucket"})
	requireCode(t, err, codes.FailedPrecondition)
	require.NoError(t, cm.DeleteGroup(ctx, "readers"))
	_, err = s.DeletePolicy(ctx, &iam_pb.DeletePolicyRequest{Name: "read-bucket"})
	require.NoError(t, err)
}

func TestIamGrpc_PutOIDCProviderRequiresHTTPSExceptOnLoopback(t *testing.T) {
	s, ctx, _, _ := newSTSTestServer(t)
	for issuer, ok := range map[string]bool{
		"https://oidc.example":              true,
		"http://localhost:8080":             true,
		"http://127.0.0.1:18999":            true,
		"http://[::1]:8080":                 true,
		"http://oidc.example":               false,
		"http://10.0.0.5":                   false,
		"ftp://oidc.example":                false,
		"http://localhost.attacker.example": false,
		"http://LOCALHOST:8080":             true,
		"https://oidc.example?x=1":          false,
		"https://oidc.example?":             false,
		"https://oidc.example#frag":         false,
		"https://user@oidc.example":         false,
	} {
		_, err := s.PutOIDCProvider(ctx, &iam_pb.PutOIDCProviderRequest{IssuerUrl: issuer, ClientIds: []string{"aud"}})
		if ok {
			assert.NoError(t, err, issuer)
		} else {
			requireCode(t, err, codes.InvalidArgument)
		}
	}
}

// Without an admin signing key the IAM service accepts any caller. Users and
// policies keep that opt-in behaviour, but the OIDC provider and role RPCs
// grant STS access outright, so they refuse to run unauthenticated.
// The store gates check the token against the same key snapshot as the
// empty-key refusal, so a reload that sets the key cannot pass a call that
// carries no token.
func TestIamGrpc_STSStoreGatesCheckTheToken(t *testing.T) {
	s, ctx, _, _ := newSTSTestServer(t)
	_, err := s.requireOIDCProviderStore(context.Background())
	requireCode(t, err, codes.Unauthenticated)
	_, err = s.requireRoleStore(context.Background())
	requireCode(t, err, codes.Unauthenticated)
	_, err = s.requireOIDCProviderStore(ctx)
	require.NoError(t, err)
	_, err = s.requireRoleStore(ctx)
	require.NoError(t, err)
}

func TestIamGrpc_STSRPCsRefuseAnUnauthenticatedService(t *testing.T) {
	cm, err := credential.NewCredentialManager(credential.StoreTypeMemory, nil, "")
	require.NoError(t, err)
	s := NewIamGrpcServer(cm, security.NewGuard(nil, "", 0, "", 0, "", ""))
	s.SetSTSStores(integration.NewMemoryOIDCProviderStore(), integration.NewMemoryRoleStore())
	ctx := context.Background()
	calls := map[string]func() error{
		"PutOIDCProvider": func() error {
			_, err := s.PutOIDCProvider(ctx, &iam_pb.PutOIDCProviderRequest{IssuerUrl: "https://oidc.example", ClientIds: []string{"aud"}})
			return err
		},
		"GetOIDCProvider": func() error {
			_, err := s.GetOIDCProvider(ctx, &iam_pb.GetOIDCProviderRequest{IssuerUrl: "https://oidc.example"})
			return err
		},
		"DeleteOIDCProvider": func() error {
			_, err := s.DeleteOIDCProvider(ctx, &iam_pb.DeleteOIDCProviderRequest{IssuerUrl: "https://oidc.example"})
			return err
		},
		"ListOIDCProviders": func() error { _, err := s.ListOIDCProviders(ctx, &iam_pb.ListOIDCProvidersRequest{}); return err },
		"PutRole": func() error {
			_, err := s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "app", TrustPolicy: stsTestTrust}})
			return err
		},
		"GetRole":    func() error { _, err := s.GetRole(ctx, &iam_pb.GetRoleRequest{RoleName: "app"}); return err },
		"DeleteRole": func() error { _, err := s.DeleteRole(ctx, &iam_pb.DeleteRoleRequest{RoleName: "app"}); return err },
		"ListRoles":  func() error { _, err := s.ListRoles(ctx, &iam_pb.ListRolesRequest{}); return err },
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) { requireCode(t, call(), codes.FailedPrecondition) })
	}

	// Users keep the service's opt-in auth.
	_, err = s.ListUsers(ctx, &iam_pb.ListUsersRequest{})
	assert.NoError(t, err)
}

// deletedDuringPutRoles has UpdateRole behave as the filer store's does when
// a DeleteRole lands between its read and its write: the conditional write
// fails, and the update is applied again to the role as it now is — absent.
type deletedDuringPutRoles struct {
	*integration.MemoryRoleStore
	earlier *integration.RoleDefinition
}

// GetRole is a read made before the delete landed.
func (s deletedDuringPutRoles) GetRole(context.Context, string, string) (*integration.RoleDefinition, error) {
	return s.earlier, nil
}

func (s deletedDuringPutRoles) UpdateRole(ctx context.Context, addr, name string, update integration.RoleUpdate) error {
	if _, err := update(s.earlier); err != nil { // the write that loses to the delete
		return err
	}
	next, err := update(nil)
	if err != nil {
		return err
	}
	return s.MemoryRoleStore.StoreRole(ctx, addr, name, next)
}

// A PutRole racing a DeleteRole must not write the deleted role back under
// its old ID, which would revive the deleted role's sessions.
func TestIamGrpc_PutRoleRacingADeleteDoesNotReviveTheOldRoleID(t *testing.T) {
	s, ctx, providers, _ := newSTSTestServer(t)
	store := deletedDuringPutRoles{MemoryRoleStore: integration.NewMemoryRoleStore(), earlier: &integration.RoleDefinition{RoleName: "app", RoleId: "AROA-DELETED"}}
	s.SetSTSStores(providers, store)

	_, err := s.PutRole(ctx, &iam_pb.PutRoleRequest{Role: &iam_pb.Role{RoleName: "app", TrustPolicy: stsTestTrust}})
	require.NoError(t, err)
	role, err := store.MemoryRoleStore.GetRole(context.Background(), "", "app")
	require.NoError(t, err)
	assert.NotEqual(t, "AROA-DELETED", role.RoleId, "the deleted role's ID was written back")
	assert.NotEmpty(t, role.RoleId)
}

// replacedDuringDeleteRoles has UpdateRole behave as the filer store's does
// when a PutRole replaces the role between the delete's read and its write:
// the conditional delete fails and the update runs again on the replacement.
type replacedDuringDeleteRoles struct {
	*integration.MemoryRoleStore
	earlier *integration.RoleDefinition
}

func (s replacedDuringDeleteRoles) UpdateRole(ctx context.Context, addr, name string, update integration.RoleUpdate) error {
	if _, err := update(s.earlier); err != nil { // the delete that loses to the PutRole
		return err
	}
	return s.MemoryRoleStore.UpdateRole(ctx, addr, name, update)
}

// A DeleteRole racing a PutRole does not delete the definition the PutRole
// wrote: it is refused as Aborted, and the caller decides again.
func TestIamGrpc_DeleteRoleDoesNotDeleteARoleReplacedMeanwhile(t *testing.T) {
	s, ctx, providers, _ := newSTSTestServer(t)
	store := replacedDuringDeleteRoles{MemoryRoleStore: integration.NewMemoryRoleStore(), earlier: &integration.RoleDefinition{RoleName: "app", RoleId: "AROA-OLD"}}
	require.NoError(t, store.StoreRole(context.Background(), "", "app", &integration.RoleDefinition{RoleName: "app", RoleId: "AROA-NEW"}))
	s.SetSTSStores(providers, store)

	_, err := s.DeleteRole(ctx, &iam_pb.DeleteRoleRequest{RoleName: "app"})
	requireCode(t, err, codes.Aborted)
	role, err := store.GetRole(context.Background(), "", "app")
	require.NoError(t, err, "the replacement role was deleted")
	assert.Equal(t, "AROA-NEW", role.RoleId)
}

// deletedDuringPutProviders has UpdateProvider behave as the filer store's
// does when a delete lands between its read and its write: the conditional
// write fails, and the update is applied again to the record as it now
// is — absent.
type deletedDuringPutProviders struct {
	*integration.MemoryOIDCProviderStore
	earlier *integration.OIDCProviderRecord
}

func (s deletedDuringPutProviders) UpdateProvider(ctx context.Context, addr, arn string, update integration.OIDCProviderUpdate) error {
	if _, err := update(s.earlier); err != nil { // the write that loses to the delete
		return err
	}
	next, err := update(nil)
	if err != nil {
		return err
	}
	return s.MemoryOIDCProviderStore.StoreProvider(ctx, addr, next)
}

// A PutOIDCProvider racing a DeleteOIDCProvider must not carry the deleted
// record's fields over to the new one — the request decides them.
func TestIamGrpc_PutOIDCProviderRacingADeleteKeepsNoOldFields(t *testing.T) {
	s, ctx, _, roles := newSTSTestServer(t)
	arn := "arn:aws:iam::111122223333:oidc-provider/oidc.example"
	store := deletedDuringPutProviders{
		MemoryOIDCProviderStore: integration.NewMemoryOIDCProviderStore(),
		earlier: &integration.OIDCProviderRecord{
			ARN: arn, URL: "https://oidc.example", Tags: map[string]string{"env": "deleted"}, PolicyClaim: "stale",
		},
	}
	s.SetSTSStores(store, roles)

	_, err := s.PutOIDCProvider(ctx, &iam_pb.PutOIDCProviderRequest{
		IssuerUrl: "https://oidc.example", ClientIds: []string{"aud"}, AccountId: "111122223333",
	})
	require.NoError(t, err)
	rec, err := store.MemoryOIDCProviderStore.GetProviderByARN(context.Background(), "", arn)
	require.NoError(t, err)
	assert.Empty(t, rec.Tags, "the deleted record's tags were carried over")
	assert.Empty(t, rec.PolicyClaim, "the deleted record's policy claim was carried over")
	assert.Equal(t, []string{"aud"}, rec.ClientIDs)
}

// replacedDuringDeleteProviders has UpdateProvider behave as the filer
// store's does when a PutOIDCProvider replaces the record between the
// delete's read and its write: the conditional delete fails and the update
// runs again on the replacement.
type replacedDuringDeleteProviders struct {
	*integration.MemoryOIDCProviderStore
	earlier *integration.OIDCProviderRecord
}

func (s replacedDuringDeleteProviders) UpdateProvider(ctx context.Context, addr, arn string, update integration.OIDCProviderUpdate) error {
	if _, err := update(s.earlier); err != nil { // the delete that loses to the put
		return err
	}
	return s.MemoryOIDCProviderStore.UpdateProvider(ctx, addr, arn, update)
}

// A DeleteOIDCProvider racing a PutOIDCProvider does not delete the record
// the put wrote: it is refused as Aborted, and the caller decides again.
func TestIamGrpc_DeleteOIDCProviderDoesNotDeleteAProviderReplacedMeanwhile(t *testing.T) {
	s, ctx, _, roles := newSTSTestServer(t)
	arn := "arn:aws:iam::111122223333:oidc-provider/oidc.example"
	store := replacedDuringDeleteProviders{
		MemoryOIDCProviderStore: integration.NewMemoryOIDCProviderStore(),
		earlier:                 &integration.OIDCProviderRecord{ARN: arn, URL: "https://oidc.example", ClientIDs: []string{"old"}},
	}
	require.NoError(t, store.StoreProvider(context.Background(), "", &integration.OIDCProviderRecord{ARN: arn, URL: "https://oidc.example", ClientIDs: []string{"new"}}))
	s.SetSTSStores(store, roles)

	_, err := s.DeleteOIDCProvider(ctx, &iam_pb.DeleteOIDCProviderRequest{IssuerUrl: "https://oidc.example", AccountId: "111122223333"})
	requireCode(t, err, codes.Aborted)
	rec, err := store.GetProviderByARN(context.Background(), "", arn)
	require.NoError(t, err, "the replacement record was deleted")
	assert.Equal(t, []string{"new"}, rec.ClientIDs)
}
