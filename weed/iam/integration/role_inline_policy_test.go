package integration

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func statementPolicy(effect, action, resource string) *policy.PolicyDocument {
	return &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
		Effect: effect, Action: []string{action}, Resource: []string{resource},
	}}}
}

// The inline policies of a role are evaluated with its attached ones, for the
// sessions it already has as well: they are those of the role as it is now.
func TestInlinePoliciesOfARole(t *testing.T) {
	ctx := context.Background()
	m := setupIntegratedIAMSystem(t)
	resp, err := m.AssumeRoleWithWebIdentity(ctx, &sts.AssumeRoleWithWebIdentityRequest{
		RoleArn:          "arn:aws:iam::role/S3ReadOnlyRole",
		WebIdentityToken: createTestJWT(t, "https://test-issuer.com", "test-user-123", "test-signing-key"),
		RoleSessionName:  "inline-test",
	})
	require.NoError(t, err)
	const secret, public = "arn:aws:s3:::bucket/secret/key", "arn:aws:s3:::bucket/public/key"

	setInline := func(inline map[string]*policy.PolicyDocument) {
		t.Helper()
		require.NoError(t, m.UpdateRole(ctx, "S3ReadOnlyRole", func(role *RoleDefinition) (*RoleDefinition, error) {
			role.InlinePolicies = inline
			return role, nil
		}))
	}
	// A session carries the names of the attached policies; one without them has
	// those looked up.
	for _, carried := range [][]string{{"S3ReadOnlyPolicy"}, nil} {
		allowed := func(action, resource string) bool {
			t.Helper()
			ok, err := m.IsActionAllowed(ctx, &ActionRequest{
				Principal:    resp.AssumedRoleUser.Arn,
				Action:       action,
				Resource:     resource,
				SessionToken: resp.Credentials.SessionToken,
				PolicyNames:  carried,
			})
			require.NoError(t, err)
			return ok
		}
		denied := func(action, resource string) bool {
			t.Helper()
			d, err := m.IsPrincipalActionExplicitlyDenied(ctx, resp.AssumedRoleUser.Arn, action, resource, carried, resp.Credentials.SessionToken, nil, nil)
			require.NoError(t, err)
			return d
		}

		setInline(nil)
		assert.True(t, allowed("s3:GetObject", secret))
		assert.False(t, allowed("s3:PutObject", public))

		setInline(map[string]*policy.PolicyDocument{
			"write":      statementPolicy("Allow", "s3:PutObject", "arn:aws:s3:::bucket/public/*"),
			"no-secrets": statementPolicy("Deny", "s3:*", "arn:aws:s3:::bucket/secret/*"),
		})
		assert.True(t, allowed("s3:PutObject", public), "an inline policy adds to the attached ones")
		assert.False(t, allowed("s3:PutObject", "arn:aws:s3:::other/public/key"))
		assert.True(t, allowed("s3:GetObject", public))
		assert.False(t, allowed("s3:GetObject", secret), "an inline Deny wins over an attached policy")
		assert.True(t, denied("s3:GetObject", secret), "and over a bucket policy")
		assert.False(t, denied("s3:GetObject", public))
	}
}

// The inline policies hold for a session that carries no role ID too: one issued
// before the IDs were recorded, for a role without one, or by the Iceberg catalog.
func TestInlinePoliciesForASessionWithoutARoleID(t *testing.T) {
	ctx := context.Background()
	m := setupIntegratedIAMSystem(t)
	const resource, principal = "arn:aws:s3:::bucket/key", "arn:aws:sts::000000000000:assumed-role/S3ReadOnlyRole/old"
	session := func(roleName string) string {
		sessionId, err := sts.GenerateSessionId()
		require.NoError(t, err)
		token, err := m.stsService.GetTokenGenerator().GenerateJWTWithClaims(sts.NewSTSSessionClaims(sessionId, m.stsService.Config.Issuer, time.Now().Add(time.Hour)).
			WithSessionName("old").
			WithRoleInfo("arn:aws:iam::role/"+roleName, principal, principal))
		require.NoError(t, err)
		return token
	}
	carried := []string{"S3ReadOnlyPolicy"}
	check := func(roleName string) (allowed, denied bool) {
		t.Helper()
		token := session(roleName)
		allowed, err := m.IsActionAllowed(ctx, &ActionRequest{Principal: principal, Action: "s3:GetObject", Resource: resource, SessionToken: token, PolicyNames: carried})
		require.NoError(t, err)
		denied, err = m.IsPrincipalActionExplicitlyDenied(ctx, principal, "s3:GetObject", resource, carried, token, nil, nil)
		require.NoError(t, err)
		return allowed, denied
	}

	allowed, denied := check("S3ReadOnlyRole")
	assert.True(t, allowed && !denied, "without an inline policy")
	require.NoError(t, m.UpdateRole(ctx, "S3ReadOnlyRole", func(role *RoleDefinition) (*RoleDefinition, error) {
		role.InlinePolicies = map[string]*policy.PolicyDocument{"none": statementPolicy("Deny", "s3:*", "*")}
		return role, nil
	}))
	allowed, denied = check("S3ReadOnlyRole")
	assert.True(t, !allowed && denied, "with an inline Deny")

	token := session("DeletedRole")
	_, err := m.IsActionAllowed(ctx, &ActionRequest{Principal: principal, Action: "s3:GetObject", Resource: resource, SessionToken: token, PolicyNames: carried})
	assert.ErrorIs(t, err, ErrSessionRoleGone, "the session ends with its role")
	_, err = m.IsPrincipalActionExplicitlyDenied(ctx, principal, "s3:GetObject", resource, carried, token, nil, nil)
	assert.ErrorIs(t, err, ErrSessionRoleGone, "the session ends with its role")
}

// A request with an OIDC token has the role as its principal. The policies of the role
// can deny it what a bucket policy allows, the attached ones as well as the inline.
func TestPoliciesOfTheRoleOfAnOIDCToken(t *testing.T) {
	ctx := context.Background()
	m := setupIntegratedIAMSystem(t)
	token := createTestJWT(t, "https://test-issuer.com", "test-user-123", "test-signing-key")
	require.NoError(t, m.CreatePolicy(ctx, "", "group-read", statementPolicy("Allow", "s3:GetObject", "arn:aws:s3:::bucket/*")))
	require.NoError(t, m.CreatePolicy(ctx, "", "no-secrets", statementPolicy("Deny", "s3:*", "arn:aws:s3:::bucket/secret/*")))
	for name, role := range map[string]*RoleDefinition{
		"attached": {AttachedPolicies: []string{"no-secrets"}},
		"inline":   {InlinePolicies: map[string]*policy.PolicyDocument{"no-secrets": statementPolicy("Deny", "s3:*", "arn:aws:s3:::bucket/secret/*")}},
		"none":     {},
	} {
		require.NoError(t, m.CreateRole(ctx, "", name, role))
		for resource, want := range map[string]bool{"arn:aws:s3:::bucket/secret/key": name != "none", "arn:aws:s3:::bucket/public/key": false} {
			for _, policyNames := range [][]string{nil, {"group-read"}} {
				denied, err := m.IsPrincipalActionExplicitlyDenied(ctx, "arn:aws:iam::role/"+name, "s3:GetObject", resource, policyNames, token, nil, nil)
				require.NoError(t, err)
				assert.Equal(t, want, denied, "%s on %s with %v", name, resource, policyNames)
			}
		}
	}
	denied, err := m.IsPrincipalActionExplicitlyDenied(ctx, "arn:aws:iam::role/not-there", "s3:GetObject", "arn:aws:s3:::bucket/key", nil, token, nil, nil)
	require.NoError(t, err)
	assert.False(t, denied)
}

// A role that has nothing but inline policies has the rights they give, and no
// others, also where the default is to allow.
// The caller can have the policies of a group besides, which take the place of the
// attached ones of the role only.
func TestInlinePoliciesOfTheRoleOfAnOIDCTokenWithPolicyNames(t *testing.T) {
	ctx := context.Background()
	m := setupIntegratedIAMSystem(t)
	token := createTestJWT(t, "https://test-issuer.com", "test-user-123", "test-signing-key")
	noSecrets := statementPolicy("Deny", "s3:*", "arn:aws:s3:::bucket/secret/*")
	require.NoError(t, m.CreatePolicy(ctx, "", "group-read", statementPolicy("Allow", "s3:GetObject", "arn:aws:s3:::bucket/*")))
	require.NoError(t, m.CreatePolicy(ctx, "", "no-secrets", noSecrets))
	require.NoError(t, m.CreatePolicy(ctx, "", "write", statementPolicy("Allow", "s3:PutObject", "arn:aws:s3:::bucket/*")))
	require.NoError(t, m.CreateRole(ctx, "", "inline", &RoleDefinition{InlinePolicies: map[string]*policy.PolicyDocument{"no-secrets": noSecrets}}))
	require.NoError(t, m.CreateRole(ctx, "", "attached", &RoleDefinition{AttachedPolicies: []string{"no-secrets", "write"}}))
	for _, tt := range []struct {
		role, action, key string
		want              bool
	}{
		{"inline", "s3:GetObject", "public/key", true},
		{"inline", "s3:GetObject", "secret/key", false},
		{"attached", "s3:GetObject", "public/key", true},
		{"attached", "s3:GetObject", "secret/key", false},
		{"attached", "s3:PutObject", "public/key", false},
		{"not-there", "s3:GetObject", "secret/key", true},
	} {
		allowed, err := m.IsActionAllowed(ctx, &ActionRequest{
			Principal: "arn:aws:iam::role/" + tt.role, Action: tt.action, Resource: "arn:aws:s3:::bucket/" + tt.key,
			SessionToken: token, PolicyNames: []string{"group-read"},
		})
		require.NoError(t, err)
		assert.Equal(t, tt.want, allowed, "%s: %s on %s", tt.role, tt.action, tt.key)
	}
}

func TestEvaluationNamesTheInlinePolicies(t *testing.T) {
	m := setupIntegratedIAMSystem(t)
	document := statementPolicy("Allow", "s3:GetObject", "*")
	result, err := m.policyEngine.Evaluate(context.Background(), "", &policy.EvaluationContext{Principal: "p", Action: "s3:GetObject", Resource: "arn:aws:s3:::bucket/key"},
		[]string{"attached"}, map[string]*policy.PolicyDocument{"b": document, "a": document})
	require.NoError(t, err)
	assert.Equal(t, []string{"attached", "a", "b"}, result.EvaluationDetails.PoliciesEvaluated)
}

func TestARoleWithInlinePoliciesOnly(t *testing.T) {
	ctx := context.Background()
	for _, defaultEffect := range []string{"Deny", "Allow"} {
		m := NewIAMManager()
		require.NoError(t, m.Initialize(&IAMConfig{
			STS:    &sts.STSConfig{Issuer: "test-sts", SigningKey: []byte("test-signing-key-32-characters-long")},
			Policy: &policy.PolicyEngineConfig{DefaultEffect: defaultEffect, StoreType: "memory"},
			Roles:  &RoleStoreConfig{StoreType: "memory"},
		}, func() string { return "localhost:8888" }))
		require.NoError(t, m.CreateRole(ctx, "", "app", &RoleDefinition{
			InlinePolicies: map[string]*policy.PolicyDocument{"read": statementPolicy("Allow", "s3:GetObject", "arn:aws:s3:::bucket/*")},
		}))
		for action, want := range map[string]bool{"s3:GetObject": true, "s3:PutObject": false} {
			allowed, err := m.IsActionAllowed(ctx, &ActionRequest{
				Principal: "arn:aws:sts::000000000000:assumed-role/app/session",
				Action:    action,
				Resource:  "arn:aws:s3:::bucket/key",
			})
			require.NoError(t, err)
			assert.Equal(t, want, allowed, "%s with default effect %s", action, defaultEffect)
		}
	}
}

func TestAnInvalidInlinePolicyIsNotStored(t *testing.T) {
	m := setupIntegratedIAMSystem(t)
	principal, notPrincipal := statementPolicy("Allow", "s3:GetObject", "*"), statementPolicy("Allow", "s3:GetObject", "*")
	principal.Statement[0].Principal, notPrincipal.Statement[0].NotPrincipal = "*", "*"
	for name, document := range map[string]*policy.PolicyDocument{
		"no document":        nil,
		"wrong effect":       statementPolicy("allow", "s3:GetObject", "*"),
		"principal":          principal,
		"excluded principal": notPrincipal,
	} {
		err := m.CreateRole(context.Background(), "", "app", &RoleDefinition{InlinePolicies: map[string]*policy.PolicyDocument{"p": document}})
		assert.ErrorContains(t, err, "invalid inline policy p", name)
	}
}

// What a caller does to a role it got does not change the stored one.
func TestACopiedRoleHasInlinePoliciesAndTagsOfItsOwn(t *testing.T) {
	for name, copyRole := range map[string]func(*RoleDefinition) *RoleDefinition{
		"memory store": copyRoleDefinition,
		"cache":        genericCopyRoleDefinition,
	} {
		stored := &RoleDefinition{
			InlinePolicies: map[string]*policy.PolicyDocument{"read": statementPolicy("Allow", "s3:GetObject", "*")},
			Tags:           []*iam_pb.UserTag{{Key: "team"}},
		}
		copied := copyRole(stored)
		assert.Equal(t, stored.InlinePolicies, copied.InlinePolicies, name)
		assert.Equal(t, stored.Tags, copied.Tags, name)
		delete(copied.InlinePolicies, "read")
		copied.Tags[0] = nil
		assert.Contains(t, stored.InlinePolicies, "read", name)
		assert.NotNil(t, stored.Tags[0], name)
	}
}

// A session from a web identity does not carry the names of the role's attached
// policies. What they deny is denied to it all the same.
func TestAttachedDenyOfTheRoleOfAWebIdentitySession(t *testing.T) {
	ctx := context.Background()
	m := setupIntegratedIAMSystem(t)
	resp, err := m.AssumeRoleWithWebIdentity(ctx, &sts.AssumeRoleWithWebIdentityRequest{
		RoleArn:          "arn:aws:iam::role/S3ReadOnlyRole",
		WebIdentityToken: createTestJWT(t, "https://test-issuer.com", "test-user-123", "test-signing-key"),
		RoleSessionName:  "attached-test",
	})
	require.NoError(t, err)
	session, err := m.stsService.ValidateSessionToken(ctx, resp.Credentials.SessionToken)
	require.NoError(t, err)
	require.Empty(t, session.Policies)
	require.NoError(t, m.CreatePolicy(ctx, "", "no-secrets", statementPolicy("Deny", "s3:*", "arn:aws:s3:::bucket/secret/*")))
	require.NoError(t, m.UpdateRole(ctx, "S3ReadOnlyRole", func(role *RoleDefinition) (*RoleDefinition, error) {
		role.AttachedPolicies = append(role.AttachedPolicies, "no-secrets")
		return role, nil
	}))
	for resource, want := range map[string]bool{"arn:aws:s3:::bucket/secret/key": true, "arn:aws:s3:::bucket/public/key": false} {
		denied, err := m.IsPrincipalActionExplicitlyDenied(ctx, resp.AssumedRoleUser.Arn, "s3:GetObject", resource, session.Policies, resp.Credentials.SessionToken, nil, nil)
		require.NoError(t, err)
		assert.Equal(t, want, denied, resource)
	}
}

// A request of a session is decided on one version of its role, also when the role
// changes after the names of its attached policies were read.
func TestRoleChangesDuringARequest(t *testing.T) {
	ctx := context.Background()
	m := setupIntegratedIAMSystem(t)
	const resource, principal = "arn:aws:s3:::bucket/key", "arn:aws:sts::000000000000:assumed-role/Changing/s1"
	sessionId, err := sts.GenerateSessionId()
	require.NoError(t, err)
	token, err := m.stsService.GetTokenGenerator().GenerateJWTWithClaims(sts.NewSTSSessionClaims(sessionId, m.stsService.Config.Issuer, time.Now().Add(time.Hour)).
		WithSessionName("s1").WithRoleInfo("arn:aws:iam::role/Changing", principal, principal))
	require.NoError(t, err)

	for name, tt := range map[string]struct {
		role *RoleDefinition
		want bool
	}{
		"policy detached, with its inline Deny gone": {&RoleDefinition{}, false},
		"policy replaced by an inline one":           {&RoleDefinition{InlinePolicies: map[string]*policy.PolicyDocument{"read": statementPolicy("Allow", "s3:GetObject", "*")}}, true},
		"policy still attached":                      {&RoleDefinition{AttachedPolicies: []string{"S3ReadOnlyPolicy"}}, true},
	} {
		require.NoError(t, m.CreateRole(ctx, "", "Changing", tt.role))
		allowed, err := m.IsActionAllowed(ctx, &ActionRequest{Principal: principal, Action: "s3:GetObject", Resource: resource, SessionToken: token, PolicyNames: []string{"S3ReadOnlyPolicy"}})
		require.NoError(t, err)
		assert.Equal(t, tt.want, allowed, name)
	}
}

// The principal of a session ends the role's name at the first slash. The session has
// the policies of its own role, also when that has none.
func TestSessionOfARoleWithASlashInItsName(t *testing.T) {
	ctx := context.Background()
	m := setupIntegratedIAMSystem(t)
	const principal = "arn:aws:sts::000000000000:assumed-role/team/app/s1"
	sessionId, err := sts.GenerateSessionId()
	require.NoError(t, err)
	token, err := m.stsService.GetTokenGenerator().GenerateJWTWithClaims(sts.NewSTSSessionClaims(sessionId, m.stsService.Config.Issuer, time.Now().Add(time.Hour)).
		WithSessionName("s1").WithRoleInfo("arn:aws:iam::role/team/app", principal, principal))
	require.NoError(t, err)

	attached := &RoleDefinition{AttachedPolicies: []string{"S3ReadOnlyPolicy"}}
	for name, tt := range map[string]struct {
		app, team *RoleDefinition
		want      bool
	}{
		"only the role of the shorter name has a policy": {&RoleDefinition{}, attached, false},
		"only its own role has a policy":                 {attached, &RoleDefinition{}, true},
	} {
		for roleName, role := range map[string]*RoleDefinition{"team/app": tt.app, "team": tt.team} {
			role = copyRoleDefinition(role)
			role.RoleName = roleName
			require.NoError(t, m.roleStore.StoreRole(ctx, "", roleName, role))
		}
		for _, carried := range [][]string{nil, {"S3ReadOnlyPolicy"}} {
			allowed, err := m.IsActionAllowed(ctx, &ActionRequest{Principal: principal, Action: "s3:GetObject", Resource: "arn:aws:s3:::bucket/key", SessionToken: token, PolicyNames: carried})
			require.NoError(t, err)
			assert.Equal(t, tt.want, allowed, "%s, the session names %v", name, carried)
		}
	}
}
