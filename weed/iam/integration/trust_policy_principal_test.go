package integration

import (
	"context"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/providers"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTrustPolicyAWSUserPrincipal tests that trust policies with specific AWS user
// principals work correctly with ValidateTrustPolicyForPrincipal.
// This is a regression test for the case where setting a specific user principal like:
//
//	"Principal": {"AWS": "arn:aws:iam::000000000000:user/backend"}
//
// would fail with "trust policy denies access to principal" even though the
// caller's principal ARN matched.
func TestTrustPolicyAWSUserPrincipal(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	ctx := context.Background()

	const (
		accountID   = "000000000000"
		backendUser = "backend"
		backendArn  = "arn:aws:iam::" + accountID + ":user/" + backendUser
		otherUser   = "other"
		otherArn    = "arn:aws:iam::" + accountID + ":user/" + otherUser
		clientRoleN = "ClientRole"
		clientRoleA = "arn:aws:iam::role/" + clientRoleN
	)

	// Create role with trust policy restricted to a specific AWS user principal
	// (the exact scenario from discussion #8588)
	err := iamManager.CreateRole(ctx, "", clientRoleN, &RoleDefinition{
		RoleName: clientRoleN,
		TrustPolicy: &policy.PolicyDocument{
			Version: "2012-10-17",
			Statement: []policy.Statement{
				{
					Effect: "Allow",
					Principal: map[string]interface{}{
						"AWS": backendArn,
					},
					Action: []string{"sts:AssumeRole"},
				},
			},
		},
		AttachedPolicies: []string{"S3ReadOnlyPolicy"},
	})
	require.NoError(t, err)

	tests := []struct {
		name         string
		principalArn string
		expectErr    bool
		description  string
	}{
		{
			name:         "matching user principal should be allowed",
			principalArn: backendArn,
			expectErr:    false,
			description:  "Backend user ARN matches the trust policy principal exactly",
		},
		{
			name:         "non-matching user principal should be denied",
			principalArn: otherArn,
			expectErr:    true,
			description:  "Other user ARN does not match the trust policy principal",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := iamManager.ValidateTrustPolicyForPrincipal(ctx, clientRoleA, tt.principalArn)
			if tt.expectErr {
				assert.Error(t, err, tt.description)
				assert.Contains(t, err.Error(), "trust policy denies access")
			} else {
				assert.NoError(t, err, tt.description)
			}
		})
	}
}

// TestTrustPolicyAWSWildcardPrincipal tests that wildcard AWS principals
// continue to work correctly (this already works, serves as a regression guard).
func TestTrustPolicyAWSWildcardPrincipal(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	ctx := context.Background()

	const roleName = "WildcardAWSRole"
	const roleArn = "arn:aws:iam::role/" + roleName

	err := iamManager.CreateRole(ctx, "", roleName, &RoleDefinition{
		RoleName: roleName,
		TrustPolicy: &policy.PolicyDocument{
			Version: "2012-10-17",
			Statement: []policy.Statement{
				{
					Effect: "Allow",
					Principal: map[string]interface{}{
						"AWS": "*",
					},
					Action: []string{"sts:AssumeRole"},
				},
			},
		},
		AttachedPolicies: []string{"S3ReadOnlyPolicy"},
	})
	require.NoError(t, err)

	// Any user should be able to assume a role with wildcard AWS principal
	err = iamManager.ValidateTrustPolicyForPrincipal(ctx, roleArn, "arn:aws:iam::000000000000:user/anyuser")
	assert.NoError(t, err, "Wildcard AWS principal should allow any user")
}

// TestTrustPolicyAWSUserArrayPrincipal tests trust policies with an array of
// AWS user principals.
func TestTrustPolicyAWSUserArrayPrincipal(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	ctx := context.Background()

	const (
		accountID = "000000000000"
		roleName  = "MultiUserRole"
		roleArn   = "arn:aws:iam::role/" + roleName
		user1Arn  = "arn:aws:iam::" + accountID + ":user/user1"
		user2Arn  = "arn:aws:iam::" + accountID + ":user/user2"
		user3Arn  = "arn:aws:iam::" + accountID + ":user/user3"
	)

	// Create role with multiple allowed user principals
	err := iamManager.CreateRole(ctx, "", roleName, &RoleDefinition{
		RoleName: roleName,
		TrustPolicy: &policy.PolicyDocument{
			Version: "2012-10-17",
			Statement: []policy.Statement{
				{
					Effect: "Allow",
					Principal: map[string]interface{}{
						"AWS": []interface{}{user1Arn, user2Arn},
					},
					Action: []string{"sts:AssumeRole"},
				},
			},
		},
		AttachedPolicies: []string{"S3ReadOnlyPolicy"},
	})
	require.NoError(t, err)

	tests := []struct {
		name         string
		principalArn string
		expectErr    bool
	}{
		{
			name:         "first listed user is allowed",
			principalArn: user1Arn,
			expectErr:    false,
		},
		{
			name:         "second listed user is allowed",
			principalArn: user2Arn,
			expectErr:    false,
		},
		{
			name:         "unlisted user is denied",
			principalArn: user3Arn,
			expectErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := iamManager.ValidateTrustPolicyForPrincipal(ctx, roleArn, tt.principalArn)
			if tt.expectErr {
				if assert.Error(t, err) {
					assert.Contains(t, err.Error(), "trust policy denies access")
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// TestTrustPolicyPlainStringPrincipal tests trust policies with a plain string
// principal (not wrapped in {"AWS": ...}).
func TestTrustPolicyPlainStringPrincipal(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	ctx := context.Background()

	const (
		roleName = "PlainStringPrincipalRole"
		roleArn  = "arn:aws:iam::role/" + roleName
		userArn  = "arn:aws:iam::000000000000:user/backend"
	)

	// Plain string wildcard - should work
	err := iamManager.CreateRole(ctx, "", roleName, &RoleDefinition{
		RoleName: roleName,
		TrustPolicy: &policy.PolicyDocument{
			Version: "2012-10-17",
			Statement: []policy.Statement{
				{
					Effect:    "Allow",
					Principal: "*",
					Action:    []string{"sts:AssumeRole"},
				},
			},
		},
		AttachedPolicies: []string{"S3ReadOnlyPolicy"},
	})
	require.NoError(t, err)

	err = iamManager.ValidateTrustPolicyForPrincipal(ctx, roleArn, userArn)
	assert.NoError(t, err, "Plain wildcard principal should allow any user")

	// Plain string with specific ARN
	const roleName2 = "PlainStringSpecificRole"
	const roleArn2 = "arn:aws:iam::role/" + roleName2

	err = iamManager.CreateRole(ctx, "", roleName2, &RoleDefinition{
		RoleName: roleName2,
		TrustPolicy: &policy.PolicyDocument{
			Version: "2012-10-17",
			Statement: []policy.Statement{
				{
					Effect:    "Allow",
					Principal: userArn,
					Action:    []string{"sts:AssumeRole"},
				},
			},
		},
		AttachedPolicies: []string{"S3ReadOnlyPolicy"},
	})
	require.NoError(t, err)

	err = iamManager.ValidateTrustPolicyForPrincipal(ctx, roleArn2, userArn)
	assert.NoError(t, err, "Matching plain string principal should allow user")

	err = iamManager.ValidateTrustPolicyForPrincipal(ctx, roleArn2, "arn:aws:iam::000000000000:user/other")
	if assert.Error(t, err, "Non-matching plain string principal should deny user") {
		assert.Contains(t, err.Error(), "trust policy denies access")
	}
}

// To a trust policy and to a bucket policy, a session is the role or the user that it
// was issued for. Its principal does not tell: a user has one like that of a role with
// the same name.
func TestPolicyNamesTheOwnerOfASession(t *testing.T) {
	m := setupIntegratedIAMSystem(t)
	ctx := context.Background()
	const principal, role, user = "arn:aws:sts::000000000000:assumed-role/S3ReadOnlyRole/alice", "arn:aws:iam::000000000000:role/S3ReadOnlyRole", "arn:aws:iam::000000000000:user/S3ReadOnlyRole"
	aws := func(names ...interface{}) map[string]interface{} { return map[string]interface{}{"AWS": names} }
	for _, tc := range []struct {
		name            string
		principal       interface{}
		toRole, toUsers bool // is it for the session of the role, and for that of the user
	}{
		{"role as the IAM API returns it", map[string]interface{}{"AWS": "arn:aws:iam:::role/S3ReadOnlyRole"}, true, false},
		{"role with the account", aws(role), true, false},
		{"list with the role", aws("arn:aws:iam:::role/Other", "arn:aws:iam:::role/S3ReadOnlyRole"), true, false},
		{"role as a plain string", "arn:aws:iam:::role/S3ReadOnlyRole", true, false},
		{"another role", aws("arn:aws:iam:::role/Other"), false, false},
		{"role of another account", aws("arn:aws:iam::111111111111:role/S3ReadOnlyRole"), false, false},
		{"federated principal with the name of the role", map[string]interface{}{"Federated": "arn:aws:iam:::role/S3ReadOnlyRole"}, false, false},
		{"user", aws(user), false, true},
		{"session", aws(principal), true, true},
	} {
		for issuedFor, want := range map[string]bool{role: tc.toRole, user: tc.toUsers} {
			t.Run(tc.name+" and a session of "+issuedFor, func(t *testing.T) {
				require.NoError(t, m.CreateRole(ctx, "", "Target", &RoleDefinition{TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
					Effect: "Allow", Principal: tc.principal, Action: []string{"sts:AssumeRole"},
				}}}}))
				caller := sts.WithCallerSession(ctx, &sts.SessionInfo{RoleArn: issuedFor, Principal: principal})
				err := m.ValidateTrustPolicyForPrincipal(caller, "arn:aws:iam:::role/Target", principal)
				assert.Equal(t, want, err == nil, "%v", err)

				require.NoError(t, m.CreatePolicy(ctx, "", "bucket-policy:guarded", &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
					Effect: "Deny", Principal: tc.principal, Action: []string{"s3:GetObject"}, Resource: []string{"arn:aws:s3:::guarded/*"},
				}}}))
				sessionId, err := sts.GenerateSessionId()
				require.NoError(t, err)
				token, err := m.stsService.GetTokenGenerator().GenerateJWTWithClaims(sts.NewSTSSessionClaims(sessionId, m.stsService.Config.Issuer, time.Now().Add(time.Hour)).
					WithSessionName("alice").WithRoleInfo(issuedFor, principal, principal))
				require.NoError(t, err)
				allowed, err := m.IsActionAllowed(ctx, &ActionRequest{Principal: principal, Action: "s3:GetObject", Resource: "arn:aws:s3:::guarded/key", SessionToken: token, PolicyNames: []string{"S3ReadOnlyPolicy"}})
				require.NoError(t, err)
				assert.Equal(t, !want, allowed, "with a Deny in the bucket policy")

				require.NoError(t, m.CreatePolicy(ctx, "", "attached", &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
					Effect: "Deny", Principal: tc.principal, Action: []string{"s3:GetObject"}, Resource: []string{"*"},
				}}}))
				denied, err := m.IsPrincipalActionExplicitlyDenied(ctx, principal, "s3:GetObject", "arn:aws:s3:::bucket/key", []string{"attached"}, token, nil, nil)
				require.NoError(t, err)
				assert.Equal(t, want, denied, "with a Deny in an attached policy")
			})
		}
	}
}

// Nobody assumed a role for a claim-based session, so a policy that names a role with
// the name in its ARN is not for it.
func TestPolicyThatNamesARoleIsNotForClaimBasedSessions(t *testing.T) {
	m := setupIntegratedIAMSystem(t)
	ctx := context.Background()
	const principal = "arn:aws:sts::000000000000:assumed-role/sts-claim-based/alice"
	statement := policy.Statement{Effect: "Allow", Principal: map[string]interface{}{"AWS": sts.ClaimBasedPolicyRoleArn}, Action: []string{"sts:AssumeRole"}}
	for _, name := range []string{"sts-claim-based", "Target"} {
		require.NoError(t, m.CreateRole(ctx, "", name, &RoleDefinition{TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{statement}}}))
	}
	caller := sts.WithCallerSession(ctx, &sts.SessionInfo{RoleArn: sts.ClaimBasedPolicyRoleArn, Principal: principal})
	require.Error(t, m.ValidateTrustPolicyForPrincipal(caller, "arn:aws:iam:::role/Target", principal))

	statement.Action, statement.Resource = []string{"s3:PutObject"}, []string{"arn:aws:s3:::shared/*"}
	require.NoError(t, m.CreatePolicy(ctx, "", "bucket-policy:shared", &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{statement}}))
	sessionId, err := sts.GenerateSessionId()
	require.NoError(t, err)
	token, err := m.stsService.GetTokenGenerator().GenerateJWTWithClaims(sts.NewSTSSessionClaims(sessionId, m.stsService.Config.Issuer, time.Now().Add(time.Hour)).
		WithSessionName("alice").WithRoleInfo(sts.ClaimBasedPolicyRoleArn, principal, principal))
	require.NoError(t, err)
	allowed, err := m.IsActionAllowed(ctx, &ActionRequest{Principal: principal, Action: "s3:PutObject", Resource: "arn:aws:s3:::shared/key", SessionToken: token, PolicyNames: []string{"S3ReadOnlyPolicy"}})
	require.NoError(t, err)
	assert.False(t, allowed)
}

// A statement is for each principal that it names, whatever kind it is of, as the trust
// policies that AWS documents for a role that a service and a user can assume.
func TestTrustPolicyWithSeveralKindsOfPrincipals(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	ctx := context.Background()
	const (
		roleArn = "arn:aws:iam::role/several-kinds"
		dev     = "arn:aws:iam::000000000000:user/dev"
		other   = "arn:aws:iam::000000000000:user/other"
		issuer  = "https://idp.example"
	)
	signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"iss": issuer, "sub": "app", "exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString([]byte("key"))
	require.NoError(t, err)

	type principals = map[string]interface{}
	for _, tc := range []struct {
		name                                  string
		allow, deny                           principals
		devAssumes, otherAssumes, tokenAssume bool
	}{
		{"a user and a service", principals{"AWS": dev, "Service": "ec2.amazonaws.com"}, nil, true, false, false},
		{"users and a provider", principals{"AWS": []interface{}{dev}, "Federated": issuer}, nil, true, false, true},
		{"a denied user and a denied service", principals{"AWS": "*", "Federated": "*"}, principals{"AWS": dev, "Service": "ec2.amazonaws.com"}, false, true, true},
		{"a denied user and a denied provider", principals{"AWS": "*", "Federated": "*"}, principals{"AWS": dev, "Federated": issuer}, false, true, false},

		// A "*" is for the callers of its own type.
		{"a user and any provider", principals{"AWS": dev, "Federated": "*"}, nil, true, false, true},
		{"any user and another provider", principals{"AWS": "*", "Federated": "https://other.example"}, nil, true, true, false},
		{"any user and a provider", principals{"AWS": []interface{}{"*"}, "Federated": issuer}, nil, true, true, true},
		{"a denied user and any denied provider", principals{"AWS": "*", "Federated": "*"}, principals{"AWS": dev, "Federated": "*"}, false, true, false},
		{"any denied user and another denied provider", principals{"AWS": "*", "Federated": "*"}, principals{"AWS": "*", "Federated": "https://other.example"}, false, false, false},
		{"another denied user and any denied provider", principals{"AWS": "*", "Federated": "*"}, principals{"AWS": other, "Federated": "*"}, true, false, false},

		// Alone, or beside another "*", it is for everybody.
		{"any user", principals{"AWS": "*"}, nil, true, true, true},
		{"any provider", principals{"Federated": "*"}, nil, true, true, true},
		{"any user and any service", principals{"AWS": "*", "Service": "*"}, nil, true, true, true},
		{"any denied user and any denied service", principals{"AWS": "*", "Federated": "*"}, principals{"AWS": "*", "Service": "*"}, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actions := []string{"sts:AssumeRole", "sts:AssumeRoleWithWebIdentity"}
			statements := []policy.Statement{{Effect: "Allow", Principal: tc.allow, Action: actions}}
			if tc.deny != nil {
				statements = append(statements, policy.Statement{Effect: "Deny", Principal: tc.deny, Action: actions})
			}
			require.NoError(t, iamManager.CreateRole(ctx, "", "several-kinds", &RoleDefinition{
				RoleName:    "several-kinds",
				TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: statements},
			}))
			err := iamManager.ValidateTrustPolicyForPrincipal(ctx, roleArn, dev)
			assert.Equal(t, tc.devAssumes, err == nil, "the user: %v", err)
			err = iamManager.ValidateTrustPolicyForPrincipal(ctx, roleArn, other)
			assert.Equal(t, tc.otherAssumes, err == nil, "another user: %v", err)
			err = iamManager.ValidateTrustPolicyForWebIdentity(ctx, roleArn, signed, nil)
			assert.Equal(t, tc.tokenAssume, err == nil, "a token of the provider: %v", err)
		})
	}
}

// A Deny for the account is for everyone in it. An Allow leaves it to the policies of
// the caller who may assume the role.
func TestTrustPolicyThatNamesTheAccount(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	iamManager.stsService.Config.AccountId = "111122223333"
	const (
		roleArn = "arn:aws:iam::role/trusts-the-account"
		user    = "arn:aws:iam::000000000000:user/dev"
		session = "arn:aws:sts::111122223333:assumed-role/Other/session"
		root    = "arn:aws:iam::111122223333:root"
		foreign = "arn:aws:iam::999999999999:root"
	)
	type principals = map[string]interface{}
	allow := func(principal interface{}) policy.Statement {
		return policy.Statement{Effect: "Allow", Principal: principal, Action: []string{"sts:AssumeRole"}}
	}
	deny := func(principal interface{}) policy.Statement {
		return policy.Statement{Effect: "Deny", Principal: principal, Action: []string{"sts:AssumeRole"}}
	}
	for _, tc := range []struct {
		name       string
		statements []policy.Statement
		// Whether the caller assumes the role if its own policies do not allow that, and if they do.
		without, with bool
	}{
		{"the root", []policy.Statement{allow(principals{"AWS": root})}, false, true},
		{"the id", []policy.Statement{allow(principals{"AWS": "111122223333"})}, false, true},
		{"the placeholder", []policy.Statement{allow(principals{"AWS": "arn:aws:iam::000000000000:root"})}, false, true},
		{"in a list", []policy.Statement{allow(principals{"AWS": []interface{}{foreign, root}})}, false, true},
		{"beside a service", []policy.Statement{allow(principals{"AWS": root, "Service": "ec2.amazonaws.com"})}, false, true},
		{"a plain string", []policy.Statement{allow(root)}, false, true},
		{"another account", []policy.Statement{allow(principals{"AWS": foreign})}, false, false},
		{"another kind of principal", []policy.Statement{allow(principals{"Federated": root})}, false, false},
		{"everybody", []policy.Statement{allow(principals{"AWS": "*"})}, true, true},
		{"the root and the callers", []policy.Statement{allow(principals{"AWS": root}), allow(principals{"AWS": []interface{}{user, session}})}, true, true},
		{"a denied root", []policy.Statement{allow(principals{"AWS": "*"}), deny(principals{"AWS": root})}, false, false},
		{"a denied id in a list", []policy.Statement{allow(principals{"AWS": "*"}), deny(principals{"AWS": []interface{}{foreign, "000000000000"}})}, false, false},
		{"another denied account", []policy.Statement{allow(principals{"AWS": "*"}), deny(principals{"AWS": foreign})}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, iamManager.CreateRole(context.Background(), "", "trusts-the-account", &RoleDefinition{
				RoleName:    "trusts-the-account",
				TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: tc.statements},
			}))
			for _, caller := range []string{user, session} {
				err := iamManager.ValidateTrustPolicyForPrincipal(context.Background(), roleArn, caller)
				assert.Equal(t, tc.without, err == nil, "%s, policies unknown: %v", caller, err)
				for _, allowed := range []bool{false, true} {
					ctx := sts.WithAccountTrust(context.Background(), func() bool { return allowed })
					err := iamManager.ValidateTrustPolicyForPrincipal(ctx, roleArn, caller)
					assert.Equal(t, allowed && tc.with || tc.without, err == nil, "%s, allowed by its policies %v: %v", caller, allowed, err)
				}
			}
		})
	}
}

// A role can have been stored before such a policy was refused.
func TestTrustPolicyWithNobodyInItsPrincipal(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	ctx := context.Background()
	for _, principal := range []interface{}{map[string]interface{}{}, map[string]interface{}{"AWS": []interface{}{}}, ""} {
		role := &RoleDefinition{RoleName: "nobody", TrustPolicy: &policy.PolicyDocument{
			Version:   "2012-10-17",
			Statement: []policy.Statement{{Effect: "Allow", Principal: principal, Action: []string{"sts:AssumeRole", "sts:AssumeRoleWithCredentials"}}},
		}}
		assert.ErrorContains(t, iamManager.CreateRole(ctx, "", "nobody", role), "names a principal", "%v", principal)

		require.NoError(t, iamManager.GetRoleStore().StoreRole(ctx, "", "nobody", role))
		assert.Error(t, iamManager.ValidateTrustPolicyForPrincipal(ctx, "arn:aws:iam::role/nobody", "arn:aws:iam::000000000000:user/dev"), "%v", principal)
		assert.Error(t, iamManager.ValidateTrustPolicyForCredentials(ctx, "arn:aws:iam::role/nobody", &providers.ExternalIdentity{UserID: "dev", Provider: "test-ldap"}), "%v", principal)
	}
}

func TestStoredDenyWithEmptyPrincipalDeniesEverybody(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	ctx := context.Background()
	require.NoError(t, iamManager.GetRoleStore().StoreRole(ctx, "", "closed", &RoleDefinition{RoleName: "closed", TrustPolicy: &policy.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy.Statement{
			{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}},
			{Effect: "Deny", Principal: map[string]interface{}{}, Action: []string{"sts:AssumeRole"}},
		},
	}}))
	assert.ErrorIs(t, iamManager.ValidateTrustPolicyForPrincipal(ctx, "arn:aws:iam::role/closed", "arn:aws:iam::000000000000:user/dev"), ErrTrustPolicyDenied)
}

func TestStoredPrincipalListWithoutAType(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	ctx := context.Background()
	const role, dev = "arn:aws:iam::role/listed", "arn:aws:iam::000000000000:user/dev"
	for _, tc := range []struct {
		allow, deny interface{}
		assumes     bool
	}{
		{"*", []interface{}{"arn:aws:iam::000000000000:user/other", dev}, false},
		{"*", []interface{}{"*"}, false},
		{"*", []interface{}{map[string]interface{}{"AWS": dev}}, false},
		{"*", []interface{}{"arn:aws:iam::000000000000:user/other"}, true},
		{[]interface{}{dev}, nil, false},
	} {
		statements := []policy.Statement{{Effect: "Allow", Principal: tc.allow, Action: []string{"sts:AssumeRole"}}}
		if tc.deny != nil {
			statements = append(statements, policy.Statement{Effect: "Deny", Principal: tc.deny, Action: []string{"sts:AssumeRole"}})
		}
		require.NoError(t, iamManager.GetRoleStore().StoreRole(ctx, "", "listed", &RoleDefinition{RoleName: "listed",
			TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: statements}}))
		err := iamManager.ValidateTrustPolicyForPrincipal(ctx, role, dev)
		assert.Equal(t, tc.assumes, err == nil, "%v, %v: %v", tc.allow, tc.deny, err)
	}

	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"iss": "https://idp.example", "sub": "app", "exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString([]byte("key"))
	require.NoError(t, err)
	for issuer, assumes := range map[string]bool{"https://idp.example": false, "https://other.example": true} {
		action := []string{"sts:AssumeRoleWithWebIdentity"}
		require.NoError(t, iamManager.GetRoleStore().StoreRole(ctx, "", "listed", &RoleDefinition{RoleName: "listed",
			TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{
				{Effect: "Allow", Principal: "*", Action: action}, {Effect: "Deny", Principal: []interface{}{issuer}, Action: action},
			}}}))
		err := iamManager.ValidateTrustPolicyForWebIdentity(ctx, role, token, nil)
		assert.Equal(t, assumes, err == nil, "%s: %v", issuer, err)
	}
}

func TestUpdateRoleWithAStoredTrustPolicyThatIsRefusedNow(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	ctx := context.Background()
	refused := func() *policy.PolicyDocument {
		return &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{
			{Effect: "Allow", Principal: map[string]interface{}{}, Action: []string{"sts:AssumeRole"}},
		}}
	}
	require.NoError(t, iamManager.GetRoleStore().StoreRole(ctx, "", "old", &RoleDefinition{
		RoleName: "old", TrustPolicy: refused(), AttachedPolicies: []string{"S3ReadOnlyPolicy"},
	}))
	update := func(change func(role *RoleDefinition)) error {
		return iamManager.UpdateRole(ctx, "old", func(current *RoleDefinition) (*RoleDefinition, error) {
			change(current)
			return current, nil
		})
	}

	require.NoError(t, update(func(role *RoleDefinition) { role.AttachedPolicies = nil }))
	role, err := iamManager.GetRole(ctx, "old")
	require.NoError(t, err)
	assert.Empty(t, role.AttachedPolicies)
	assert.Equal(t, refused(), role.TrustPolicy)

	assert.ErrorContains(t, update(func(role *RoleDefinition) { role.TrustPolicy = refused() }), "names a principal")
	assert.ErrorContains(t, update(func(role *RoleDefinition) { role.MaxSessionDuration = 1 }), "MaxSessionDuration")
}
