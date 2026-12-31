package integration

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/providers"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCredentialsTrustPolicy(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	ctx := sts.WithTrustRequest(context.Background(), map[string]interface{}{"aws:SourceIp": "192.0.2.1"})

	statement := func(effect string, principal interface{}, condition map[string]map[string]interface{}) policy.Statement {
		return policy.Statement{
			Effect:    effect,
			Principal: principal,
			Action:    []string{"sts:AssumeRoleWithCredentials"},
			Condition: condition,
		}
	}
	federated := func(provider interface{}) map[string]interface{} {
		return map[string]interface{}{"Federated": provider}
	}
	allowLDAP := statement("Allow", federated("test-ldap"), nil)
	lowerCase := allowLDAP
	lowerCase.Action = []string{"sts:assumerolewithcredentials"}
	providerIs := func(provider string) map[string]map[string]interface{} {
		return map[string]map[string]interface{}{"StringEquals": {"aws:FederatedProvider": provider}}
	}
	longSession := map[string]map[string]interface{}{"NumericGreaterThan": {"sts:DurationSeconds": 3600}}
	shortSession := map[string]map[string]interface{}{"NumericLessThanEquals": {"sts:DurationSeconds": 3600}}
	sessionName := func(pattern string) map[string]map[string]interface{} {
		return map[string]map[string]interface{}{"StringLike": {"sts:RoleSessionName": pattern}}
	}
	from := func(addresses string) map[string]map[string]interface{} {
		return map[string]map[string]interface{}{"IpAddress": {"aws:SourceIp": addresses}}
	}

	tests := []struct {
		role       string
		statements []policy.Statement
		duration   int64
		allow      bool
		allowVend  bool
	}{
		{"Allowed", []policy.Statement{allowLDAP}, 0, true, true},
		{"AllowedInLowerCase", []policy.Statement{lowerCase}, 0, true, true},
		{"Revoked", []policy.Statement{allowLDAP, statement("Deny", federated("test-ldap"), nil)}, 0, false, false},
		{"RevokedByArray", []policy.Statement{allowLDAP, statement("Deny", federated([]interface{}{"other-ldap", "test-ldap"}), nil)}, 0, false, false},
		{"RevokedForEveryone", []policy.Statement{allowLDAP, statement("Deny", "*", nil)}, 0, false, false},
		{"RevokedByCondition", []policy.Statement{allowLDAP, statement("Deny", federated("*"), providerIs("test-ldap"))}, 0, false, false},
		{"OtherProviderRevoked", []policy.Statement{allowLDAP, statement("Deny", federated("*"), providerIs("other-ldap"))}, 0, true, true},
		{"LongSessionRevoked", []policy.Statement{allowLDAP, statement("Deny", federated("test-ldap"), longSession)}, 7200, false, true},
		{"ShortSessionKept", []policy.Statement{allowLDAP, statement("Deny", federated("test-ldap"), longSession)}, 1800, true, true},
		{"ShortSessionAllowed", []policy.Statement{statement("Allow", federated("test-ldap"), shortSession)}, 1800, true, false},
		{"LongSessionNotAllowed", []policy.Statement{statement("Allow", federated("test-ldap"), shortSession)}, 7200, false, false},
		{"SessionNameAllowed", []policy.Statement{statement("Allow", federated("test-ldap"), sessionName("ldap-*"))}, 0, true, false},
		{"OtherSessionNameNotAllowed", []policy.Statement{statement("Allow", federated("test-ldap"), sessionName("job-*"))}, 0, false, false},
		{"OfficeAllowed", []policy.Statement{statement("Allow", federated("test-ldap"), from("192.0.2.0/24"))}, 0, true, true},
		{"OtherAddressNotAllowed", []policy.Statement{statement("Allow", federated("test-ldap"), from("198.51.100.0/24"))}, 0, false, false},
		{"OtherProvider", []policy.Statement{statement("Allow", federated("other-ldap"), nil)}, 0, false, false},
		{"AWSWildcard", []policy.Statement{statement("Allow", map[string]interface{}{"AWS": "*"}, nil)}, 0, false, false},
		{"EmptyPrincipal", []policy.Statement{statement("Allow", map[string]interface{}{}, nil)}, 0, false, false},
	}
	for _, tt := range tests {
		t.Run(tt.role, func(t *testing.T) {
			require.NoError(t, iamManager.CreateRole(ctx, "", tt.role, &RoleDefinition{
				RoleName:         tt.role,
				TrustPolicy:      &policy.PolicyDocument{Version: "2012-10-17", Statement: tt.statements},
				AttachedPolicies: []string{"LDAPUserPolicy"},
			}))
			roleArn := "arn:aws:iam::role/" + tt.role

			request := &sts.AssumeRoleWithCredentialsRequest{
				RoleArn:         roleArn,
				Username:        "testuser",
				Password:        "testpass",
				RoleSessionName: "ldap-session",
				ProviderName:    "test-ldap",
			}
			if tt.duration > 0 {
				request.DurationSeconds = &tt.duration
			}
			response, err := iamManager.AssumeRoleWithCredentials(ctx, request)
			if tt.allow {
				require.NoError(t, err)
				assert.NotNil(t, response)
			} else {
				assert.Error(t, err)
				assert.Nil(t, response)
			}

			err = iamManager.ValidateTrustPolicyForCredentials(ctx, roleArn, &providers.ExternalIdentity{
				UserID:   "testuser",
				Provider: "test-ldap",
			})
			if tt.allowVend {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func createConditionalRole(t *testing.T, iamManager *IAMManager, name, provider, action string, condition map[string]map[string]interface{}) string {
	require.NoError(t, iamManager.CreateRole(context.Background(), "", name, &RoleDefinition{
		RoleName: name,
		TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
			Effect:    "Allow",
			Principal: map[string]interface{}{"Federated": provider},
			Action:    []string{action},
			Condition: condition,
		}}},
		AttachedPolicies:   []string{"LDAPUserPolicy"},
		MaxSessionDuration: 3600,
	}))
	return "arn:aws:iam::role/" + name
}

// Both trust checks of a request see the duration it asked for, not the one
// the role capped it to.
func TestCredentialsTrustPolicySeesTheRequestedDuration(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	roleArn := createConditionalRole(t, iamManager, "RequestedLongSession", "test-ldap", "sts:AssumeRoleWithCredentials",
		map[string]map[string]interface{}{"NumericEquals": {"sts:DurationSeconds": 7200}})
	duration := int64(7200)
	response, err := iamManager.AssumeRoleWithCredentials(context.Background(), &sts.AssumeRoleWithCredentialsRequest{
		RoleArn:         roleArn,
		Username:        "testuser",
		Password:        "testpass",
		RoleSessionName: "ldap-session",
		ProviderName:    "test-ldap",
		DurationSeconds: &duration,
	})
	require.NoError(t, err)
	assert.NotNil(t, response)
}

// The session name given to the typed web identity API reaches its trust policy.
func TestWebIdentityTrustPolicySeesTheSessionName(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	roleArn := createConditionalRole(t, iamManager, "NamedWebSession", "test-oidc", "sts:AssumeRoleWithWebIdentity",
		map[string]map[string]interface{}{"StringLike": {"sts:RoleSessionName": "app-*"}})
	token := createTestJWT(t, "https://test-issuer.com", "test-user-123", "test-signing-key")
	for name, allow := range map[string]bool{"app-1": true, "job-1": false} {
		response, err := iamManager.AssumeRoleWithWebIdentity(context.Background(), &sts.AssumeRoleWithWebIdentityRequest{
			RoleArn:          roleArn,
			WebIdentityToken: token,
			RoleSessionName:  name,
		})
		if allow {
			require.NoError(t, err, name)
			assert.NotNil(t, response, name)
		} else {
			assert.Error(t, err, name)
		}
	}
}

// Both trust checks of a web identity request see the duration it asked for.
func TestWebIdentityTrustPolicySeesTheRequestedDuration(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	roleArn := createConditionalRole(t, iamManager, "RequestedLongWebSession", "test-oidc", "sts:AssumeRoleWithWebIdentity",
		map[string]map[string]interface{}{"NumericEquals": {"sts:DurationSeconds": 7200}})
	duration := int64(7200)
	response, err := iamManager.AssumeRoleWithWebIdentity(context.Background(), &sts.AssumeRoleWithWebIdentityRequest{
		RoleArn:          roleArn,
		WebIdentityToken: createTestJWT(t, "https://test-issuer.com", "test-user-123", "test-signing-key"),
		RoleSessionName:  "app-1",
		DurationSeconds:  &duration,
	})
	require.NoError(t, err)
	assert.NotNil(t, response)
}

// A web identity request that names no duration has none in either trust
// check, though the role caps the default one on the way to STS.
func TestWebIdentityTrustPolicySeesAnOmittedDuration(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	iamManager.stsService.Config.TokenDuration = sts.FlexibleDuration{Duration: 2 * time.Hour}
	roleArn := createConditionalRole(t, iamManager, "DefaultWebSession", "test-oidc", "sts:AssumeRoleWithWebIdentity",
		map[string]map[string]interface{}{"Null": {"sts:DurationSeconds": "true"}})
	response, err := iamManager.AssumeRoleWithWebIdentity(context.Background(), &sts.AssumeRoleWithWebIdentityRequest{
		RoleArn:          roleArn,
		WebIdentityToken: createTestJWT(t, "https://test-issuer.com", "test-user-123", "test-signing-key"),
		RoleSessionName:  "app-1",
	})
	require.NoError(t, err)
	assert.NotNil(t, response)
}
