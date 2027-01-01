package integration

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A trust policy can name the provider of a token by its ARN, and the claims of
// the token by the issuer, as the documentation of AWS and of GitHub Actions has
// it. The provider can be from the IAM API or from the config file.
func TestTrustPolicyForWebIdentityAsInAWS(t *testing.T) {
	ctx := context.Background()
	const (
		github = "https://token.actions.githubusercontent.com"
		kube   = "https://oidc.kube.example/id/CLUSTER"
		static = "https://sso.example/realms/main/"
	)
	newManager := func(accountID string) *IAMManager {
		m := NewIAMManager()
		require.NoError(t, m.Initialize(&IAMConfig{
			STS: &sts.STSConfig{
				TokenDuration: sts.FlexibleDuration{Duration: time.Hour}, MaxSessionLength: sts.FlexibleDuration{Duration: 12 * time.Hour},
				Issuer: "test-sts", SigningKey: []byte("test-signing-key-32-characters-long"), AccountId: accountID,
				Providers: []*sts.ProviderConfig{{Name: "sso", Type: sts.ProviderTypeOIDC, Enabled: true,
					Config: map[string]interface{}{"issuer": static, "clientId": "seaweedfs"}}},
			},
			Policy: &policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"},
			Roles:  &RoleStoreConfig{StoreType: "memory"},
		}, func() string { return "localhost:8888" }))
		return m
	}
	global, ofAccount := newManager(""), newManager("111122223333")
	for m, accountID := range map[*IAMManager]string{global: "", ofAccount: "111122223333"} {
		for _, issuer := range []string{github, kube} {
			record, err := PrepareOIDCProviderRecord(accountID, issuer, []string{"sts.amazonaws.com"}, nil)
			require.NoError(t, err)
			require.NoError(t, m.CreateOIDCProvider(ctx, record))
		}
	}
	token := func(issuer, subject string, audience interface{}) string {
		signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
			"iss": issuer, "sub": subject, "aud": audience, "repository": "octo-org/octo-repo", "exp": time.Now().Add(time.Hour).Unix(),
		}).SignedString([]byte("key"))
		require.NoError(t, err)
		return signed
	}
	const branch, account = "repo:octo-org/octo-repo:ref:refs/heads/main", "system:serviceaccount:prod:app"
	fromGithub := token(github, branch, "sts.amazonaws.com")
	fromKube := token(kube, account, []string{"sts.amazonaws.com"})
	fromSSO := token(static, "alice", "seaweedfs")
	equals := func(keysAndValues ...string) map[string]map[string]interface{} {
		block := map[string]interface{}{}
		for i := 0; i < len(keysAndValues); i += 2 {
			block[keysAndValues[i]] = keysAndValues[i+1]
		}
		return map[string]map[string]interface{}{"StringEquals": block}
	}

	for _, tc := range []struct {
		name      string
		m         *IAMManager
		token     string
		federated interface{}
		condition map[string]map[string]interface{}
		want      bool
	}{
		{"issuer", global, fromGithub, github, nil, true},
		{"ARN without an account", global, fromGithub, "arn:aws:iam:::oidc-provider/token.actions.githubusercontent.com", nil, true},
		{"ARN with the default account", global, fromGithub, "arn:aws:iam::000000000000:oidc-provider/token.actions.githubusercontent.com", nil, true},
		{"ARN with another account", global, fromGithub, "arn:aws:iam::999999999999:oidc-provider/token.actions.githubusercontent.com", nil, false},
		{"ARN of another provider", global, fromGithub, "arn:aws:iam:::oidc-provider/oidc.kube.example/id/CLUSTER", nil, false},
		{"one of several ARNs", global, fromGithub, []interface{}{"arn:aws:iam:::oidc-provider/other.example", "arn:aws:iam:::oidc-provider/token.actions.githubusercontent.com"}, nil, true},
		{"ARN with the account of the server", ofAccount, fromGithub, "arn:aws:iam::111122223333:oidc-provider/token.actions.githubusercontent.com", nil, true},
		{"ARN without the account of the server", ofAccount, fromGithub, "arn:aws:iam:::oidc-provider/token.actions.githubusercontent.com", nil, true},
		{"ARN with the default account on a server of another", ofAccount, fromGithub, "arn:aws:iam::000000000000:oidc-provider/token.actions.githubusercontent.com", nil, false},

		{"GitHub, as documented", global, fromGithub, "arn:aws:iam::000000000000:oidc-provider/token.actions.githubusercontent.com",
			equals("token.actions.githubusercontent.com:sub", branch, "token.actions.githubusercontent.com:aud", "sts.amazonaws.com"), true},
		{"GitHub, another branch", global, fromGithub, github, equals("token.actions.githubusercontent.com:sub", branch+"-2"), false},
		{"GitHub, another claim", global, fromGithub, github, equals("token.actions.githubusercontent.com:repository", "octo-org/octo-repo"), true},
		{"key of another issuer", global, fromGithub, github, equals("oidc.kube.example/id/CLUSTER:sub", branch), false},
		{"service account, as documented for EKS", global, fromKube, "arn:aws:iam::000000000000:oidc-provider/oidc.kube.example/id/CLUSTER",
			equals("oidc.kube.example/id/CLUSTER:sub", account, "oidc.kube.example/id/CLUSTER:aud", "sts.amazonaws.com"), true},
		{"service account, oidc:aud", global, fromKube, kube, equals("oidc:sub", account, "oidc:aud", "sts.amazonaws.com"), true},
		{"service account, another audience", global, fromKube, kube, equals("oidc:aud", "vault"), false},

		{"config file, name", global, fromSSO, "sso", equals("oidc:sub", "alice"), true},
		{"config file, issuer", global, fromSSO, static, nil, true},
		{"config file, ARN", global, fromSSO, "arn:aws:iam:::oidc-provider/sso.example/realms/main", equals("sso.example/realms/main/:sub", "alice"), true},
		{"config file, name of another", global, fromGithub, "sso", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, tc.m.CreateRole(ctx, "", "app", &RoleDefinition{TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
				Effect: "Allow", Principal: map[string]interface{}{"Federated": tc.federated},
				Action: []string{"sts:AssumeRoleWithWebIdentity"}, Condition: tc.condition,
			}}}}))
			err := tc.m.ValidateTrustPolicyForWebIdentity(ctx, "arn:aws:iam:::role/app", tc.token, nil)
			assert.Equal(t, tc.want, err == nil, "%v", err)
		})
	}
}

// An empty list of groups is like none: a Deny for everybody who is not in a group
// is for a token with either.
func TestTrustPolicyDeniesATokenWithAnEmptyClaim(t *testing.T) {
	ctx := context.Background()
	m := setupIntegratedIAMSystem(t)
	const issuer = "https://idp.example"
	for key, claim := range map[string]string{"oidc:groups": "groups", "idp.example:groups": "groups", "oidc:aud": "aud", "idp.example:aud": "aud"} {
		require.NoError(t, m.CreateRole(ctx, "", "app", &RoleDefinition{TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{
			{Effect: "Allow", Principal: map[string]interface{}{"Federated": issuer}, Action: []string{"sts:AssumeRoleWithWebIdentity"}},
			{Effect: "Deny", Principal: "*", Action: []string{"sts:AssumeRoleWithWebIdentity"}, Condition: map[string]map[string]interface{}{"StringNotEquals": {key: "staff"}}},
		}}}))
		for name, tc := range map[string]struct {
			claims  jwt.MapClaims
			allowed bool
		}{
			"no claim":      {jwt.MapClaims{}, false},
			"empty list":    {jwt.MapClaims{claim: []string{}}, false},
			"another value": {jwt.MapClaims{claim: []string{"guests"}}, false},
			"the value":     {jwt.MapClaims{claim: []string{"staff"}}, true},
		} {
			tc.claims["iss"], tc.claims["sub"] = issuer, "user"
			signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, tc.claims).SignedString([]byte("key"))
			require.NoError(t, err)
			err = m.ValidateTrustPolicyForWebIdentity(ctx, "arn:aws:iam:::role/app", signed, nil)
			assert.Equal(t, tc.allowed, err == nil, "%s on %s: %v", name, key, err)
		}
	}
}

// A condition compares a claim with the text it has in the token, a number with all of its digits.
func TestTrustPolicySeesClaimsAsTheyAre(t *testing.T) {
	ctx := context.Background()
	m := setupIntegratedIAMSystem(t)
	const issuer = "https://idp.example"
	signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"iss": issuer, "sub": "user", "id": 20240815, "account": int64(9007199254740993), "million": json.Number("1e6"), "half": 0.5,
		"staff": true, "ids": []interface{}{7, "x", map[string]int{"a": 1}}, "access": map[string]interface{}{"roles": []string{"editor"}},
		"levels":  map[string]interface{}{"a": []interface{}{json.Number("7.0"), json.Number("1e6"), int64(9007199254740993)}},
		"hex":     "0x1p53",
		"nothing": nil, "aud": []interface{}{"app", 9},
	}).SignedString([]byte("key"))
	require.NoError(t, err)
	for condition, denied := range map[string]bool{
		`"StringEquals":{"oidc:id":["4711","20240815"]}`:                        true,
		`"StringEquals":{"oidc:id":20240815}`:                                   true,
		`"StringEquals":{"idp.example:id":"20240815"}`:                          true,
		`"StringLike":{"oidc:id":"2024*"}`:                                      true,
		`"StringNotEquals":{"oidc:id":"20240815"}`:                              false,
		`"NumericGreaterThan":{"oidc:id":"20240814"}`:                           true,
		`"StringEquals":{"oidc:account":"9007199254740993"}`:                    true,
		`"StringEquals":{"oidc:account":"9007199254740992"}`:                    false,
		`"StringEquals":{"oidc:account":9007199254740993}`:                      true,
		`"StringNotEquals":{"oidc:account":9007199254740993}`:                   false,
		`"StringEquals":{"oidc:million":"1000000"}`:                             true,
		`"StringEquals":{"oidc:half":"0.5"}`:                                    true,
		`"StringEquals":{"oidc:staff":"true"}`:                                  true,
		`"Bool":{"oidc:staff":"true"}`:                                          true,
		`"StringEquals":{"oidc:ids":"7"}`:                                       true,
		`"ForAllValues:StringEquals":{"oidc:ids":["7","x"]}`:                    false,
		`"ForAllValues:StringEquals":{"oidc:ids":["7","x","{\"a\":1}"]}`:        true,
		`"StringLike":{"oidc:access":"*\"editor\"*"}`:                           true,
		`"StringEquals":{"oidc:levels":"{\"a\":[7,1000000,9007199254740993]}"}`: true,
		`"StringEquals":{"oidc:hex":9007199254740992}`:                          false,
		`"Null":{"oidc:nothing":"true"}`:                                        true,
		`"StringEquals":{"oidc:aud":"app"}`:                                     true,
		`"StringEquals":{"oidc:aud":"9"}`:                                       true,
	} {
		var trust policy.PolicyDocument
		require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Principal":"*","Action":"sts:AssumeRoleWithWebIdentity"},
			{"Effect":"Deny","Principal":"*","Action":"sts:AssumeRoleWithWebIdentity","Condition":{`+condition+`}}]}`), &trust))
		require.NoError(t, m.CreateRole(ctx, "", "app", &RoleDefinition{TrustPolicy: &trust}))
		err := m.ValidateTrustPolicyForWebIdentity(ctx, "arn:aws:iam:::role/app", signed, nil)
		assert.Equal(t, denied, err != nil, "%s: %v", condition, err)
	}
}

// Two accounts can have a provider for the same issuer. A role of the one does not
// trust that of the other.
func TestTrustPolicyNamesTheProviderOfTheAccount(t *testing.T) {
	ctx := context.Background()
	m := setupIntegratedIAMSystem(t)
	const issuer = "https://tenants.example"
	for _, accountID := range []string{"111111111111", "222222222222"} {
		record, err := PrepareOIDCProviderRecord(accountID, issuer, []string{"client"}, nil)
		require.NoError(t, err)
		require.NoError(t, m.CreateOIDCProvider(ctx, record))
	}
	signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"iss": issuer, "sub": "user", "aud": "client"}).SignedString([]byte("key"))
	require.NoError(t, err)
	require.NoError(t, m.CreateRole(ctx, "", "app", &RoleDefinition{TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
		Effect: "Allow", Principal: map[string]interface{}{"Federated": "arn:aws:iam::111111111111:oidc-provider/tenants.example"},
		Action: []string{"sts:AssumeRoleWithWebIdentity"},
	}}}}))
	assert.NoError(t, m.ValidateTrustPolicyForWebIdentity(ctx, "arn:aws:iam::111111111111:role/app", signed, nil))
	assert.Error(t, m.ValidateTrustPolicyForWebIdentity(ctx, "arn:aws:iam::222222222222:role/app", signed, nil))
}

// The claims of a token do not pass for what is known of the request itself, whatever
// the issuer is called.
func TestIssuerConditionKeysAreNotThoseOfTheRequest(t *testing.T) {
	for issuer, prefix := range map[string]string{
		"https://aws": "", "http://sts": "", "https://s3": "", "https://oidc": "", "aws": "", "": "",
		"https://idp.example": "idp.example:", "https://idp/realm": "idp/realm:", "http://localhost:8080": "localhost:8080:", "https://aws/": "aws/:",
	} {
		requestContext := map[string]interface{}{}
		addIssuerConditionKeys(requestContext, map[string]interface{}{"iss": issuer, "PrincipalArn": "arn:aws:iam:::role/admin"})
		want := map[string]interface{}{}
		if prefix != "" {
			want[prefix+"PrincipalArn"], want[prefix+"iss"] = "arn:aws:iam:::role/admin", issuer
		}
		assert.Equal(t, want, requestContext, issuer)
	}
}

// A token of an issuer called aws does not get a role that trusts somebody else.
func TestTrustPolicyIsNotMetByTheNameOfTheIssuer(t *testing.T) {
	ctx := context.Background()
	m := setupIntegratedIAMSystem(t)
	const admin = "arn:aws:iam:::role/admin"
	require.NoError(t, m.CreateRole(ctx, "", "app", &RoleDefinition{TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{
		{Effect: "Allow", Principal: map[string]interface{}{"AWS": admin}, Action: []string{"sts:AssumeRole", "sts:AssumeRoleWithWebIdentity"}},
		{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRoleWithWebIdentity"}, Condition: map[string]map[string]interface{}{"ArnEquals": {"aws:PrincipalArn": admin}}},
	}}}))
	for _, issuer := range []string{"https://aws", "aws", "https://idp.example"} {
		signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"iss": issuer, "sub": "user", "PrincipalArn": admin}).SignedString([]byte("key"))
		require.NoError(t, err)
		assert.Error(t, m.ValidateTrustPolicyForWebIdentity(ctx, "arn:aws:iam:::role/app", signed, nil), issuer)
	}
}
