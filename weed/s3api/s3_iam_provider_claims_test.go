package s3api

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/oidc"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/providers"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// What the gateway knows of a request and its caller is not taken from the
// claims of a token. A claim is there for policies under its jwt: name.
func TestProviderClaimsDoNotSetGatewayContextKeys(t *testing.T) {
	ctx := context.Background()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"keys": []map[string]interface{}{{
			"kty": "RSA", "kid": "bearer-test-key", "use": "sig", "alg": "RS256", "e": "AQAB",
			"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
		}}})
	}))
	defer server.Close()

	const roleArn = "arn:aws:iam::role/Staff"
	provider := oidc.NewOIDCProvider("test-oidc")
	require.NoError(t, provider.Initialize(&oidc.OIDCConfig{
		Issuer: server.URL, ClientID: "test-client", JWKSUri: server.URL + "/jwks",
		RoleMapping: &providers.RoleMapping{DefaultRole: roleArn},
	}))
	manager := newTestSTSIntegrationManager(t)
	require.NoError(t, manager.RegisterIdentityProvider(provider))

	conditions := map[string][2]string{
		"own-subject":      {"jwt:sub", "alice"},
		"own-admin-claim":  {"jwt:is_admin", "true"},
		"own-prefixed":     {"jwt:team", "blue"},
		"own-namespaced":   {"jwt:custom:dept", "blue"},
		"own-role-claim":   {"jwt:role", "auditor"},
		"own-issuer":       {"jwt:iss", server.URL},
		"other-subject":    {"jwt:sub", "claimed"},
		"other-issuer":     {"jwt:iss", "claimed"},
		"account":          {"aws:PrincipalAccount", "claimed"},
		"provider":         {"aws:FederatedProvider", "claimed"},
		"user":             {"aws:username", "claimed"},
		"user-id":          {"aws:userid", "claimed"},
		"arn":              {"aws:PrincipalArn", "claimed"},
		"principal-type":   {"aws:principaltype", "claimed"},
		"referer":          {"aws:Referer", "claimed"},
		"session-name-key": {"sts:RoleSessionName", "claimed"},
	}
	claims := jwt.MapClaims{
		"iss": server.URL, "sub": "alice", "aud": "test-client",
		"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(),
		"is_admin": true, "role": "auditor", "jwt:team": "blue", "custom:dept": "blue", "jwt:custom:dept": "other", "principal": "claimed", "referer": "claimed",
	}
	var statements []policy.Statement
	for bucket, condition := range conditions {
		if condition[1] == "claimed" {
			claims[condition[0]] = "claimed"
		}
		statements = append(statements, policy.Statement{
			Effect: "Allow", Action: []string{"s3:GetObject"}, Resource: []string{"arn:aws:s3:::" + bucket + "/*"},
			Condition: map[string]map[string]interface{}{"StringEquals": {condition[0]: condition[1]}},
		})
	}
	// The token has none of these claims, whatever fields the session has.
	sessionFields := []string{"sid", "snam", "typ", "assumed", "idp", "ext_uid", "prov_iss", "puid", "assumed_at", "max_dur", "key_exp", "req_ctx", "exp", "iat", "nbf", "jti"}
	for _, field := range sessionFields {
		statements = append(statements, policy.Statement{
			Effect: "Allow", Action: []string{"s3:GetObject"}, Resource: []string{"arn:aws:s3:::field-" + field + "/*"},
			Condition: map[string]map[string]interface{}{"Null": {"jwt:" + field: "false"}},
		})
	}
	require.NoError(t, manager.CreatePolicy(ctx, "", "StaffData", &policy.PolicyDocument{Version: "2012-10-17", Statement: statements}))
	require.NoError(t, manager.CreateRole(ctx, "", "Staff", &integration.RoleDefinition{
		RoleName: "Staff",
		TrustPolicy: &policy.PolicyDocument{
			Version: "2012-10-17",
			Statement: []policy.Statement{{
				Effect: "Allow", Principal: map[string]interface{}{"Federated": "test-oidc"}, Action: []string{"sts:AssumeRoleWithWebIdentity"},
			}},
		},
		AttachedPolicies: []string{"StaffData"},
	}))
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	token.Header["kid"] = "bearer-test-key"
	signed, err := token.SignedString(key)
	require.NoError(t, err)
	iam := &IdentityAccessManagement{isAuthEnabled: true, iamIntegration: NewS3IAMIntegration(manager, "")}

	bearer := httptest.NewRequest(http.MethodGet, "/", http.NoBody)
	bearer.Header.Set("Authorization", "Bearer "+signed)
	response, err := manager.AssumeRoleWithWebIdentity(ctx, &sts.AssumeRoleWithWebIdentityRequest{
		RoleArn: roleArn, WebIdentityToken: signed, RoleSessionName: "app",
	})
	require.NoError(t, err)
	session := httptest.NewRequest(http.MethodGet, "/", http.NoBody)
	session.Header.Set("X-Amz-Security-Token", response.Credentials.SessionToken)

	bearerIdentity, errCode := iam.authenticateJWTWithIAM(bearer)
	require.Equal(t, s3err.ErrNone, errCode)
	sessionIdentity, _, errCode := iam.validateSTSSessionToken(session, response.Credentials.SessionToken, response.Credentials.AccessKeyId)
	require.Equal(t, s3err.ErrNone, errCode)

	for name, caller := range map[string]struct {
		request  *http.Request
		identity *Identity
	}{"bearer": {bearer, bearerIdentity}, "session": {session, sessionIdentity}} {
		allowed := func(bucket string) bool {
			r := caller.request.Clone(ctx)
			r.URL.Path = "/" + bucket + "/file.txt"
			return iam.VerifyActionPermission(r, caller.identity, s3_constants.ACTION_READ, bucket, "file.txt") == s3err.ErrNone
		}
		assert.False(t, allowed("no-statement"), name)
		assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(caller.request, caller.identity, "CreateUser", "bob"), name)
		for bucket := range conditions {
			assert.Equal(t, strings.HasPrefix(bucket, "own-"), allowed(bucket), "%s: %s", name, bucket)
		}
		for _, field := range sessionFields {
			assert.False(t, allowed("field-"+field), "%s: %s", name, field)
		}
	}
}
