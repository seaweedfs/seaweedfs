package s3api

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/golang-jwt/jwt/v5"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/oidc"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/providers"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A raw OIDC token sent as Authorization: Bearer must clear the same role
// trust-policy gate as AssumeRoleWithWebIdentity. The provider's role mapping
// alone must not mint a principal for a role whose trust policy rejects the
// token's federated provider.
func TestOIDCBearerEnforcesRoleTrustPolicy(t *testing.T) {
	ctx := context.Background()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	jwks := map[string]interface{}{
		"keys": []map[string]interface{}{{
			"kty": "RSA",
			"kid": "bearer-test-key",
			"use": "sig",
			"alg": "RS256",
			"n":   base64.RawURLEncoding.EncodeToString(key.PublicKey.N.Bytes()),
			"e":   "AQAB",
		}},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/jwks" {
			json.NewEncoder(w).Encode(jwks)
		}
	}))
	defer server.Close()

	provider := oidc.NewOIDCProvider("test-oidc")
	require.NoError(t, provider.Initialize(&oidc.OIDCConfig{
		Issuer:   server.URL,
		ClientID: "test-client",
		JWKSUri:  server.URL + "/jwks",
		RoleMapping: &providers.RoleMapping{
			Rules: []providers.MappingRule{
				{Claim: "groups", Value: "denied-group", Role: "arn:aws:iam::role/BearerDeniedRole"},
				{Claim: "groups", Value: "trusted-group", Role: "arn:aws:iam::role/BearerTrustedRole"},
				{Claim: "groups", Value: "office-group", Role: "arn:aws:iam::role/BearerOfficeRole"},
			},
		},
	}))

	iamManager := integration.NewIAMManager()
	require.NoError(t, iamManager.Initialize(&integration.IAMConfig{
		STS: &sts.STSConfig{
			TokenDuration:    sts.FlexibleDuration{Duration: time.Hour},
			MaxSessionLength: sts.FlexibleDuration{Duration: 12 * time.Hour},
			Issuer:           "test-sts",
			SigningKey:       []byte("test-signing-key-32-characters-long"),
		},
		Policy: &policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"},
		Roles:  &integration.RoleStoreConfig{StoreType: "memory"},
	}, func() string { return "localhost:8888" }))
	require.NoError(t, iamManager.RegisterIdentityProvider(provider))

	require.NoError(t, iamManager.CreatePolicy(ctx, "", "BearerTestPolicy", &policy.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy.Statement{{
			Effect:   "Allow",
			Action:   []string{"s3:*"},
			Resource: []string{"arn:aws:s3:::*", "arn:aws:s3:::*/*"},
		}},
	}))

	trustPolicy := func(federatedProvider string) *policy.PolicyDocument {
		return &policy.PolicyDocument{
			Version: "2012-10-17",
			Statement: []policy.Statement{{
				Effect:    "Allow",
				Principal: map[string]interface{}{"Federated": federatedProvider},
				Action:    []string{"sts:AssumeRoleWithWebIdentity"},
			}},
		}
	}
	// trusts a different federated provider than the one issuing the token
	require.NoError(t, iamManager.CreateRole(ctx, "", "BearerDeniedRole", &integration.RoleDefinition{
		RoleName:         "BearerDeniedRole",
		TrustPolicy:      trustPolicy("other-provider"),
		AttachedPolicies: []string{"BearerTestPolicy"},
	}))
	require.NoError(t, iamManager.CreateRole(ctx, "", "BearerTrustedRole", &integration.RoleDefinition{
		RoleName:         "BearerTrustedRole",
		TrustPolicy:      trustPolicy("test-oidc"),
		AttachedPolicies: []string{"BearerTestPolicy"},
	}))

	officeTrust := trustPolicy("test-oidc")
	officeTrust.Statement[0].Condition = map[string]map[string]interface{}{"IpAddressIfExists": {"aws:SourceIp": "192.0.2.0/24"}}
	require.NoError(t, iamManager.CreateRole(ctx, "", "BearerOfficeRole", &integration.RoleDefinition{
		RoleName:         "BearerOfficeRole",
		TrustPolicy:      officeTrust,
		AttachedPolicies: []string{"BearerTestPolicy"},
	}))

	signJWT := func(groups ...string) string {
		token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
			"iss":    server.URL,
			"sub":    "bearer-user",
			"aud":    "test-client",
			"exp":    time.Now().Add(time.Hour).Unix(),
			"iat":    time.Now().Unix(),
			"groups": groups,
		})
		token.Header["kid"] = "bearer-test-key"
		signed, err := token.SignedString(key)
		require.NoError(t, err)
		return signed
	}

	s3iam := NewS3IAMIntegration(iamManager, "localhost:8888")
	authenticateFrom := func(address, token string) (*IAMIdentity, s3err.ErrorCode) {
		req := httptest.NewRequest("GET", "/test-bucket/test-object", http.NoBody)
		req.RemoteAddr = address + ":1234"
		req.Header.Set("Authorization", "Bearer "+token)
		return s3iam.AuthenticateJWT(ctx, req)
	}
	authenticate := func(token string) (*IAMIdentity, s3err.ErrorCode) { return authenticateFrom("192.0.2.1", token) }

	deniedToken := signJWT("denied-group")

	// negative control: STS refuses to issue a session for this token and role
	_, err = iamManager.AssumeRoleWithWebIdentity(ctx, &sts.AssumeRoleWithWebIdentityRequest{
		RoleArn:          "arn:aws:iam::role/BearerDeniedRole",
		WebIdentityToken: deniedToken,
		RoleSessionName:  "trust-policy-check",
	})
	require.ErrorContains(t, err, "trust policy")

	// the direct bearer path must reject the same token
	identity, errCode := authenticate(deniedToken)
	assert.Equal(t, s3err.ErrAccessDenied, errCode)
	assert.Nil(t, identity)

	// a role whose trust policy trusts the issuing provider still works
	identity, errCode = authenticate(signJWT("trusted-group"))
	require.Equal(t, s3err.ErrNone, errCode)
	assert.Equal(t, "arn:aws:iam::role/BearerTrustedRole", identity.Principal)

	// a trust policy sees where the request comes from
	_, errCode = authenticateFrom("192.0.2.1", signJWT("office-group"))
	assert.Equal(t, s3err.ErrNone, errCode)
	_, errCode = authenticateFrom("198.51.100.1", signJWT("office-group"))
	assert.Equal(t, s3err.ErrAccessDenied, errCode)
}

// An OIDC bearer token's aws:userid claim is server-asserted from the
// verified (sub, iss) pair: a token-supplied value is overwritten, and a
// token without a subject is rejected outright.
func TestOIDCBearerUserIDIsIssuerScoped(t *testing.T) {
	ctx := context.Background()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	jwks := map[string]interface{}{
		"keys": []map[string]interface{}{{
			"kty": "RSA",
			"kid": "bearer-test-key",
			"use": "sig",
			"alg": "RS256",
			"n":   base64.RawURLEncoding.EncodeToString(key.PublicKey.N.Bytes()),
			"e":   "AQAB",
		}},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/jwks" {
			json.NewEncoder(w).Encode(jwks)
		}
	}))
	defer server.Close()

	provider := oidc.NewOIDCProvider("test-oidc")
	require.NoError(t, provider.Initialize(&oidc.OIDCConfig{
		Issuer:   server.URL,
		ClientID: "test-client",
		JWKSUri:  server.URL + "/jwks",
		RoleMapping: &providers.RoleMapping{
			Rules: []providers.MappingRule{
				{Claim: "groups", Value: "trusted-group", Role: "arn:aws:iam::role/BearerTrustedRole"},
			},
		},
	}))

	iamManager := integration.NewIAMManager()
	require.NoError(t, iamManager.Initialize(&integration.IAMConfig{
		STS: &sts.STSConfig{
			TokenDuration:    sts.FlexibleDuration{Duration: time.Hour},
			MaxSessionLength: sts.FlexibleDuration{Duration: 12 * time.Hour},
			Issuer:           "test-sts",
			SigningKey:       []byte("test-signing-key-32-characters-long"),
		},
		Policy: &policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"},
		Roles:  &integration.RoleStoreConfig{StoreType: "memory"},
	}, func() string { return "localhost:8888" }))
	require.NoError(t, iamManager.RegisterIdentityProvider(provider))
	require.NoError(t, iamManager.CreatePolicy(ctx, "", "BearerTestPolicy", &policy.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy.Statement{{
			Effect:   "Allow",
			Action:   []string{"s3:*"},
			Resource: []string{"arn:aws:s3:::*", "arn:aws:s3:::*/*"},
		}},
	}))
	require.NoError(t, iamManager.CreateRole(ctx, "", "BearerTrustedRole", &integration.RoleDefinition{
		RoleName: "BearerTrustedRole",
		TrustPolicy: &policy.PolicyDocument{
			Version: "2012-10-17",
			Statement: []policy.Statement{{
				Effect:    "Allow",
				Principal: map[string]interface{}{"Federated": "test-oidc"},
				Action:    []string{"sts:AssumeRoleWithWebIdentity"},
			}},
		},
		AttachedPolicies: []string{"BearerTestPolicy"},
	}))

	sign := func(extra map[string]interface{}) string {
		claims := jwt.MapClaims{
			"iss":    server.URL,
			"aud":    "test-client",
			"exp":    time.Now().Add(time.Hour).Unix(),
			"iat":    time.Now().Unix(),
			"groups": []string{"trusted-group"},
		}
		for k, v := range extra {
			claims[k] = v
		}
		token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
		token.Header["kid"] = "bearer-test-key"
		signed, err := token.SignedString(key)
		require.NoError(t, err)
		return signed
	}

	s3iam := NewS3IAMIntegration(iamManager, "localhost:8888")
	authenticate := func(token string) (*IAMIdentity, s3err.ErrorCode) {
		req := httptest.NewRequest("GET", "/test-bucket/test-object", http.NoBody)
		req.Header.Set("Authorization", "Bearer "+token)
		return s3iam.AuthenticateJWT(ctx, req)
	}

	identity, errCode := authenticate(sign(map[string]interface{}{
		"sub":        "bearer-user",
		"aws:userid": "admin",
	}))
	require.Equal(t, s3err.ErrNone, errCode)
	assert.Equal(t,
		sts.ComputeParentUser("bearer-user", server.URL),
		identity.Claims["aws:userid"],
		"the token-supplied aws:userid must be overwritten with the verified (sub, iss) hash")
	assert.Equal(t, "bearer-user", identity.Claims["sub"])
	assert.Equal(t, server.URL, identity.Claims["iss"])
	assert.Equal(t, server.URL, identity.Claims["seaweed:oidc-issuers"],
		"the registered provider's issuer must be asserted as trusted for legacy-owner anchoring")

	_, errCode = authenticate(sign(map[string]interface{}{"sub": ""}))
	assert.Equal(t, s3err.ErrAccessDenied, errCode, "a token with no subject must not authenticate")

	assert.Equal(t, sts.ComputeParentUser("bearer-user", server.URL), identity.Name)
	assert.Equal(t, sts.ComputeParentUser("bearer-user", server.URL), identity.Account.Id)
	assert.Equal(t, "bearer-user", identity.Account.DisplayName)

	// The user alice and the federated alice are two callers.
	require.NoError(t, iamManager.CreatePolicy(ctx, "", "ManageUsers", &policy.PolicyDocument{
		Version:   "2012-10-17",
		Statement: []policy.Statement{{Effect: "Allow", Action: []string{"iam:*"}, Resource: []string{"*"}}},
	}))
	alice := &Identity{Name: "alice", Account: &Account{Id: "alice"}}
	iam := &IdentityAccessManagement{
		isAuthEnabled:  true,
		iamIntegration: s3iam,
		identities:     []*Identity{alice},
		nameToIdentity: map[string]*Identity{"alice": alice},
		groups:         map[string]*iam_pb.Group{"operators": {Name: "operators", PolicyNames: []string{"ManageUsers"}}},
		userGroups:     map[string][]string{"alice": {"operators"}},
	}
	authenticateAs := func(subject string) (*http.Request, *Identity) {
		req := httptest.NewRequest("POST", "/", http.NoBody)
		req.Header.Set("Authorization", "Bearer "+sign(map[string]interface{}{"sub": subject}))
		caller, errCode := iam.AuthenticateRequest(req)
		require.Equal(t, s3err.ErrNone, errCode)
		req.Header.Set(s3_constants.AmzAccountId, caller.Account.Id)
		return req.WithContext(recordIdentityInContext(req, caller)), caller
	}
	req, federated := authenticateAs("alice")
	assert.Empty(t, iam.attachedPolicyNames(federated), "the groups of a user are not for a token with that subject")
	assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(req, federated, "CreateAccessKey", "alice"))
	assert.Equal(t, s3err.ErrNone, iam.VerifyActionPermission(req, federated, s3_constants.ACTION_READ, "b", "o"), "the role still counts")

	// What a caller created when its bare subject was recorded stays its own,
	// unless the subject can be somebody else.
	s3a := &S3ApiServer{iam: iam, bucketRegistry: NewBucketRegistry(nil)}
	owns := func(subject, owner string) bool {
		req, caller := authenticateAs(subject)
		s3a.bucketRegistry.setMetadataCache(&BucketMetaData{Name: "b", Owner: &s3.Owner{ID: &owner}})
		owned := isBucketOwnedByIdentity(owner, caller)
		assert.Equal(t, owned, s3a.checkAccessByOwnership(req, "b") == s3err.ErrNone, "%s, owner %q", subject, owner)
		return owned
	}
	assert.True(t, owns("carol", sts.ComputeParentUser("carol", server.URL)))
	assert.True(t, owns("carol", "carol"))
	assert.False(t, owns("carol", "dave"))
	assert.False(t, owns("carol", ""))
	assert.False(t, owns("alice", "alice"), "a user has that name")
	assert.False(t, owns("alice", ""))
	assert.False(t, owns("admin", "admin"))

	second := oidc.NewOIDCProvider("second-oidc")
	require.NoError(t, second.Initialize(&oidc.OIDCConfig{Issuer: server.URL + "/second", ClientID: "test-client", JWKSUri: server.URL + "/jwks"}))
	require.NoError(t, iamManager.RegisterIdentityProvider(second))
	assert.False(t, owns("carol", "carol"), "either provider can have a carol")
	assert.True(t, owns("carol", sts.ComputeParentUser("carol", server.URL)))
}

// flakyListOIDCStore fails ListProviders on demand, standing in for a
// filer-backed provider store that cannot be read.
type flakyListOIDCStore struct {
	integration.OIDCProviderStore
	fail atomic.Bool
}

func (s *flakyListOIDCStore) ListProviders(ctx context.Context, filerAddress string) ([]*integration.OIDCProviderRecord, error) {
	if s.fail.Load() {
		return nil, fmt.Errorf("list OIDC providers: simulated outage")
	}
	return s.OIDCProviderStore.ListProviders(ctx, filerAddress)
}

// A failed store listing must not pass the registered providers off as the
// complete trusted set: hidden issuers could shrink the reported set to one
// entry, the only shape under which a legacy bare subject re-anchors.
func TestTrustedOIDCIssuersFailsClosedOnStoreError(t *testing.T) {
	ctx := context.Background()

	iamManager := integration.NewIAMManager()
	s3iam := NewS3IAMIntegration(iamManager, "")

	// No provider store at all: registered providers are the complete set —
	// there is nowhere an issuer could hide behind a listing failure.
	assert.Empty(t, s3iam.trustedOIDCIssuers(ctx))

	mem := integration.NewMemoryOIDCProviderStore()
	require.NoError(t, mem.StoreProvider(ctx, "", &integration.OIDCProviderRecord{
		ARN: "arn:aws:iam::111122223333:oidc-provider/idp.example.com",
		URL: "https://idp.example.com",
	}))
	store := &flakyListOIDCStore{OIDCProviderStore: mem}
	iamManager.SetOIDCProviderStore(store)

	assert.Equal(t, []string{"https://idp.example.com"}, s3iam.trustedOIDCIssuers(ctx))

	store.fail.Store(true)
	assert.Empty(t, s3iam.trustedOIDCIssuers(ctx),
		"a failed listing must report no trusted issuers, not the partial registered set")
}

// An OIDC token gives the same access whether it is sent as it is or exchanged
// for a session: conditions see the same tags and roles.
func TestOIDCBearerHasTheTagsAndRolesOfItsSession(t *testing.T) {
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
		AllowedPrincipalTagKeys: []string{"team"},
		RoleMapping:             &providers.RoleMapping{DefaultRole: roleArn},
	}))
	manager := newTestSTSIntegrationManager(t)
	require.NoError(t, manager.RegisterIdentityProvider(provider))

	statement := func(effect, bucket, operator, key, value string) policy.Statement {
		return policy.Statement{
			Effect: effect, Action: []string{"s3:GetObject"}, Resource: []string{"arn:aws:s3:::" + bucket + "/*"},
			Condition: map[string]map[string]interface{}{operator: {key: value}},
		}
	}
	require.NoError(t, manager.CreatePolicy(ctx, "", "StaffData", &policy.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy.Statement{
			{Effect: "Allow", Action: []string{"s3:GetObject"}, Resource: []string{"arn:aws:s3:::all-*/*"}},
			statement("Deny", "all-but-team-blue", "StringEquals", "aws:PrincipalTag/team", "blue"),
			statement("Deny", "all-but-role-blue", "StringEquals", "jwt:roles", "blue"),
			statement("Deny", "all-with-tag-not-allowed", "StringEquals", "aws:PrincipalTag/site", "blue"),
			statement("Allow", "not-team-blue", "StringNotEquals", "aws:PrincipalTag/team", "blue"),
			statement("Allow", "not-role-blue", "StringNotEquals", "jwt:roles", "blue"),
			statement("Allow", "team-red", "StringEquals", "aws:PrincipalTag/team", "red"),
			statement("Allow", "role-red", "StringEquals", "jwt:roles", "red"),
			statement("Allow", "mapped-role", "StringEquals", "jwt:roles", roleArn),
		},
	}))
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
	s3iam := NewS3IAMIntegration(manager, "")

	buckets := []string{
		"all-but-team-blue", "all-but-role-blue", "all-with-tag-not-allowed",
		"not-team-blue", "not-role-blue", "team-red", "role-red", "mapped-role",
	}
	for _, tt := range []struct {
		name    string
		claims  jwt.MapClaims
		allowed []string
	}{
		{
			"blue",
			jwt.MapClaims{"roles": []string{"blue"}, oidc.PrincipalTagsClaim: map[string]string{"team": "blue", "site": "blue"}},
			[]string{"all-with-tag-not-allowed"},
		},
		{
			"red",
			jwt.MapClaims{"roles": []string{"red"}, oidc.PrincipalTagsClaim: map[string]string{"team": "red"}},
			[]string{"all-but-team-blue", "all-but-role-blue", "all-with-tag-not-allowed", "not-team-blue", "not-role-blue", "team-red", "role-red"},
		},
		{
			"two teams",
			jwt.MapClaims{oidc.PrincipalTagsClaim: map[string][]string{"team": {"red", "blue"}}},
			[]string{"all-but-role-blue", "all-with-tag-not-allowed", "not-role-blue", "team-red"},
		},
		{
			"role as a string",
			jwt.MapClaims{"roles": "blue"},
			[]string{"all-but-team-blue", "all-with-tag-not-allowed", "not-team-blue"},
		},
		{
			"no tags and no roles",
			jwt.MapClaims{},
			[]string{"all-but-team-blue", "all-but-role-blue", "all-with-tag-not-allowed", "not-team-blue", "not-role-blue"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tt.claims["iss"], tt.claims["sub"], tt.claims["aud"] = server.URL, "alice", "test-client"
			tt.claims["iat"], tt.claims["exp"] = time.Now().Unix(), time.Now().Add(time.Hour).Unix()
			token := jwt.NewWithClaims(jwt.SigningMethodRS256, tt.claims)
			token.Header["kid"] = "bearer-test-key"
			signed, err := token.SignedString(key)
			require.NoError(t, err)

			req := httptest.NewRequest(http.MethodGet, "/", http.NoBody)
			req.Header.Set("Authorization", "Bearer "+signed)
			bearer, errCode := s3iam.AuthenticateJWT(ctx, req)
			require.Equal(t, s3err.ErrNone, errCode)

			response, err := manager.AssumeRoleWithWebIdentity(ctx, &sts.AssumeRoleWithWebIdentityRequest{
				RoleArn: roleArn, WebIdentityToken: signed, RoleSessionName: "app",
			})
			require.NoError(t, err)
			session, errCode := authenticateSessionToken(t, s3iam, response.Credentials.SessionToken)
			require.Equal(t, s3err.ErrNone, errCode)

			for name, identity := range map[string]*IAMIdentity{"bearer": bearer, "session": session} {
				var allowed []string
				for _, bucket := range buckets {
					if authorizeGet(ctx, s3iam, identity, bucket) {
						allowed = append(allowed, bucket)
					}
				}
				assert.Equal(t, tt.allowed, allowed, name)
			}
		})
	}
}
