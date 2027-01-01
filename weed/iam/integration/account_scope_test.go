package integration

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetProviderByIssuerAndAccount(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryOIDCProviderStore()

	// Two providers for the same issuer, scoped to different accounts.
	must := func(rec *OIDCProviderRecord) {
		if err := store.StoreProvider(ctx, "", rec); err != nil {
			t.Fatalf("store: %v", err)
		}
	}
	must(&OIDCProviderRecord{
		AccountID: "111",
		ARN:       "arn:aws:iam::111:oidc-provider/idp.example",
		URL:       "https://idp.example",
		ClientIDs: []string{"a"},
	})
	must(&OIDCProviderRecord{
		AccountID: "222",
		ARN:       "arn:aws:iam::222:oidc-provider/idp.example",
		URL:       "https://idp.example",
		ClientIDs: []string{"b"},
	})

	t.Run("matching account returns scoped record", func(t *testing.T) {
		rec, err := store.GetProviderByIssuerAndAccount(ctx, "", "https://idp.example", "111")
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		if rec.AccountID != "111" {
			t.Fatalf("unexpected record: %+v", rec)
		}
	})

	t.Run("unknown account is rejected", func(t *testing.T) {
		if _, err := store.GetProviderByIssuerAndAccount(ctx, "", "https://idp.example", "999"); err == nil {
			t.Fatal("expected error for cross-account use")
		}
	})

	t.Run("global provider satisfies any account", func(t *testing.T) {
		must(&OIDCProviderRecord{
			AccountID: "",
			ARN:       "arn:aws:iam:::oidc-provider/global.example",
			URL:       "https://global.example",
			ClientIDs: []string{"x"},
		})
		rec, err := store.GetProviderByIssuerAndAccount(ctx, "", "https://global.example", "anything")
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		if rec.AccountID != "" {
			t.Fatalf("expected global record, got AccountID=%q", rec.AccountID)
		}
	})

	t.Run("empty caller account accepts any record", func(t *testing.T) {
		rec, err := store.GetProviderByIssuerAndAccount(ctx, "", "https://idp.example", "")
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		if rec == nil {
			t.Fatal("expected a record")
		}
	})
}

// The provider that validates a web identity token is that of the account of the role,
// as the role is stored. A role without an account belongs to that of the server.
func TestWebIdentityProviderIsThatOfTheStoredRole(t *testing.T) {
	ctx := context.Background()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	newIssuer := func() string {
		var server *httptest.Server
		server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			json.NewEncoder(w).Encode(map[string]interface{}{
				"issuer":   server.URL,
				"jwks_uri": server.URL + "/jwks",
				"keys": []map[string]interface{}{{
					"kty": "RSA", "kid": "scope-key", "n": base64.RawURLEncoding.EncodeToString(key.PublicKey.N.Bytes()), "e": "AQAB",
				}},
			})
		}))
		t.Cleanup(server.Close)
		return server.URL
	}
	const first, second = "111111111111", "222222222222"
	// The config file has static, and staff, which account second has registered as well.
	static, staff, global, shared := newIssuer(), newIssuer(), newIssuer(), newIssuer()

	managers := map[string]*IAMManager{}
	for _, accountID := range []string{"", first} {
		m := NewIAMManager()
		require.NoError(t, m.Initialize(&IAMConfig{
			STS: &sts.STSConfig{
				TokenDuration:    sts.FlexibleDuration{Duration: time.Hour},
				MaxSessionLength: sts.FlexibleDuration{Duration: 12 * time.Hour},
				Issuer:           "test-sts",
				SigningKey:       []byte("test-signing-key-32-characters-long"),
				AccountId:        accountID,
				Providers: []*sts.ProviderConfig{
					{Name: "static", Type: sts.ProviderTypeOIDC, Enabled: true, Config: map[string]interface{}{"issuer": static, "clientId": "app"}},
					{Name: "staff", Type: sts.ProviderTypeOIDC, Enabled: true, Config: map[string]interface{}{"issuer": staff, "clientId": "staff-app"}},
				},
			},
			Policy: &policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"},
			Roles:  &RoleStoreConfig{StoreType: "memory"},
		}, func() string { return "localhost:8888" }))
		for _, p := range []struct{ account, issuer, clientID string }{
			{"", global, "app"}, {first, shared, "app-1"}, {second, shared, "app-2"}, {second, staff, "customer-app"},
		} {
			record, err := PrepareOIDCProviderRecord(p.account, p.issuer, []string{p.clientID}, nil)
			require.NoError(t, err)
			require.NoError(t, m.CreateOIDCProvider(ctx, record))
		}
		for name, arn := range map[string]string{
			"own": "arn:aws:iam::" + first + ":role/own", "other": "arn:aws:iam::" + second + ":role/other", "team/path": "arn:aws:iam::" + second + ":role/team/path", "plain": "", "placeholder": "arn:aws:iam::000000000000:role/placeholder",
		} {
			require.NoError(t, m.CreateRole(ctx, "", name, &RoleDefinition{RoleArn: arn, TrustPolicy: &policy.PolicyDocument{
				Version: "2012-10-17",
				Statement: []policy.Statement{{
					Effect: "Allow", Principal: map[string]interface{}{"Federated": []string{"static", "staff", global, shared}}, Action: []string{"sts:AssumeRoleWithWebIdentity"},
				}},
			}}))
		}
		managers[accountID] = m
	}

	for _, tc := range []struct {
		server, issuer, clientID, account, role string
		sessionAccount                          string // empty if refused
	}{
		{first, shared, "app-2", second + ":", "other", second},
		{first, shared, "app-2", "", "other", second},
		{first, shared, "app-2", ":", "other", second},
		{first, shared, "app-2", "000000000000:", "other", second},
		{first, shared, "app-2", second + ":", "team/path", second},
		{first, shared, "app-2", first + ":", "other", ""},
		{first, shared, "app-2", "999999999999:", "other", ""},
		{first, shared, "app-1", first + ":", "other", ""},
		{first, shared, "app-1", first + ":", "team/path", ""},
		{first, shared, "app-1", second + ":", "other", ""},
		{first, shared, "app-1", "", "other", ""},
		{first, shared, "app-1", ":", "other", ""},
		{first, shared, "app-1", "000000000000:", "other", ""},
		{first, shared, "app-1", first + ":", "own", first},
		{first, shared, "app-1", "", "own", first},
		{first, shared, "app-2", second + ":", "own", ""},
		{"", shared, "app-2", second + ":", "other", second},
		{"", shared, "app-1", first + ":", "other", ""},

		{first, static, "app", first + ":", "own", first},
		{first, static, "app", "", "own", first},
		{first, static, "app", "", "other", ""},
		{"", static, "app", second + ":", "other", second},
		{first, global, "app", second + ":", "other", second},

		// The placeholder stands for the account of the server.
		{first, static, "app", first + ":", "placeholder", first},
		{first, static, "app", "", "placeholder", first},
		{first, static, "app", "000000000000:", "placeholder", first},
		{first, shared, "app-1", "000000000000:", "placeholder", first},
		{first, static, "app", second + ":", "placeholder", ""},
		{"", static, "app", "000000000000:", "placeholder", "000000000000"},

		// Any account will do for a role that has none, it makes no difference.
		{first, shared, "app-1", first + ":", "plain", first},
		{first, shared, "app-1", "", "plain", first},
		{first, shared, "app-1", second + ":", "plain", first},
		{first, shared, "app-2", second + ":", "plain", ""},
		{first, static, "app", "", "plain", first},
		{first, global, "app", "999999999999:", "plain", first},
		{"", static, "app", "", "plain", "000000000000"},
		{"", static, "app", "999999999999:", "plain", "000000000000"},
		{"", global, "app", "999999999999:", "plain", "000000000000"},
		{"", shared, "app-2", second + ":", "plain", ""},
		{"", staff, "staff-app", "", "plain", "000000000000"},
		{"", staff, "staff-app", "000000000000:", "plain", "000000000000"},
		{"", staff, "customer-app", second + ":", "plain", ""},
	} {
		roleArn := "arn:aws:iam::" + tc.account + "role/" + tc.role
		t.Run(tc.server+" "+tc.clientID+" "+roleArn, func(t *testing.T) {
			token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
				"iss": tc.issuer, "sub": "user", "aud": tc.clientID, "exp": time.Now().Add(time.Hour).Unix(),
			})
			token.Header["kid"] = "scope-key"
			signed, err := token.SignedString(key)
			require.NoError(t, err)

			m := managers[tc.server]
			resp, err := m.AssumeRoleWithWebIdentity(ctx, &sts.AssumeRoleWithWebIdentityRequest{
				RoleArn: roleArn, WebIdentityToken: signed, RoleSessionName: "scope-check",
			})
			if tc.sessionAccount == "" {
				require.ErrorIs(t, err, sts.ErrTypedRoleAssumptionDenied)
				return
			}
			require.NoError(t, err)
			session, err := m.GetSTSService().ValidateSessionToken(ctx, resp.Credentials.SessionToken)
			require.NoError(t, err)
			assert.Equal(t, "arn:aws:iam::"+tc.sessionAccount+":role/"+tc.role, session.RoleArn)
		})
	}

	// A role in another account is like one that does not exist.
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss": shared, "sub": "user", "aud": "app-1", "exp": time.Now().Add(time.Hour).Unix(),
	})
	token.Header["kid"] = "scope-key"
	signed, err := token.SignedString(key)
	require.NoError(t, err)
	for _, role := range []string{"other", "missing"} {
		_, err := managers[first].AssumeRoleWithWebIdentity(ctx, &sts.AssumeRoleWithWebIdentityRequest{
			RoleArn: "arn:aws:iam::" + first + ":role/" + role, WebIdentityToken: signed, RoleSessionName: "scope-check",
		})
		assert.ErrorIs(t, err, sts.ErrTypedRoleAssumptionDenied)
		assert.ErrorContains(t, err, "role not found: "+role)
	}

	// A session that cannot be granted as asked for is not a refusal of the role.
	badPolicy, tooShort := "{", int64(1)
	for name, request := range map[string]*sts.AssumeRoleWithWebIdentityRequest{
		"policy": {Policy: &badPolicy}, "duration": {DurationSeconds: &tooShort},
	} {
		request.RoleArn, request.WebIdentityToken, request.RoleSessionName = "arn:aws:iam::"+first+":role/own", signed, "scope-check"
		_, err := managers[first].AssumeRoleWithWebIdentity(ctx, request)
		require.Error(t, err, name)
		assert.NotErrorIs(t, err, sts.ErrTypedRoleAssumptionDenied, name)
	}
}

// The other ways to ask for a role go by the account it is stored with, too.
func TestRoleIsNamedByTheAccountItIsStoredWith(t *testing.T) {
	ctx := context.Background()
	m := setupIntegratedIAMSystem(t)
	const user = "arn:aws:iam::000000000000:user/dev"
	for name, arn := range map[string]string{"stored": "arn:aws:iam::222222222222:role/stored", "plain": ""} {
		require.NoError(t, m.CreateRole(ctx, "", name, &RoleDefinition{RoleArn: arn, TrustPolicy: &policy.PolicyDocument{
			Version: "2012-10-17",
			Statement: []policy.Statement{
				{Effect: "Allow", Principal: map[string]interface{}{"AWS": user}, Action: []string{"sts:AssumeRole"}},
				{Effect: "Allow", Principal: map[string]interface{}{"Federated": "test-ldap"}, Action: []string{"sts:AssumeRoleWithCredentials"}},
			},
		}}))
	}
	for _, tc := range []struct {
		account, role, sessionAccount string
	}{
		{"222222222222:", "stored", "222222222222"}, {"", "stored", "222222222222"}, {":", "stored", "222222222222"}, {"000000000000:", "stored", "222222222222"}, {"111111111111:", "stored", ""},
		{"222222222222:", "plain", "000000000000"}, {"", "plain", "000000000000"}, {":", "plain", "000000000000"}, {"000000000000:", "plain", "000000000000"},
	} {
		roleArn := "arn:aws:iam::" + tc.account + "role/" + tc.role
		t.Run(roleArn, func(t *testing.T) {
			_, err := m.ResolveRoleForPrincipal(ctx, roleArn, user)
			resp, credentialsErr := m.AssumeRoleWithCredentials(ctx, &sts.AssumeRoleWithCredentialsRequest{
				RoleArn: roleArn, Username: "testuser", Password: "testpass", RoleSessionName: "session", ProviderName: "test-ldap",
			})
			if tc.sessionAccount == "" {
				assert.ErrorIs(t, err, ErrRoleNotFound)
				assert.EqualError(t, credentialsErr, "role not found: "+tc.role)
				return
			}
			assert.NoError(t, err)
			require.NoError(t, credentialsErr)
			session, err := m.GetSTSService().ValidateSessionToken(ctx, resp.Credentials.SessionToken)
			require.NoError(t, err)
			assert.Equal(t, "arn:aws:iam::"+tc.sessionAccount+":role/"+tc.role, session.RoleArn)
		})
	}
}
