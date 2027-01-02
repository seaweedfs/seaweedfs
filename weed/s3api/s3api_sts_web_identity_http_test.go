package s3api

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// AssumeRoleWithWebIdentity is the public, unauthenticated STS entry point, but
// every existing test reaches the OIDC path either at the IAMManager service
// layer or through the Authorization: Bearer shortcut. Nothing drove a real
// signed OIDC token through HandleSTSRequest, which is what an AWS SDK actually
// does - and that is the path carrying parameter parsing, the IAMManager
// dispatch, and the XML response shape.
func TestAssumeRoleWithWebIdentityOverHTTP(t *testing.T) {
	inOtherZone(t)
	ctx := context.Background()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	jwks := map[string]interface{}{
		"keys": []map[string]interface{}{{
			"kty": "RSA",
			"kid": "web-identity-test-key",
			"use": "sig",
			"alg": "RS256",
			"n":   base64.RawURLEncoding.EncodeToString(key.PublicKey.N.Bytes()),
			"e":   "AQAB",
		}},
	}
	idp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/jwks" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(jwks)
	}))
	defer idp.Close()

	provider := oidc.NewOIDCProvider("test-oidc")
	require.NoError(t, provider.Initialize(&oidc.OIDCConfig{
		Issuer:   idp.URL,
		ClientID: "test-client",
		JWKSUri:  idp.URL + "/jwks",
	}))

	manager := newTestSTSIntegrationManager(t)
	require.NoError(t, manager.RegisterIdentityProvider(provider))

	require.NoError(t, manager.CreatePolicy(ctx, "", "WebIdentityPolicy", &policy.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy.Statement{{
			Effect:   "Allow",
			Action:   []string{"s3:GetObject"},
			Resource: []string{"arn:aws:s3:::*/*"},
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
	require.NoError(t, manager.CreateRole(ctx, "", "WebIdentityRole", &integration.RoleDefinition{
		RoleName:         "WebIdentityRole",
		TrustPolicy:      trustPolicy("test-oidc"),
		AttachedPolicies: []string{"WebIdentityPolicy"},
	}))
	require.NoError(t, manager.CreateRole(ctx, "", "WebIdentityDeniedRole", &integration.RoleDefinition{
		RoleName:         "WebIdentityDeniedRole",
		TrustPolicy:      trustPolicy("some-other-provider"),
		AttachedPolicies: []string{"WebIdentityPolicy"},
	}))

	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
	handlers := NewSTSHandlers(manager.GetSTSService(), iam)

	signOIDCToken := func(t *testing.T, subject string) string {
		t.Helper()
		token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
			"iss": idp.URL,
			"sub": subject,
			"aud": "test-client",
			"exp": time.Now().Add(time.Hour).Unix(),
			"iat": time.Now().Unix(),
		})
		token.Header["kid"] = "web-identity-test-key"
		signed, err := token.SignedString(key)
		require.NoError(t, err)
		return signed
	}

	const trustedRoleArn = "arn:aws:iam::" + defaultAccountID + ":role/WebIdentityRole"

	// The SDK may put the parameters in the query string or the form body; both
	// reach HandleSTSRequest and must behave identically.
	for _, encoding := range []string{"query", "body"} {
		t.Run("succeeds with parameters in the "+encoding, func(t *testing.T) {
			form := url.Values{
				"Action":           {"AssumeRoleWithWebIdentity"},
				"Version":          {"2011-06-15"},
				"RoleArn":          {trustedRoleArn},
				"RoleSessionName":  {"web-session"},
				"WebIdentityToken": {signOIDCToken(t, "oidc-user-1")},
			}

			var req *http.Request
			if encoding == "query" {
				req = httptest.NewRequest(http.MethodPost, "http://sts.seaweedfs.test/?"+form.Encode(), nil)
			} else {
				req = httptest.NewRequest(http.MethodPost, "http://sts.seaweedfs.test/", strings.NewReader(form.Encode()))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			}

			rec := httptest.NewRecorder()
			handlers.HandleSTSRequest(rec, req)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

			var resp AssumeRoleWithWebIdentityResponse
			require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
			assert.Equal(t, "oidc-user-1", resp.Result.SubjectFromWebIdentityToken)
			assert.True(t, strings.HasPrefix(resp.Result.Credentials.AccessKeyId, "ASIA"),
				"temporary credentials must use the ASIA prefix")
			require.NotEmpty(t, resp.Result.Credentials.SessionToken)
			requireUTC(t, resp.Result.Credentials.Expiration)
			assert.Nil(t, resp.Result.PackedPolicySize, "no inline session policy was sent")

			// The minted session must resolve to the assumed-role principal.
			// Unlike AssumeRole, this path does not embed the role's attached
			// policies in the token - they are resolved from the role at request
			// time - so assert the effective permission rather than the claim.
			info, err := manager.GetSTSService().ValidateSessionToken(ctx, resp.Result.Credentials.SessionToken)
			require.NoError(t, err)
			assert.Contains(t, info.Principal, "assumed-role/WebIdentityRole/web-session")

			allowed, err := manager.IsActionAllowed(ctx, &integration.ActionRequest{
				Principal:    info.Principal,
				Action:       "s3:GetObject",
				Resource:     "arn:aws:s3:::bucket/key",
				SessionToken: resp.Result.Credentials.SessionToken,
			})
			require.NoError(t, err)
			assert.True(t, allowed, "the role grants s3:GetObject")

			denied, err := manager.IsActionAllowed(ctx, &integration.ActionRequest{
				Principal:    info.Principal,
				Action:       "s3:PutObject",
				Resource:     "arn:aws:s3:::bucket/key",
				SessionToken: resp.Result.Credentials.SessionToken,
			})
			require.NoError(t, err)
			assert.False(t, denied, "the role does not grant s3:PutObject")
		})
	}

	// Kubernetes workload identity re-presents the same projected token until
	// ~80% of its lifetime, so one token must exchange more than once.
	t.Run("the same token exchanges twice", func(t *testing.T) {
		form := url.Values{
			"Action":           {"AssumeRoleWithWebIdentity"},
			"Version":          {"2011-06-15"},
			"RoleArn":          {trustedRoleArn},
			"RoleSessionName":  {"web-session-reuse"},
			"WebIdentityToken": {signOIDCToken(t, "oidc-user-1")},
		}
		for attempt := 1; attempt <= 2; attempt++ {
			req := httptest.NewRequest(http.MethodPost, "http://sts.seaweedfs.test/", strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			rec := httptest.NewRecorder()
			handlers.HandleSTSRequest(rec, req)
			require.Equal(t, http.StatusOK, rec.Code, "attempt %d: %s", attempt, rec.Body.String())
		}
	})

	t.Run("the trust policy sees where the request comes from", func(t *testing.T) {
		for sourceRange, want := range map[string]int{"192.0.2.0/24": http.StatusOK, "198.51.100.0/24": http.StatusForbidden} {
			officeTrust := trustPolicy("test-oidc")
			officeTrust.Statement[0].Condition = map[string]map[string]interface{}{"IpAddressIfExists": {"aws:SourceIp": sourceRange}}
			require.NoError(t, manager.CreateRole(ctx, "", "OfficeRole", &integration.RoleDefinition{
				RoleName: "OfficeRole", TrustPolicy: officeTrust, AttachedPolicies: []string{"WebIdentityPolicy"},
			}))
			form := url.Values{
				"Action": {"AssumeRoleWithWebIdentity"}, "Version": {"2011-06-15"}, "RoleSessionName": {"web-session"},
				"RoleArn":          {"arn:aws:iam::" + defaultAccountID + ":role/OfficeRole"},
				"WebIdentityToken": {signOIDCToken(t, "oidc-user-1")},
			}
			req := httptest.NewRequest(http.MethodPost, "http://sts.seaweedfs.test/?"+form.Encode(), nil)
			req.RemoteAddr = "192.0.2.1:1234"
			rec := httptest.NewRecorder()
			handlers.HandleSTSRequest(rec, req)
			assert.Equal(t, want, rec.Code, "%s: %s", sourceRange, rec.Body.String())
		}
	})

	// The provider decides what its subjects are called, so a subject does not
	// pass for the user of that name.
	t.Run("a trust policy does not take the subject of a token for a user", func(t *testing.T) {
		form := url.Values{
			"Action": {"AssumeRoleWithWebIdentity"}, "Version": {"2011-06-15"}, "RoleSessionName": {"web-session"},
			"RoleArn": {trustedRoleArn}, "WebIdentityToken": {signOIDCToken(t, "alice")},
		}
		rec := httptest.NewRecorder()
		handlers.HandleSTSRequest(rec, httptest.NewRequest(http.MethodPost, "http://sts.seaweedfs.test/?"+form.Encode(), nil))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var resp AssumeRoleWithWebIdentityResponse
		require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
		creds := resp.Result.Credentials

		for user, want := range map[string]int{"": http.StatusOK, "alice": http.StatusForbidden} {
			trust := &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}}}}
			if user != "" {
				trust.Statement[0].Condition = map[string]map[string]interface{}{"StringEquals": {"aws:username": user}}
			}
			require.NoError(t, manager.CreateRole(ctx, "", "NextRole", &integration.RoleDefinition{RoleName: "NextRole", TrustPolicy: trust}))
			body := url.Values{
				"Action": {"AssumeRole"}, "Version": {"2011-06-15"}, "RoleSessionName": {"next"},
				"RoleArn": {"arn:aws:iam::" + defaultAccountID + ":role/NextRole"},
			}.Encode()
			req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.Header.Set("X-Amz-Security-Token", creds.SessionToken)
			require.NoError(t, signRequestV4(req, creds.AccessKeyId, creds.SecretAccessKey))
			rec := httptest.NewRecorder()
			handlers.HandleSTSRequest(rec, req)
			assert.Equal(t, want, rec.Code, "user %q: %s", user, rec.Body.String())
		}
	})

	// Without a RoleArn the caller's own policies decide, and the caller is who
	// signed the request, whatever its internal headers say.
	t.Run("a session assumes itself under the policies of its own role", func(t *testing.T) {
		require.NoError(t, manager.CreatePolicy(ctx, "", "RenewPolicy", &policy.PolicyDocument{
			Version:   "2012-10-17",
			Statement: []policy.Statement{{Effect: "Allow", Action: []string{"sts:AssumeRole"}, Resource: []string{"*"}}},
		}))
		require.NoError(t, manager.CreateRole(ctx, "", "RenewingRole", &integration.RoleDefinition{
			RoleName: "RenewingRole", TrustPolicy: trustPolicy("test-oidc"), AttachedPolicies: []string{"RenewPolicy"},
		}))
		const renewingRoleArn = "arn:aws:iam::" + defaultAccountID + ":role/RenewingRole"

		login := func(roleArn string) STSCredentials {
			form := url.Values{
				"Action": {"AssumeRoleWithWebIdentity"}, "Version": {"2011-06-15"}, "RoleSessionName": {"web-session"},
				"RoleArn": {roleArn}, "WebIdentityToken": {signOIDCToken(t, "oidc-user-1")},
			}
			rec := httptest.NewRecorder()
			handlers.HandleSTSRequest(rec, httptest.NewRequest(http.MethodPost, "http://sts.seaweedfs.test/?"+form.Encode(), nil))
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			var resp AssumeRoleWithWebIdentityResponse
			require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
			return resp.Result.Credentials
		}
		sessions := map[string]STSCredentials{trustedRoleArn: login(trustedRoleArn), renewingRoleArn: login(renewingRoleArn)}

		for _, tc := range []struct {
			own, other string
			want       int
		}{
			{own: trustedRoleArn, other: renewingRoleArn, want: http.StatusForbidden},
			{own: renewingRoleArn, other: trustedRoleArn, want: http.StatusOK},
		} {
			for _, encoding := range []string{"query", "body"} {
				for name, headers := range map[string]map[string]string{
					"no header": nil,
					"principal": {s3_constants.SeaweedFSPrincipalHeader: tc.other},
					"principal and token": {
						s3_constants.SeaweedFSPrincipalHeader:    tc.other,
						s3_constants.SeaweedFSSessionTokenHeader: sessions[tc.other].SessionToken,
					},
				} {
					target, body := "http://sts.seaweedfs.test/", "Action=AssumeRole&Version=2011-06-15&RoleSessionName=next"
					if encoding == "query" {
						target, body = target+"?"+body, ""
					}
					req, err := newTestRequest(http.MethodPost, target, int64(len(body)), strings.NewReader(body))
					require.NoError(t, err)
					req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
					req.Header.Set("X-Amz-Security-Token", sessions[tc.own].SessionToken)
					require.NoError(t, signRequestV4(req, sessions[tc.own].AccessKeyId, sessions[tc.own].SecretAccessKey))
					for key, value := range headers {
						req.Header.Set(key, value)
					}
					rec := httptest.NewRecorder()
					handlers.HandleSTSRequest(rec, req)
					assert.Equal(t, tc.want, rec.Code, "%s, %s, %s: %s", tc.own, encoding, name, rec.Body.String())
				}
			}
		}
	})

	t.Run("inline session policy is reported in PackedPolicySize", func(t *testing.T) {
		sessionPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"]}]}`
		form := url.Values{
			"Action":           {"AssumeRoleWithWebIdentity"},
			"Version":          {"2011-06-15"},
			"RoleArn":          {trustedRoleArn},
			"RoleSessionName":  {"web-session-scoped"},
			"WebIdentityToken": {signOIDCToken(t, "oidc-user-2")},
			"Policy":           {sessionPolicy},
		}
		req := httptest.NewRequest(http.MethodPost, "http://sts.seaweedfs.test/", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

		rec := httptest.NewRecorder()
		handlers.HandleSTSRequest(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

		var resp AssumeRoleWithWebIdentityResponse
		require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
		require.NotNil(t, resp.Result.PackedPolicySize)
		assert.Greater(t, *resp.Result.PackedPolicySize, int64(0))

		info, err := manager.GetSTSService().ValidateSessionToken(ctx, resp.Result.Credentials.SessionToken)
		require.NoError(t, err)
		require.NotEmpty(t, info.SessionPolicy, "the inline policy must travel in the session token")

		// Carrying the policy is not the point - restricting the session is. The
		// role allows s3:GetObject on any bucket; the session policy narrows that
		// to one bucket, so the same action on another bucket must be refused.
		allowed, err := manager.IsActionAllowed(ctx, &integration.ActionRequest{
			Principal:    info.Principal,
			Action:       "s3:GetObject",
			Resource:     "arn:aws:s3:::bucket/key",
			SessionToken: resp.Result.Credentials.SessionToken,
		})
		require.NoError(t, err)
		assert.True(t, allowed, "the session policy allows this bucket")

		denied, err := manager.IsActionAllowed(ctx, &integration.ActionRequest{
			Principal:    info.Principal,
			Action:       "s3:GetObject",
			Resource:     "arn:aws:s3:::other-bucket/key",
			SessionToken: resp.Result.Credentials.SessionToken,
		})
		require.NoError(t, err)
		assert.False(t, denied, "the session policy must scope the session down to one bucket")
	})

	t.Run("role whose trust policy rejects the provider is denied", func(t *testing.T) {
		form := url.Values{
			"Action":           {"AssumeRoleWithWebIdentity"},
			"Version":          {"2011-06-15"},
			"RoleArn":          {"arn:aws:iam::" + defaultAccountID + ":role/WebIdentityDeniedRole"},
			"RoleSessionName":  {"web-session"},
			"WebIdentityToken": {signOIDCToken(t, "oidc-user-1")},
		}
		req := httptest.NewRequest(http.MethodPost, "http://sts.seaweedfs.test/", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

		rec := httptest.NewRecorder()
		handlers.HandleSTSRequest(rec, req)
		assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
	})

	// Both rejection paths matter and they are not the same code: one fails
	// signature verification against a key we do publish, the other never finds
	// a key to verify against. The claim set is otherwise identical to a token
	// signOIDCToken would mint, so neither can pass or fail for want of a claim.
	forgedTokenCases := []struct {
		name string
		kid  string
	}{
		{name: "token signed by a key we do not publish is rejected", kid: "web-identity-test-key"},
		{name: "token naming an unknown key id is rejected", kid: "not-in-the-jwks"},
	}
	for _, tc := range forgedTokenCases {
		t.Run(tc.name, func(t *testing.T) {
			otherKey, err := rsa.GenerateKey(rand.Reader, 2048)
			require.NoError(t, err)
			token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
				"iss": idp.URL,
				"sub": "forged-user",
				"aud": "test-client",
				"exp": time.Now().Add(time.Hour).Unix(),
				"iat": time.Now().Unix(),
			})
			token.Header["kid"] = tc.kid
			forged, err := token.SignedString(otherKey)
			require.NoError(t, err)

			form := url.Values{
				"Action":           {"AssumeRoleWithWebIdentity"},
				"Version":          {"2011-06-15"},
				"RoleArn":          {trustedRoleArn},
				"RoleSessionName":  {"web-session"},
				"WebIdentityToken": {forged},
			}
			req := httptest.NewRequest(http.MethodPost, "http://sts.seaweedfs.test/", strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

			rec := httptest.NewRecorder()
			handlers.HandleSTSRequest(rec, req)
			assert.NotEqual(t, http.StatusOK, rec.Code, "a forged token must not mint a session")
		})
	}

	// A refusal does not tell whether there is a role, or whom it trusts.
	t.Run("the roles of a refusal look alike", func(t *testing.T) {
		const second = "222222222222"
		scoped := oidc.NewOIDCProvider("second-oidc")
		require.NoError(t, scoped.Initialize(&oidc.OIDCConfig{
			Issuer: idp.URL, ClientID: "second-client", JWKSUri: idp.URL + "/jwks",
			RoleMapping: &providers.RoleMapping{Rules: []providers.MappingRule{{Claim: "groups", Value: "admins", Role: "arn:aws:iam::role/MappedRole"}}},
		}))
		manager.GetSTSService().SetIAMManagedOIDCProviders(map[string][]sts.ScopedOIDCProvider{idp.URL: {{AccountID: second, Provider: scoped}}})
		defer manager.GetSTSService().SetIAMManagedOIDCProviders(nil)
		for _, name := range []string{"SecondRole", "MappedRole"} {
			require.NoError(t, manager.CreateRole(ctx, "", name, &integration.RoleDefinition{
				RoleArn: "arn:aws:iam::" + second + ":role/" + name, TrustPolicy: trustPolicy(idp.URL),
			}))
		}

		ask := func(role, token string, more ...string) (int, STSErrorResponse) {
			form := url.Values{
				"Action": {"AssumeRoleWithWebIdentity"}, "RoleSessionName": {"web-session"},
				"RoleArn": {"arn:aws:iam::" + defaultAccountID + ":role/" + role}, "WebIdentityToken": {token},
			}
			for i := 0; i < len(more); i += 2 {
				form.Set(more[i], more[i+1])
			}
			rec := httptest.NewRecorder()
			handlers.HandleSTSRequest(rec, httptest.NewRequest(http.MethodPost, "http://sts.seaweedfs.test/?"+form.Encode(), nil))
			var resp STSErrorResponse
			if rec.Code != http.StatusOK {
				require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
			}
			return rec.Code, resp
		}
		otherKey, err := rsa.GenerateKey(rand.Reader, 2048)
		require.NoError(t, err)
		sign := func(signer *rsa.PrivateKey, issuer, audience string, expires time.Duration) string {
			token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
				"iss": issuer, "sub": "user", "aud": audience, "exp": time.Now().Add(expires).Unix(), "iat": time.Now().Add(-2 * time.Hour).Unix(),
			})
			token.Header["kid"] = "web-identity-test-key"
			signed, err := token.SignedString(signer)
			require.NoError(t, err)
			return signed
		}
		roles := []string{"WebIdentityRole", "WebIdentityDeniedRole", "SecondRole", "MappedRole"}

		for name, token := range map[string]string{
			"not a token":                       "token",
			"unknown issuer":                    sign(otherKey, "https://unknown.example", "test-client", time.Hour),
			"other key":                         sign(otherKey, idp.URL, "test-client", time.Hour),
			"other key, for the second account": sign(otherKey, idp.URL, "second-client", time.Hour),
			"other audience":                    sign(key, idp.URL, "third-client", time.Hour),
			"expired":                           sign(key, idp.URL, "test-client", -time.Hour),
			"expired, for the second account":   sign(key, idp.URL, "second-client", -time.Hour),
		} {
			wantCode, want := ask("MissingRole", token)
			require.NotEqual(t, http.StatusOK, wantCode, name)
			for _, role := range roles {
				code, got := ask(role, token)
				assert.Equal(t, wantCode, code, "%s, %s", name, role)
				assert.Equal(t, want.Error, got.Error, "%s, %s", name, role)
			}
		}

		for audience, granted := range map[string]string{"test-client": "WebIdentityRole", "second-client": "SecondRole"} {
			for _, role := range append(roles, "MissingRole") {
				code, got := ask(role, sign(key, idp.URL, audience, time.Hour))
				if role == granted {
					assert.Equal(t, http.StatusOK, code, "%s, %s: %v", audience, role, got.Error)
					continue
				}
				assert.Equal(t, http.StatusForbidden, code, "%s, %s", audience, role)
				assert.Equal(t, "AccessDenied", got.Error.Code)
				assert.Equal(t, "Not authorized to perform sts:AssumeRoleWithWebIdentity", got.Error.Message, "%s, %s", audience, role)
			}
		}

		// What is not about the role keeps its own code.
		valid := sign(key, idp.URL, "test-client", time.Hour)
		for _, role := range append(roles, "MissingRole") {
			code, got := ask(role, valid, "Policy", "{")
			assert.Equal(t, http.StatusBadRequest, code, role)
			assert.Equal(t, string(STSErrMalformedPolicyDocument), got.Error.Code, role)
			code, got = ask(role, valid, "DurationSeconds", "1")
			assert.Equal(t, http.StatusBadRequest, code, role)
			assert.Equal(t, string(STSErrInvalidParameterValue), got.Error.Code, role)
		}

		for accepted := 0; accepted < 3; accepted++ {
			manager.GetSTSService().SetIAMManagedOIDCProviders(map[string][]sts.ScopedOIDCProvider{idp.URL: {{Provider: &expiringProvider{OIDCProvider: provider, accepted: accepted}}}})
			code, got := ask("WebIdentityRole", valid)
			assert.Equal(t, http.StatusBadRequest, code, "expired after %d checks", accepted)
			assert.Equal(t, string(STSErrExpiredToken), got.Error.Code, "expired after %d checks", accepted)
		}
		manager.GetSTSService().SetIAMManagedOIDCProviders(nil)

		role, err := manager.GetRole(ctx, "WebIdentityRole")
		require.NoError(t, err)
		for reads := 0; reads < 2; reads++ {
			store := &awayRoleStore{MemoryRoleStore: integration.NewMemoryRoleStore(), reads: reads}
			require.NoError(t, store.StoreRole(ctx, "", "WebIdentityRole", role))
			manager.SetRoleStore(store)
			code, got := ask("WebIdentityRole", valid)
			assert.Equal(t, http.StatusInternalServerError, code, "after %d reads", reads)
			assert.Equal(t, string(STSErrInternalError), got.Error.Code, "after %d reads", reads)
			assert.NotContains(t, got.Error.Message, "filer", "after %d reads", reads)
		}
	})
}

// expiringProvider takes a token for expired once it has accepted it a number of times.
type expiringProvider struct {
	*oidc.OIDCProvider
	accepted int
}

func (p *expiringProvider) Authenticate(ctx context.Context, token string) (*providers.ExternalIdentity, error) {
	if p.accepted == 0 {
		return nil, providers.ErrProviderTokenExpired
	}
	p.accepted--
	return p.OIDCProvider.Authenticate(ctx, token)
}

// awayRoleStore cannot be read any more after a number of reads.
type awayRoleStore struct {
	*integration.MemoryRoleStore
	reads int
}

func (s *awayRoleStore) GetRole(ctx context.Context, filerAddress, name string) (*integration.RoleDefinition, error) {
	if s.reads == 0 {
		return nil, errors.New("the filer is away")
	}
	s.reads--
	return s.MemoryRoleStore.GetRole(ctx, filerAddress, name)
}
