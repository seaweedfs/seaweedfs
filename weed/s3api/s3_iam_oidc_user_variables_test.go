package s3api

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/oidc"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/providers"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/lance"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// oidcIssuer signs tokens whose claims include some named like the gateway's keys.
func oidcIssuer(t *testing.T) (issuer string, sign func(sub string, groups ...string) string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"keys": []map[string]interface{}{{
			"kty": "RSA", "kid": "k", "use": "sig", "alg": "RS256", "e": "AQAB",
			"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
		}}})
	}))
	t.Cleanup(server.Close)
	return server.URL, func(sub string, groups ...string) string {
		claims := jwt.MapClaims{
			"iss": server.URL, "aud": "test-client", "sub": sub,
			"exp": time.Now().Add(time.Hour).Unix(), "iat": time.Now().Unix(),
			"aws:username": "claimed", "aws:userid": "claimed", "ldap:username": sub, "username": sub,
		}
		if len(groups) > 0 {
			claims["groups"] = groups
		}
		token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
		token.Header["kid"] = "k"
		signed, err := token.SignedString(key)
		require.NoError(t, err)
		return signed
	}
}

// staffRole is a manager with a role that the tokens of issuer map to. The role can
// be assumed from a session, and the table catalog vends credentials for it.
func staffRole(t *testing.T, issuer, roleArn string, statements []policy.Statement) *integration.IAMManager {
	t.Helper()
	provider := oidc.NewOIDCProvider("test-oidc")
	require.NoError(t, provider.Initialize(&oidc.OIDCConfig{
		Issuer: issuer, ClientID: "test-client", JWKSUri: issuer + "/jwks",
		RoleMapping: &providers.RoleMapping{DefaultRole: roleArn},
	}))
	manager := newTestSTSIntegrationManager(t)
	require.NoError(t, manager.RegisterIdentityProvider(provider))
	role := &integration.RoleDefinition{
		RoleName: "Staff",
		TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{
			{Effect: "Allow", Principal: map[string]interface{}{"Federated": "test-oidc"}, Action: []string{"sts:AssumeRoleWithWebIdentity"}},
			{Effect: "Allow", Principal: map[string]interface{}{"Federated": icebergVendedCredentialsProvider}, Action: []string{"sts:AssumeRoleWithCredentials"}},
			{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}},
		}},
	}
	if len(statements) > 0 {
		require.NoError(t, manager.CreatePolicy(context.Background(), "", "StaffPolicy", &policy.PolicyDocument{Version: "2012-10-17", Statement: statements}))
		role.AttachedPolicies = []string{"StaffPolicy"}
	}
	require.NoError(t, manager.CreateRole(context.Background(), "", "Staff", role))
	return manager
}

func signWithSession(t *testing.T, r *http.Request, creds STSCredentials) {
	t.Helper()
	r.Header.Set("X-Amz-Security-Token", creds.SessionToken)
	require.NoError(t, signRequestV4(r, creds.AccessKeyId, creds.SecretAccessKey))
}

func webIdentitySession(t *testing.T, manager *integration.IAMManager, roleArn, token string) STSCredentials {
	t.Helper()
	resp, err := manager.AssumeRoleWithWebIdentity(context.Background(), &sts.AssumeRoleWithWebIdentityRequest{
		RoleArn: roleArn, WebIdentityToken: token, RoleSessionName: "app",
	})
	require.NoError(t, err)
	return STSCredentials{AccessKeyId: resp.Credentials.AccessKeyId, SecretAccessKey: resp.Credentials.SecretAccessKey, SessionToken: resp.Credentials.SessionToken}
}

func chainedSession(t *testing.T, manager *integration.IAMManager, iam *IdentityAccessManagement, caller STSCredentials) STSCredentials {
	t.Helper()
	body := url.Values{
		"Action": {"AssumeRole"}, "Version": {"2011-06-15"}, "RoleSessionName": {"next"},
		"RoleArn": {"arn:aws:iam::" + defaultAccountID + ":role/Staff"},
	}.Encode()
	r, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
	require.NoError(t, err)
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	signWithSession(t, r, caller)
	rec := httptest.NewRecorder()
	NewSTSHandlers(manager.GetSTSService(), iam).HandleSTSRequest(rec, r)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp AssumeRoleResponse
	require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
	return resp.Result.Credentials
}

// aws:username and aws:userid are those of the OIDC user and not of the role that it
// shares, in every kind of policy, and whatever the user signs its requests with.
func TestOIDCUserHasItsOwnUsernameAndUserid(t *testing.T) {
	issuer, sign := oidcIssuer(t)
	s3Statements := func(effects ...string) (statements []policy.Statement) {
		for _, statement := range []policy.Statement{
			{Effect: "Allow", Resource: []string{"arn:aws:s3:::b/shared/*", "arn:aws:s3:::b/home/Staff/old/*", "arn:aws:s3:::b/home/${aws:username}/*", "arn:aws:s3:::b/ids/${aws:userid}/*"}},
			{Effect: "Deny", Resource: []string{"arn:aws:s3:::b/*"}, Condition: map[string]map[string]interface{}{"StringEquals": {"aws:username": "eve"}}},
			{Effect: "Deny", Resource: []string{"arn:aws:s3:::b/*"}, Condition: map[string]map[string]interface{}{"StringEquals": {"aws:userid": sts.ComputeParentUser("mallory", issuer)}}},
		} {
			for _, effect := range effects {
				if statement.Effect == effect {
					statement.Action = []string{"s3:GetObject"}
					statements = append(statements, statement)
				}
			}
		}
		return statements
	}

	for _, roleArn := range []string{"arn:aws:iam::role/Staff", "arn:aws:iam::" + defaultAccountID + ":role/Staff"} {
		for _, place := range []struct {
			name           string
			role, resource []policy.Statement
		}{
			{"role policy", s3Statements("Allow", "Deny"), nil},
			{"bucket policy", nil, s3Statements("Allow", "Deny")},
			{"bucket policy allows, role policy denies", s3Statements("Deny"), s3Statements("Allow")},
		} {
			manager := staffRole(t, issuer, roleArn, place.role)
			iam := &IdentityAccessManagement{isAuthEnabled: true, iamIntegration: NewS3IAMIntegration(manager, "")}
			iam.vendedRecordLive = func(context.Context, string) s3err.ErrorCode { return s3err.ErrNone }
			require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{}))
			iam.policyEngine = NewBucketPolicyEngine()
			if place.resource != nil {
				for i := range place.resource {
					place.resource[i].Principal = "*"
				}
				document, err := json.Marshal(map[string]interface{}{"Version": "2012-10-17", "Statement": place.resource})
				require.NoError(t, err)
				require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("b", string(document)))
			}
			s3a := &S3ApiServer{iam: iam}
			s3a.SetIcebergCredentialRole(roleArn, 3600)

			paths := map[string]func(t *testing.T, r *http.Request, sub string){
				"bearer": func(t *testing.T, r *http.Request, sub string) {
					r.Header.Set("Authorization", "Bearer "+sign(sub))
				},
				"session": func(t *testing.T, r *http.Request, sub string) {
					signWithSession(t, r, webIdentitySession(t, manager, roleArn, sign(sub)))
				},
				"chained": func(t *testing.T, r *http.Request, sub string) {
					signWithSession(t, r, chainedSession(t, manager, iam, webIdentitySession(t, manager, roleArn, sign(sub))))
				},
			}
			for _, caller := range []string{"bearer", "session", "chained"} {
				authenticate := paths[caller]
				paths["vended to "+caller] = func(t *testing.T, r *http.Request, sub string) {
					catalog, err := newTestRequest(http.MethodGet, "http://s3.seaweedfs.test/", 0, nil)
					require.NoError(t, err)
					authenticate(t, catalog, sub)
					name, identity, errCode := s3a.AuthenticateRequest(catalog)
					require.Equal(t, s3err.ErrNone, errCode)
					creds, err := s3a.VendTableCredentials(s3tables.WithVendedRecord(s3_constants.SetIdentityInContext(catalog.Context(), identity), "b", nil, "shared", time.Now(), ""), name, "b", "shared", false, 0)
					require.NoError(t, err)
					signWithSession(t, r, STSCredentials{AccessKeyId: creds.AccessKeyID, SecretAccessKey: creds.SecretAccessKey, SessionToken: creds.SessionToken})
				}
			}
			for path, authenticate := range paths {
				t.Run(fmt.Sprintf("%s/%s/%s", roleArn, place.name, path), func(t *testing.T) {
					get := func(sub, object string) (*Identity, s3err.ErrorCode) {
						r, err := newTestRequest(http.MethodGet, "http://s3.seaweedfs.test/b/"+object, 0, nil)
						require.NoError(t, err)
						authenticate(t, r, sub)
						r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": object})
						return iam.authRequest(r, s3_constants.ACTION_READ)
					}
					identity, errCode := get("bob", "shared/x")
					require.Equal(t, s3err.ErrNone, errCode)
					assert.Equal(t, "bob", identity.IdentityClaim, "the name in the audit log")
					_, errCode = get("eve", "shared/x")
					assert.Equal(t, s3err.ErrAccessDenied, errCode, "Deny on aws:username")
					_, errCode = get("mallory", "shared/x")
					assert.Equal(t, s3err.ErrAccessDenied, errCode, "Deny on aws:userid")
					if strings.HasPrefix(path, "vended") {
						return // for the files of one table
					}
					for object, want := range map[string]s3err.ErrorCode{
						"home/bob/x": s3err.ErrNone,
						"ids/" + sts.ComputeParentUser("bob", issuer) + "/x": s3err.ErrNone,
						"home/Staff/old/x": s3err.ErrNone, // named as it is in the policy
						"home/Staff/x":     s3err.ErrAccessDenied,
						"ids/Staff/x":      s3err.ErrAccessDenied,
						"ids/bob/x":        s3err.ErrAccessDenied,
						"home/claimed/x":   s3err.ErrAccessDenied,
						"ids/claimed/x":    s3err.ErrAccessDenied,
					} {
						_, errCode = get("bob", object)
						assert.Equal(t, want, errCode, object)
					}
				})
			}
		}
	}
}

// The table APIs decide the policies of a role on the same user.
func TestOIDCUserHasItsOwnUsernameAndUseridForTables(t *testing.T) {
	issuer, sign := oidcIssuer(t)
	const roleArn = "arn:aws:iam::role/Staff"
	deny := func(key, value string) policy.Statement {
		return policy.Statement{Effect: "Deny", Action: []string{"s3tables:*"}, Resource: []string{"*"},
			Condition: map[string]map[string]interface{}{"StringEquals": {key: value}}}
	}
	manager := staffRole(t, issuer, roleArn, []policy.Statement{
		{Effect: "Allow", Action: []string{"s3tables:*"}, Resource: []string{"*"}},
		deny("aws:username", "eve"), deny("aws:userid", sts.ComputeParentUser("mallory", issuer)),
	})
	s3a, _, _ := newRowsTestServerOnFiler(t)
	addRowsIdentity(s3a, "root", s3_constants.ACTION_ADMIN)
	s3a.iam.SetIAMIntegration(NewS3IAMIntegration(manager, ""))
	tables, icebergRouter, lanceRouter := mux.NewRouter().SkipClean(true), mux.NewRouter().SkipClean(true), mux.NewRouter().SkipClean(true)
	s3a.registerRouter(tables)
	iceberg.NewServer(s3a, s3a).RegisterRoutes(icebergRouter)
	lance.NewServer(s3a, s3a).RegisterRoutes(lanceRouter)
	putRowsPolicy(t, tables, "/buckets/"+rowsTestBucketPath+"/policy", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`)

	callers := map[string]func(r *http.Request, sub string){
		"bearer": func(r *http.Request, sub string) { r.Header.Set("Authorization", "Bearer "+sign(sub)) },
		"session": func(r *http.Request, sub string) {
			signWithSession(t, r, webIdentitySession(t, manager, roleArn, sign(sub)))
		},
		"chained": func(r *http.Request, sub string) {
			signWithSession(t, r, chainedSession(t, manager, s3a.iam, webIdentitySession(t, manager, roleArn, sign(sub))))
		},
	}
	for name, authenticate := range callers {
		request := func(router http.Handler, method, path, operation, body, sub string) int {
			r, err := newTestRequest(method, "http://localhost:8333"+path, int64(len(body)), strings.NewReader(body))
			require.NoError(t, err)
			if operation != "" {
				r.Header.Set("X-Amz-Target", "S3Tables."+operation)
			}
			authenticate(r, sub)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, r)
			t.Logf("%s, %s: %s %s: %d %s", name, sub, path, operation, rec.Code, rec.Body.String())
			return rec.Code
		}
		for _, list := range []struct {
			router                        http.Handler
			method, path, operation, body string
		}{
			{tables, http.MethodPost, "/", "ListNamespaces", `{"tableBucketARN":"arn:aws:s3tables:us-east-1:000000000000:bucket/` + rowsTestBucket + `"}`},
			{icebergRouter, http.MethodGet, "/v1/" + rowsTestBucket + "/namespaces", "", ""},
			{lanceRouter, http.MethodGet, "/v1/namespace/" + rowsTestBucket + "/list", "", ""},
		} {
			if name != "chained" && list.operation == "" {
				continue // the catalogs take no OIDC tokens, and know the policies named in a session
			}
			assert.Equal(t, http.StatusOK, request(list.router, list.method, list.path, list.operation, list.body, "bob"))
			assert.NotEqual(t, http.StatusOK, request(list.router, list.method, list.path, list.operation, list.body, "eve"), "Deny on aws:username")
			assert.NotEqual(t, http.StatusOK, request(list.router, list.method, list.path, list.operation, list.body, "mallory"), "Deny on aws:userid")
		}
		create := func(sub string) int {
			return request(tables, http.MethodPost, "/", "CreateTableBucket", `{"name":"`+name+"-"+sub+`"}`, sub)
		}
		assert.Equal(t, http.StatusOK, create("bob"))
		assert.Equal(t, http.StatusForbidden, create("eve"), "Deny on aws:username")
		assert.Equal(t, http.StatusForbidden, create("mallory"), "Deny on aws:userid")
	}
}
