package s3api

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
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
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// signedWebIdentity returns a token with the claims, and the issuer that signs it.
func signedWebIdentity(t *testing.T, claims jwt.MapClaims) (issuer, signed string) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"keys": []map[string]interface{}{{
			"kty": "RSA", "kid": "k", "use": "sig", "alg": "RS256", "e": "AQAB",
			"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
		}}})
	}))
	t.Cleanup(server.Close)
	claims["iss"], claims["aud"] = server.URL, "test-client"
	claims["iat"], claims["exp"] = time.Now().Unix(), time.Now().Add(time.Hour).Unix()
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	token.Header["kid"] = "k"
	signed, err = token.SignedString(key)
	require.NoError(t, err)
	return server.URL, signed
}

// A condition on what is known of the caller gives the same answer in the policy of a
// bucket, in the policy of a role and in the trust policy of the next role.
func TestPoliciesKnowTheSameOfAWebIdentity(t *testing.T) {
	ctx := context.Background()
	issuer, signed := signedWebIdentity(t, jwt.MapClaims{
		"sub": "alice", "email": "alice@example.com",
		"groups": []string{"staff", "guests"}, "roles": []interface{}{"reader", 7}, "level": 7, "external": true,
		"custom:dept": "blue", "jwt:sub": "claimed", "aws:username": "claimed", "aws:Referer": "claimed",
		"teams": []string{"red, blue", "green"}, "levels": []int{3, 1000000}, "number": int64(9007199254740993), "million": json.Number("1e6"),
		"mixed": []interface{}{"blue", int64(9007199254740993), true, map[string]int{"id": 1}}, "nothing": nil, "none": []string{}, "is_admin": true,
		"access":                map[string][]string{"roles": {"editor"}},
		oidc.PrincipalTagsClaim: map[string]interface{}{"team": "blue", "site": []string{"north", "south"}, "badge": 7},
		"home":                  "north", "other": "south",
	})

	const everyone = `"Principal":"*"`
	for _, tt := range []struct {
		name, condition string
		matches         bool
		skip            string // the callers and places that have another value for the key
	}{
		{"tag", `"StringEquals":{"aws:PrincipalTag/team":"blue"}`, true, ""},
		{"another tag", `"StringEquals":{"aws:PrincipalTag/team":"red"}`, false, ""},
		{"not the tag", `"StringNotEquals":{"aws:PrincipalTag/team":"blue"}`, false, ""},
		{"first value of a tag", `"StringEquals":{"aws:PrincipalTag/site":"north"}`, true, ""},
		{"second value of a tag", `"StringEquals":{"aws:PrincipalTag/site":"south"}`, true, ""},
		{"not a value of a tag", `"StringNotEquals":{"aws:PrincipalTag/site":"south"}`, false, ""},
		{"all values of a tag", `"ForAllValues:StringEquals":{"aws:PrincipalTag/site":["north","south"]}`, true, ""},
		{"more values of a tag", `"ForAllValues:StringEquals":{"aws:PrincipalTag/site":"north"}`, false, ""},
		{"variable of a tag", `"StringEquals":{"jwt:home":"${aws:PrincipalTag/site}"}`, true, ""},
		{"variable of a tag, second value", `"StringEquals":{"jwt:other":"${aws:PrincipalTag/site}"}`, false, ""},
		{"number in a tag", `"StringEquals":{"aws:PrincipalTag/badge":"7"}`, true, ""},
		{"first group", `"StringEquals":{"jwt:groups":"staff"}`, true, ""},
		{"second group", `"StringLike":{"jwt:groups":"gue*"}`, true, ""},
		{"another group", `"StringEquals":{"jwt:groups":"admins"}`, false, ""},
		{"role claim", `"StringEquals":{"jwt:roles":"reader"}`, true, ""},
		{"role claim that is a number", `"StringEquals":{"jwt:roles":"7"}`, true, ""},
		{"subject", `"StringEquals":{"jwt:sub":"alice"}`, true, ""},
		{"not the subject", `"StringNotEquals":{"jwt:sub":"alice"}`, false, ""},
		{"claim named as the subject", `"StringEquals":{"jwt:sub":"claimed"}`, false, ""},
		{"email", `"StringEqualsIgnoreCase":{"jwt:email":"Alice@example.com"}`, true, ""},
		{"no such claim", `"Null":{"jwt:phone":"true"}`, true, ""},
		{"number", `"NumericGreaterThan":{"jwt:level":"5"}`, true, ""},
		{"first of a list", `"StringEquals":{"jwt:teams":"red, blue"}`, true, ""},
		{"second of a list", `"StringLike":{"jwt:teams":"gr*"}`, true, ""},
		{"all of a list", `"ForAllValues:StringEquals":{"jwt:teams":["green","red, blue"]}`, true, ""},
		{"not all of a list", `"ForAllValues:StringEquals":{"jwt:teams":["green"]}`, false, ""},
		{"not in a list", `"StringNotEquals":{"jwt:teams":"green"}`, false, ""},
		{"part of a value of a list", `"StringEquals":{"jwt:teams":"blue"}`, false, ""},
		{"list of numbers", `"NumericEquals":{"jwt:levels":"1000000"}`, true, ""},
		{"text of a number in a list", `"StringEquals":{"jwt:levels":"1000000"}`, true, ""},
		{"number with many digits", `"StringEquals":{"jwt:number":"9007199254740993"}`, true, ""},
		{"number next to it", `"StringEquals":{"jwt:number":"9007199254740992"}`, false, ""},
		{"number with an exponent", `"StringEquals":{"jwt:million":"1000000"}`, true, ""},
		{"text beside an object", `"StringEquals":{"jwt:mixed":"blue"}`, true, ""},
		{"number beside an object", `"StringEquals":{"jwt:mixed":"9007199254740993"}`, true, ""},
		{"bool in a list", `"StringEquals":{"jwt:mixed":"true"}`, true, ""},
		{"object in a list", `"StringEquals":{"jwt:mixed":"{\"id\":1}"}`, true, ""},
		{"null claim", `"Null":{"jwt:nothing":"true"}`, true, ""},
		{"empty list", `"Null":{"jwt:none":"true"}`, true, ""},
		{"all of an empty list", `"ForAllValues:StringEquals":{"jwt:none":"staff"},"Null":{"jwt:none":"false"}`, false, ""},
		{"object", `"StringLike":{"jwt:access":"*\"editor\"*"}`, true, ""},
		{"bool", `"Bool":{"jwt:external":"true"}`, true, ""},
		{"claim with a colon", `"StringEquals":{"jwt:custom:dept":"blue"}`, true, ""},
		{"claim under its own name", `"StringEquals":{"custom:dept":"blue"}`, true, ""},
		{"claim named as a key of the request", `"StringEquals":{"aws:Referer":"claimed"}`, false, ""},
		{"claim named as the user", `"StringEquals":{"aws:username":"claimed"}`, false, ""},
		{"user of a session", `"StringEquals":{"aws:username":"alice"}`, true, "bearer, trust policy"},
		{"session", `"StringEquals":{"aws:PrincipalType":"AssumedRole"}`, true, "bearer"},
		{"some user", `"Null":{"aws:username":"false"}`, true, "trust policy"},
		{"role type", `"StringEquals":{"aws:PrincipalType":"IAMRole"}`, true, "session, trust policy"},
		{"role", `"ArnLike":{"aws:PrincipalArn":["arn:aws:iam::*:role/Staff","arn:aws:iam::role/Staff"]}`, true, ""},
	} {
		// The ARN of a role can be without an account.
		for _, roleArn := range []string{"arn:aws:iam::000000000000:role/Staff", "arn:aws:iam::role/Staff"} {
			t.Run(tt.name+" "+roleArn, func(t *testing.T) {
				statements := func(elements string) string {
					return `{"Version":"2012-10-17","Statement":[
					{"Effect":"Allow",` + elements + `},
					{"Effect":"Deny",` + elements + `,"Condition":{` + tt.condition + `}}]}`
				}
				const readAll = `"Action":"s3:GetObject","Resource":"arn:aws:s3:::*"`

				for _, place := range []string{"role policy", "bucket policy", "trust policy"} {
					manager := newTestSTSIntegrationManager(t)
					provider := oidc.NewOIDCProvider("test-oidc")
					require.NoError(t, provider.Initialize(&oidc.OIDCConfig{
						Issuer: issuer, ClientID: "test-client", JWKSUri: issuer + "/jwks",
						AllowedPrincipalTagKeys: []string{"team", "site", "badge"},
						RoleMapping:             &providers.RoleMapping{DefaultRole: roleArn},
					}))
					require.NoError(t, manager.RegisterIdentityProvider(provider))
					role := &integration.RoleDefinition{TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
						Effect: "Allow", Principal: map[string]interface{}{"Federated": "test-oidc"}, Action: []string{"sts:AssumeRoleWithWebIdentity"},
					}}}}
					iam := &IdentityAccessManagement{isAuthEnabled: true, iamIntegration: NewS3IAMIntegration(manager, "")}
					require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{}))
					iam.policyEngine = NewBucketPolicyEngine()
					switch place {
					case "role policy":
						var document policy.PolicyDocument
						require.NoError(t, json.Unmarshal([]byte(statements(readAll)), &document))
						require.NoError(t, manager.CreatePolicy(ctx, "", "StaffData", &document))
						role.AttachedPolicies = []string{"StaffData"}
					case "bucket policy":
						require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("b", statements(everyone+`,`+readAll)))
					case "trust policy":
						next := &integration.RoleDefinition{TrustPolicy: &policy.PolicyDocument{}}
						require.NoError(t, json.Unmarshal([]byte(statements(everyone+`,"Action":"sts:AssumeRole"`)), next.TrustPolicy))
						require.NoError(t, manager.CreateRole(ctx, "", "Next", next))
					}
					require.NoError(t, manager.CreateRole(ctx, "", "Staff", role))

					sessionOf := func(r *http.Request) {
						response, err := manager.AssumeRoleWithWebIdentity(ctx, &sts.AssumeRoleWithWebIdentityRequest{
							RoleArn: roleArn, WebIdentityToken: signed, RoleSessionName: "app",
						})
						require.NoError(t, err)
						r.Header.Set("X-Amz-Security-Token", response.Credentials.SessionToken)
						require.NoError(t, signRequestV4(r, response.Credentials.AccessKeyId, response.Credentials.SecretAccessKey))
					}
					if place == "trust policy" {
						body := url.Values{
							"Action": {"AssumeRole"}, "Version": {"2011-06-15"}, "RoleSessionName": {"next"},
							"RoleArn": {"arn:aws:iam::000000000000:role/Next"},
						}.Encode()
						r, err := newTestRequest(http.MethodPost, "http://s3.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
						require.NoError(t, err)
						r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
						sessionOf(r)
						rec := httptest.NewRecorder()
						NewSTSHandlers(manager.GetSTSService(), iam).HandleSTSRequest(rec, r)
						if !strings.Contains(tt.skip, place) {
							assert.Equal(t, !tt.matches, rec.Code == http.StatusOK, "%s: %s", place, rec.Body.String())
						}
						continue
					}
					for caller, authenticate := range map[string]func(r *http.Request){
						"session": sessionOf,
						"bearer":  func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+signed) },
					} {
						if strings.Contains(tt.skip, caller) {
							continue
						}
						r, err := newTestRequest(http.MethodGet, "http://s3.seaweedfs.test/b/file.txt", 0, nil)
						require.NoError(t, err)
						authenticate(r)
						_, errCode := iam.authRequest(mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "file.txt"}), s3_constants.ACTION_READ)
						assert.Equal(t, !tt.matches, errCode == s3err.ErrNone, "%s, %s", place, caller)
					}
				}
			})
		}
	}
}

// The roles that the provider's mapping gives are not the roles claim of the token, and a role
// with a comma in its name is one role.
func TestMappedRolesAreNotTheRolesClaim(t *testing.T) {
	ctx := context.Background()
	const mapped = "arn:aws:iam::role/Staff,Lead"
	for name, claims := range map[string]jwt.MapClaims{
		"no claim":   {"sub": "alice"},
		"null":       {"sub": "alice", "roles": nil},
		"empty list": {"sub": "alice", "roles": []string{}},
	} {
		t.Run(name, func(t *testing.T) {
			issuer, signed := signedWebIdentity(t, claims)
			for _, mapping := range []*providers.RoleMapping{nil, {DefaultRole: " " + mapped}} {
				manager := newTestSTSIntegrationManager(t)
				provider := oidc.NewOIDCProvider("test-oidc")
				require.NoError(t, provider.Initialize(&oidc.OIDCConfig{
					Issuer: issuer, ClientID: "test-client", JWKSUri: issuer + "/jwks", RoleMapping: mapping,
				}))
				require.NoError(t, manager.RegisterIdentityProvider(provider))
				for _, role := range []string{"Staff", "Staff,Lead"} {
					require.NoError(t, manager.CreateRole(ctx, "", role, &integration.RoleDefinition{TrustPolicy: &policy.PolicyDocument{
						Version: "2012-10-17", Statement: []policy.Statement{{
							Effect: "Allow", Principal: map[string]interface{}{"Federated": "test-oidc"}, Action: []string{"sts:AssumeRoleWithWebIdentity"},
						}},
					}}))
				}
				response, err := manager.AssumeRoleWithWebIdentity(ctx, &sts.AssumeRoleWithWebIdentityRequest{
					RoleArn: mapped, WebIdentityToken: signed, RoleSessionName: "app",
				})
				require.NoError(t, err)
				session, err := manager.GetSTSService().ValidateSessionToken(ctx, response.Credentials.SessionToken)
				require.NoError(t, err)
				assert.NotContains(t, session.RequestContext, "roles")

				if mapping == nil {
					continue
				}
				r := httptest.NewRequest(http.MethodGet, "/b/file.txt", nil)
				r.Header.Set("Authorization", "Bearer "+signed)
				identity, errCode := NewS3IAMIntegration(manager, "").AuthenticateJWT(ctx, r)
				require.Equal(t, s3err.ErrNone, errCode)
				assert.Equal(t, mapped, identity.Principal)
				assert.NotContains(t, identity.Claims, "roles")
			}
		})
	}
}
