package s3api

import (
	"encoding/json"
	"net/http"
	"net/url"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/ldap"
	"github.com/seaweedfs/seaweedfs/weed/iam/ldap/ldaptest"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// aws:username is the name of a local user, or that of a user of an identity provider
// as long as no local user has it. The name that the provider has for its user is known
// under another key as well.
func TestProviderUserIsNotTheLocalUserOfItsName(t *testing.T) {
	const roleArn = "arn:aws:iam::" + defaultAccountID + ":role/Staff"
	issuer, sign := oidcIssuer(t)
	directory := ldaptest.StartDirectory(t)
	statements := []policy.Statement{{
		Effect: "Allow", Action: []string{"s3:GetObject"},
		Resource: []string{"arn:aws:s3:::b/home/${aws:username}/*", "arn:aws:s3:::b/ldap/${ldap:username}/*", "arn:aws:s3:::b/oidc/${jwt:sub}/*"},
	}}
	for _, place := range []string{"role policy", "bucket policy"} {
		roleStatements := statements
		if place == "bucket policy" {
			roleStatements = nil
		}
		manager := staffRole(t, issuer, roleArn, roleStatements)
		provider := ldap.NewLDAPProvider("staff")
		require.NoError(t, provider.Initialize(&ldap.LDAPConfig{Server: directory, BaseDN: "dc=example,dc=org", UserFilter: "(uid=%s)"}))
		t.Cleanup(func() { provider.Close() })
		require.NoError(t, manager.RegisterIdentityProvider(provider))

		iam := &IdentityAccessManagement{isAuthEnabled: true, policyEngine: NewBucketPolicyEngine()}
		iam.SetIAMIntegration(NewS3IAMIntegration(manager, ""))
		if place == "bucket policy" {
			statement := statements[0]
			statement.Principal = "*"
			document, err := json.Marshal(policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{statement}})
			require.NoError(t, err)
			require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("b", string(document)))
		}

		byLDAP := requestSession(t, NewSTSHandlers(manager.GetSTSService(), iam), STSCredentials{AccessKeyId: "none", SecretAccessKey: "none"}, url.Values{
			"Action": {"AssumeRoleWithLDAPIdentity"}, "RoleSessionName": {"app"}, "RoleArn": {roleArn}, "LDAPUsername": {"alice"}, "LDAPPassword": {"password"},
		})
		byOIDC := webIdentitySession(t, manager, roleArn, sign("alice"))
		signers := map[string]func(r *http.Request){
			"bearer": func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+sign("alice")) },
			"oidc":   func(r *http.Request) { signWithSession(t, r, byOIDC) },
			"ldap":   func(r *http.Request) { signWithSession(t, r, byLDAP) },
		}
		// What an OIDC provider is named does not make it an LDAP one.
		byNamedLDAP := signSession(t, manager.GetSTSService(), roleArn, "Staff", func(claims *sts.STSSessionClaims) {
			claims.WithIdentityProvider("ldap", "alice", issuer).
				WithParentUser(sts.ComputeParentUser("alice", issuer)).WithRequestContext(map[string]interface{}{"sub": "alice", "ldap:username": "alice"})
		})
		signers["oidc named ldap"] = func(r *http.Request) { signWithSession(t, r, byNamedLDAP) }
		for name, session := range map[string]STSCredentials{"oidc": byOIDC, "ldap": byLDAP} {
			chained := chainedSession(t, manager, iam, session)
			signers["chained "+name] = func(r *http.Request) { signWithSession(t, r, chained) }
		}

		for _, local := range []string{"bob", "alice", "bob"} {
			require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{Name: local}}}))
			for name, signRequest := range signers {
				fromLDAP := name == "ldap" || name == "chained ldap"
				for object, allowed := range map[string]bool{"ldap/alice/f": fromLDAP, "oidc/alice/f": !fromLDAP, "home/alice/f": local != "alice", "home/Staff/f": false} {
					r, err := newTestRequest(http.MethodGet, "http://s3.seaweedfs.test/b/"+object, 0, nil)
					require.NoError(t, err)
					signRequest(r)
					_, errCode := iam.authRequest(mux.SetURLVars(r, map[string]string{"bucket": "b", "object": object}), s3_constants.ACTION_READ)
					assert.Equal(t, allowed, errCode == s3err.ErrNone, "%s, %s: %s with a local user %s", place, name, object, local)
				}
			}
		}
	}
}
