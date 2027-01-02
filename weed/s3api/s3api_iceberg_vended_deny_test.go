package s3api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/credentials"
	v4 "github.com/aws/aws-sdk-go/aws/signer/v4"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// A Deny for a user holds for the table credentials that a catalog hands out to
// it, as long as it is there. A permission that the user only lacks does not.
func TestVendedSessionKeepsTheDeniesOfItsUser(t *testing.T) {
	const (
		allow     = `{"Effect":"Allow","Action":"s3tables:*","Resource":"*"}`
		files     = `"Resource":"arn:aws:s3:::warehouse/ns/t/`
		tagged    = `,"Condition":{"StringEquals":{"s3:ExistingObjectTag/class":"secret"}}`
		notTagged = `,"Condition":{"StringNotEquals":{"s3:ExistingObjectTag/class":"secret"}}`
	)
	deny := func(rest string) string { return `{"Effect":"Deny",` + rest + `}` }
	for name, tc := range map[string]struct {
		own, bucket         string // statements of the user's and the bucket's policy
		get, put, list, del bool
	}{
		"no Deny":                {own: allow, get: true, put: true, list: true, del: true},
		"on reads of the files":  {own: allow + "," + deny(`"Action":"s3:GetObject",`+files+`*"`), put: true, list: true, del: true},
		"on writes of the files": {own: allow + "," + deny(`"Action":["s3:PutObject","s3:DeleteObject"],`+files+`*"`), get: true, list: true},
		"on other files":         {own: allow + "," + deny(`"Action":"s3:*",`+files+`metadata/*"`), get: true, put: true, list: true, del: true},
		"on the listing":         {own: allow + "," + deny(`"Action":"s3:ListBucket","Resource":"*"`), get: true, put: true, del: true},
		"on a tag":               {own: allow + "," + deny(`"Action":"s3:GetObject","Resource":"*"`+tagged), put: true, list: true, del: true},
		"on other tags":          {own: allow + "," + deny(`"Action":"s3:GetObject","Resource":"*"`+notTagged), get: true, put: true, list: true, del: true},
		"for all but the role, in the bucket policy": {own: allow, bucket: deny(`"Principal":"*","Action":"s3:*",` + files + `*","Condition":{"StringNotLike":{"aws:PrincipalArn":"*role/TableFiles*"}}`),
			get: true, put: true, list: true, del: true},
	} {
		t.Run(name, func(t *testing.T) {
			s3a := vendingServer(t)
			manager := newTestSTSIntegrationManager(t)
			require.NoError(t, manager.CreatePolicy(t.Context(), "", "all", &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
				Effect: "Allow", Action: []string{"s3:*"}, Resource: []string{"*"},
			}}}))
			require.NoError(t, manager.CreateRole(t.Context(), "", "TableFiles", &integration.RoleDefinition{
				RoleName: "TableFiles", AttachedPolicies: []string{"all"},
				TrustPolicy: &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
					Effect: "Allow", Principal: map[string]interface{}{"Federated": icebergVendedCredentialsProvider}, Action: []string{"sts:AssumeRoleWithCredentials"},
				}}},
			}))
			s3a.SetIcebergCredentialRole("arn:aws:iam::role/TableFiles", 3600)
			s3a.iam.isAuthEnabled = true
			s3a.iam.SetIAMIntegration(NewS3IAMIntegration(manager, ""))
			s3a.iam.objectEntryForPolicy = func(*http.Request, string, string) (map[string][]byte, bool) {
				return map[string][]byte{S3TAG_PREFIX + "class": []byte("secret")}, true
			}
			s3a.iam.policyEngine = NewBucketPolicyEngine()
			document := func(statements string) string { return `{"Version":"2012-10-17","Statement":[` + statements + `]}` }
			if tc.bucket != "" {
				require.NoError(t, s3a.iam.policyEngine.engine.SetBucketPolicy("warehouse", document(tc.bucket)))
			}
			require.NoError(t, s3a.iam.PutPolicy("own", document(tc.own)))
			s3a.iam.nameToIdentity["shared-user"].PolicyNames = []string{"own"}

			session := vend(t, s3a, "shared-user", sharedKeyA, sharedSecretA)
			may := func(method, target string, action Action) bool {
				r := httptest.NewRequest(method, "http://localhost:8333/warehouse"+target, nil)
				r = mux.SetURLVars(r, map[string]string{"bucket": "warehouse", "object": strings.TrimPrefix(r.URL.Path, "/warehouse")})
				_, err := v4.NewSigner(credentials.NewStaticCredentials(session.AccessKeyID, session.SecretAccessKey, session.SessionToken)).Sign(r, nil, "s3", "us-east-1", time.Now())
				require.NoError(t, err)
				_, errCode := s3a.iam.authRequest(r, action)
				return errCode == s3err.ErrNone
			}
			check := func(when string, get, put, list, del bool) {
				require.Equal(t, get, may(http.MethodGet, "/ns/t/data/f.parquet", s3_constants.ACTION_READ), "get, %s", when)
				require.Equal(t, put, may(http.MethodPut, "/ns/t/data/f.parquet", s3_constants.ACTION_WRITE), "put, %s", when)
				require.Equal(t, list, may(http.MethodGet, "?list-type=2&prefix=ns/t/", s3_constants.ACTION_LIST), "list, %s", when)
				require.Equal(t, del, may(http.MethodDelete, "/ns/t/data/f.parquet", s3_constants.ACTION_WRITE), "delete, %s", when)
			}
			check("with the policies", tc.get, tc.put, tc.list, tc.del)
			require.NoError(t, s3a.iam.PutPolicy("own", document(allow)))
			if tc.bucket == "" {
				check("without the Deny", true, true, true, true)
			}
		})
	}
}
