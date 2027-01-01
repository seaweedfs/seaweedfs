package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/credentials"
	v4 "github.com/aws/aws-sdk-go/aws/signer/v4"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/stretchr/testify/require"
)

func serveTables(t *testing.T, handler http.Handler, creds *credentials.Credentials, method, target, body string) int {
	t.Helper()
	r := httptest.NewRequest(method, "http://localhost:8333"+target, strings.NewReader(body))
	_, err := v4.NewSigner(creds).Sign(r, strings.NewReader(body), "s3tables", rowsTestRegion, time.Now())
	require.NoError(t, err)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, r)
	return rr.Code
}

// A Deny in the policies of an administrator or of its groups holds for S3 Tables as it
// does for S3.
func TestS3TablesDenyHoldsForTablesAdmin(t *testing.T) {
	const deny = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny",` +
		`"Action":["s3tables:DeleteTable","s3tables:CreateTableBucket","s3tables:ListTableBuckets"],"Resource":"*"}]}`
	for _, action := range []string{"Admin", "s3tables:*"} {
		for _, attachedTo := range []string{"user", "group"} {
			t.Run(action+" "+attachedTo, func(t *testing.T) {
				s3a, router, _ := newRowsTestServerOnFiler(t)
				catalog := mux.NewRouter().SkipClean(true)
				iceberg.NewServer(s3a, s3a).RegisterRoutes(catalog)
				require.NoError(t, s3a.iam.PutPolicy("deny", deny))
				identity := &iam_pb.Identity{Name: "ops", Actions: []string{action}, Account: &iam_pb.Account{Id: "admin"},
					Credentials: []*iam_pb.Credential{{AccessKey: "ops", SecretKey: "ops-secret"}}}
				if attachedTo == "user" {
					identity.PolicyNames = []string{"deny"}
				} else {
					require.NoError(t, s3a.iam.PutGroup(&iam_pb.Group{Name: "operators", Members: []string{"ops"}, PolicyNames: []string{"deny"}}))
				}
				require.NoError(t, s3a.iam.UpsertIdentity(identity))
				ops := credentials.NewStaticCredentials("ops", "ops-secret", "")

				require.NotEqual(t, http.StatusNoContent, serveTables(t, catalog, ops, http.MethodDelete, "/v1/"+rowsTestBucket+"/namespaces/ns/tables/events", ""))
				require.NotEqual(t, http.StatusOK, serveTables(t, router, ops, http.MethodDelete, "/tables/"+rowsTestBucketPath+"/ns/events", ""))
				require.Equal(t, http.StatusOK, serveTables(t, router, ops, http.MethodGet, "/tables/"+rowsTestBucketPath, ""), "what the policy does not deny is allowed")
				require.Equal(t, http.StatusForbidden, serveTables(t, router, ops, http.MethodPut, "/buckets", `{"name":"another-bucket"}`))
				require.Equal(t, http.StatusForbidden, serveTables(t, router, ops, http.MethodGet, "/buckets", ""))
			})
		}
	}
}

// A session of the owner of a table bucket is held by its session policy and by a Deny
// of its role. A web identity session does not carry the names of the role's policies.
func TestS3TablesSessionOfTheOwner(t *testing.T) {
	const allowRead = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3tables:GetTable"],"Resource":"*"}]}`
	for name, tt := range map[string]struct {
		rolePolicies  []string
		sessionPolicy string
		deleted       bool
	}{
		"no limits":      {nil, "", true},
		"role denies":    {[]string{"no-delete"}, "", false},
		"session policy": {nil, allowRead, false},
	} {
		t.Run(name, func(t *testing.T) {
			s3a, router, _ := newRowsTestServerOnFiler(t)
			manager := newTestSTSIntegrationManager(t)
			s3a.iam.SetIAMIntegration(NewS3IAMIntegration(manager, ""))
			require.NoError(t, s3a.iam.PutPolicy("no-delete", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3tables:DeleteTable","Resource":"*"}]}`))
			require.NoError(t, manager.CreateRole(context.Background(), "", "engineer", &integration.RoleDefinition{AttachedPolicies: tt.rolePolicies}))
			issued, _, err := NewSTSHandlers(manager.GetSTSService(), s3a.iam).prepareSTSCredentials(context.Background(),
				"arn:aws:iam::"+defaultAccountID+":role/engineer", "", "job", nil, tt.sessionPolicy, func(claims *sts.STSSessionClaims) {
					claims.WithParentUser("owner").WithPolicies(nil)
				})
			require.NoError(t, err)
			session := credentials.NewStaticCredentials(issued.AccessKeyId, issued.SecretAccessKey, issued.SessionToken)

			code := serveTables(t, router, session, http.MethodDelete, "/tables/"+rowsTestBucketPath+"/ns/events", "")
			if tt.deleted {
				require.Equal(t, http.StatusOK, code)
			} else {
				require.NotEqual(t, http.StatusOK, code)
			}
			if tt.sessionPolicy != "" {
				require.Equal(t, http.StatusForbidden, serveTables(t, router, session, http.MethodGet, "/buckets", ""))
			}
		})
	}
}
