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
	"github.com/seaweedfs/seaweedfs/weed/s3api/lance"
	"github.com/stretchr/testify/require"
)

func serveTables(t *testing.T, handler http.Handler, creds *credentials.Credentials, method, target, body string) (int, string) {
	t.Helper()
	r := httptest.NewRequest(method, "http://localhost:8333"+target, strings.NewReader(body))
	_, err := v4.NewSigner(creds).Sign(r, strings.NewReader(body), "s3tables", rowsTestRegion, time.Now())
	require.NoError(t, err)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, r)
	return rr.Code, rr.Body.String()
}

func requireTables(t *testing.T, want int, message string, handler http.Handler, creds *credentials.Credentials, method, target, body string) {
	t.Helper()
	code, answer := serveTables(t, handler, creds, method, target, body)
	require.Equal(t, want, code, answer)
	require.Contains(t, answer, message)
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
					require.NoError(t, storeAndPutGroup(s3a.iam, &iam_pb.Group{Name: "operators", Members: []string{"ops"}, PolicyNames: []string{"deny"}}))
				}
				require.NoError(t, storeAndUpsertIdentity(s3a.iam, identity))
				ops := credentials.NewStaticCredentials("ops", "ops-secret", "")

				requireTables(t, http.StatusForbidden, "not authorized to delete table", catalog, ops, http.MethodDelete, "/v1/"+rowsTestBucket+"/namespaces/ns/tables/events", "")
				requireTables(t, http.StatusForbidden, "not authorized to delete table", router, ops, http.MethodDelete, "/tables/"+rowsTestBucketPath+"/ns/events", "")
				requireTables(t, http.StatusOK, `"events"`, router, ops, http.MethodGet, "/tables/"+rowsTestBucketPath, "")
				requireTables(t, http.StatusForbidden, "not authorized to create table buckets", router, ops, http.MethodPut, "/buckets", `{"name":"another-bucket"}`)
				requireTables(t, http.StatusForbidden, "not authorized to list table buckets", router, ops, http.MethodGet, "/buckets", "")
			})
		}
	}
}

// A caller that may create table buckets by its static actions is held by the policies
// of its groups, in the S3 Tables API and where a Lance namespace is a table bucket.
func TestS3TablesGroupDenyOfBucketCreation(t *testing.T) {
	s3a, router, _ := newRowsTestServerOnFiler(t)
	lanceCatalog := mux.NewRouter().SkipClean(true)
	lance.NewServer(s3a, s3a).RegisterRoutes(lanceCatalog)
	require.NoError(t, s3a.iam.PutPolicy("deny", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny",`+
		`"Action":"s3tables:CreateTableBucket","Resource":"arn:aws:s3tables:*:*:bucket/private-*"}]}`))
	require.NoError(t, storeAndPutGroup(s3a.iam, &iam_pb.Group{Name: "makers", Members: []string{"maker"}, PolicyNames: []string{"deny"}}))
	require.NoError(t, storeAndUpsertIdentity(s3a.iam, &iam_pb.Identity{Name: "maker", Actions: []string{"s3tables:CreateTableBucket"},
		Credentials: []*iam_pb.Credential{{AccessKey: "maker", SecretKey: "maker-secret"}}}))
	maker := credentials.NewStaticCredentials("maker", "maker-secret", "")

	const refused = "not authorized to create table buckets"
	requireTables(t, http.StatusOK, "", router, maker, http.MethodPut, "/buckets", `{"name":"open-tables"}`)
	requireTables(t, http.StatusForbidden, refused, router, maker, http.MethodPut, "/buckets", `{"name":"private-tables"}`)
	requireTables(t, http.StatusOK, "", lanceCatalog, maker, http.MethodPost, "/v1/namespace/open-lance/create", `{}`)
	requireTables(t, http.StatusForbidden, refused, lanceCatalog, maker, http.MethodPost, "/v1/namespace/private-lance/create", `{}`)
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

			want, message := http.StatusForbidden, "not authorized to delete table"
			if tt.deleted {
				want, message = http.StatusOK, ""
			}
			requireTables(t, want, message, router, session, http.MethodDelete, "/tables/"+rowsTestBucketPath+"/ns/events", "")
			if tt.sessionPolicy != "" {
				requireTables(t, http.StatusForbidden, "not authorized to list table buckets", router, session, http.MethodGet, "/buckets", "")
			}
		})
	}
}

// A Deny on the encryption of a new table bucket is judged by the one in the request.
func TestCreateTableBucketDenyOnEncryption(t *testing.T) {
	const aes256 = `,"encryptionConfiguration":{"sseAlgorithm":"AES256"}`
	for name, tt := range map[string]struct {
		operator, encryption string
		code                 int
		message              string
	}{
		"required and requested":     {"StringNotEquals", aes256, http.StatusOK, ""},
		"required and not requested": {"StringNotEquals", "", http.StatusForbidden, "not authorized to create table buckets"},
		"refused and requested":      {"StringEquals", aes256, http.StatusForbidden, "not authorized to create table buckets"},
	} {
		t.Run(name, func(t *testing.T) {
			s3a, router, _ := newRowsTestServerOnFiler(t)
			require.NoError(t, s3a.iam.PutPolicy("encryption", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3tables:CreateTableBucket","Resource":"*",`+
				`"Condition":{"`+tt.operator+`":{"s3tables:SSEAlgorithm":"AES256"}}}]}`))
			require.NoError(t, storeAndUpsertIdentity(s3a.iam, &iam_pb.Identity{Name: "ops", Actions: []string{"Admin"}, PolicyNames: []string{"encryption"},
				Account: &iam_pb.Account{Id: "admin"}, Credentials: []*iam_pb.Credential{{AccessKey: "ops", SecretKey: "ops-secret"}}}))
			ops := credentials.NewStaticCredentials("ops", "ops-secret", "")
			requireTables(t, tt.code, tt.message, router, ops, http.MethodPut, "/buckets", `{"name":"another-bucket"`+tt.encryption+`}`)
		})
	}
}
