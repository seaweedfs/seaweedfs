package s3api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/stretchr/testify/require"
)

func TestVectorIAMPolicies(t *testing.T) {
	const resource = "arn:aws:s3vectors:us-east-1:000000000000:bucket/embeddings/index/docs"
	for _, action := range []string{"s3vectors:QueryVectors", "s3vectors:*"} {
		t.Run(action, func(t *testing.T) {
			iam := &IdentityAccessManagement{isAuthEnabled: true}
			require.NoError(t, iam.PutPolicy("vectors", fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":%q,"Resource":%q,"Condition":{"StringEquals":{"aws:ResourceTag/team":"search"}}}]}`, action, resource)))
			identity := &Identity{Name: "reader", PolicyNames: []string{"vectors"}}
			r := httptest.NewRequest("POST", "/QueryVectors", nil)
			r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), identity))
			server := &S3ApiServer{iam: iam}
			allowed, denied := server.EvaluateIAMPolicy(r, "s3vectors:QueryVectors", resource, &s3tables.PolicyContext{ResourceTags: map[string]string{"team": "search"}})
			require.True(t, allowed)
			require.False(t, denied)
			allowed, denied = server.EvaluateIAMPolicy(r, "s3vectors:QueryVectors", resource, &s3tables.PolicyContext{ResourceTags: map[string]string{"team": "other"}})
			require.False(t, allowed)
			require.False(t, denied)
			allowed, _ = server.EvaluateIAMPolicy(r, "s3vectors:QueryVectors", resource+"-other", &s3tables.PolicyContext{ResourceTags: map[string]string{"team": "search"}})
			require.False(t, allowed)
			require.NoError(t, iam.PutPolicy("deny", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3vectors:QueryVectors","Resource":"*"}]}`))
			identity.PolicyNames = append(identity.PolicyNames, "deny")
			allowed, denied = server.EvaluateIAMPolicy(r, "s3vectors:QueryVectors", resource, &s3tables.PolicyContext{ResourceTags: map[string]string{"team": "search"}})
			require.False(t, allowed)
			require.True(t, denied)
		})
	}
}

func TestEmbeddedIAMAcceptsVectorPoliciesWithoutFlattening(t *testing.T) {
	api := &EmbeddedIamApi{}
	for _, effect := range []string{"Allow", "Deny"} {
		raw := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":%q,"Action":"s3vectors:*","Resource":"arn:aws:s3vectors:us-east-1:000000000000:bucket/embeddings/*"}]}`, effect)
		policy, err := api.GetPolicyDocument(&raw)
		require.NoError(t, err)
		actions, complete := api.getActions(&policy)
		require.False(t, complete)
		require.Empty(t, actions)
	}
}

func TestVectorIAMBucketTagDeny(t *testing.T) {
	iam := &IdentityAccessManagement{isAuthEnabled: true}
	require.NoError(t, iam.PutPolicy("vectors", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3vectors:*","Resource":"*"},{"Effect":"Deny","Action":"s3vectors:QueryVectors","Resource":"*","Condition":{"StringEquals":{"s3vectors:VectorBucketTag/classification":"private"}}}]}`))
	identity := &Identity{Name: "reader", PolicyNames: []string{"vectors"}}
	r := httptest.NewRequest("POST", "/QueryVectors", nil)
	r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), identity))
	server := &S3ApiServer{iam: iam}
	allowed, denied := server.EvaluateIAMPolicy(r, "s3vectors:QueryVectors", "arn:aws:s3vectors:us-east-1:000000000000:bucket/embeddings/index/docs", &s3tables.PolicyContext{TableBucketTags: map[string]string{"classification": "private"}})
	require.False(t, allowed)
	require.True(t, denied)
}

func TestTablesIAMPolicyBoundary(t *testing.T) {
	iam := &IdentityAccessManagement{isAuthEnabled: true}
	require.NoError(t, iam.PutPolicy("tables", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3tables:*","Resource":"*"}]}`))
	identity := &Identity{Name: "reader", PolicyNames: []string{"tables"}, permissionBoundary: []Action{"s3tables:ListNamespaces"}}
	r := httptest.NewRequest("POST", "/", nil)
	r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), identity))
	server := &S3ApiServer{iam: iam}
	const bucket = "arn:aws:s3tables:us-east-1:000000000000:bucket/warehouse"
	allowed, _ := server.EvaluateIAMPolicy(r, "s3tables:ListNamespaces", bucket, &s3tables.PolicyContext{})
	require.True(t, allowed)
	allowed, denied := server.EvaluateIAMPolicy(r, "s3tables:DeleteTableBucket", bucket, &s3tables.PolicyContext{})
	require.False(t, allowed, "the parent's Allow stays inside the service account's boundary")
	require.False(t, denied)
}

func TestTablesIAMPolicyConditionKeys(t *testing.T) {
	iam := &IdentityAccessManagement{isAuthEnabled: true}
	require.NoError(t, iam.PutPolicy("tables", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3tables:*","Resource":"*"},`+
		`{"Effect":"Deny","Action":"s3tables:GetTable","Resource":"*","Condition":{"StringEquals":{"s3tables:namespace":"secret"}}}]}`))
	identity := &Identity{Name: "reader", PolicyNames: []string{"tables"}}
	r := httptest.NewRequest("POST", "/", nil)
	r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), identity))
	server := &S3ApiServer{iam: iam}
	const table = "arn:aws:s3tables:us-east-1:000000000000:bucket/warehouse/table/orders"
	allowed, denied := server.EvaluateIAMPolicy(r, "s3tables:GetTable", table, &s3tables.PolicyContext{Namespace: "public", TableName: "orders"})
	require.True(t, allowed)
	require.False(t, denied)
	allowed, denied = server.EvaluateIAMPolicy(r, "s3tables:GetTable", table, &s3tables.PolicyContext{Namespace: "secret", TableName: "orders"})
	require.False(t, allowed)
	require.True(t, denied)
}

// A table bucket policy that names a role is for the role's sessions, but an Allow
// there does not lift the limits of the policy a session was issued with.
func TestTablePolicyForARoleKeepsTheSessionPolicy(t *testing.T) {
	const role = "arn:aws:iam::" + defaultAccountID + ":role/app"
	const bucket = "arn:aws:s3tables:us-east-1:" + defaultAccountID + ":bucket/warehouse"
	manager := newTestSTSIntegrationManager(t)
	require.NoError(t, manager.CreateRole(context.Background(), "", "app", &integration.RoleDefinition{}))
	iam := &IdentityAccessManagement{isAuthEnabled: true, iamIntegration: NewS3IAMIntegration(manager, "")}
	server := &S3ApiServer{iam: iam}
	permitted := func(operation, sessionPolicy, bucketPolicy string) bool {
		creds, _, err := NewSTSHandlers(manager.GetSTSService(), iam).prepareSTSCredentials(context.Background(), role, "", "session", nil, sessionPolicy, nil)
		require.NoError(t, err)
		r, err := newTestRequest(http.MethodPost, "http://s3.seaweedfs.test/", 0, nil)
		require.NoError(t, err)
		r.Header.Set("X-Amz-Security-Token", creds.SessionToken)
		require.NoError(t, signRequestV4(r, creds.AccessKeyId, creds.SecretAccessKey))
		identity, errCode := iam.AuthenticateRequest(r)
		require.Equal(t, s3err.ErrNone, errCode)
		r = r.WithContext(s3_constants.SetIdentityNameInContext(s3_constants.SetIdentityInContext(r.Context(), identity), identity.Name))
		ctx := s3tables.NewManager().PolicyContext(r, "warehouse", "")
		ctx.IdentityPolicy = func(action, resource string, ctx *s3tables.PolicyContext) (bool, bool) {
			return server.EvaluateIAMPolicy(r, action, resource, ctx)
		}
		return s3tables.CheckPermissionWithContext(operation, identity.Name, "owner", bucketPolicy, bucket, ctx)
	}
	const allow = `{"Effect":"Allow","Principal":{"AWS":"` + role + `"},"Action":"s3tables:*","Resource":"*"}`
	const deny = `{"Effect":"Deny","Principal":{"AWS":"` + role + `"},"Action":"s3tables:DeleteTableBucket","Resource":"*"}`
	const onlyList = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3tables:ListNamespaces","Resource":"*"}]}`
	require.True(t, permitted("DeleteTableBucket", "", `{"Statement":[`+allow+`]}`))
	require.False(t, permitted("DeleteTableBucket", "", `{"Statement":[`+allow+`,`+deny+`]}`))
	require.True(t, permitted("ListNamespaces", onlyList, `{"Statement":[`+allow+`]}`))
	require.False(t, permitted("DeleteTableBucket", onlyList, `{"Statement":[`+allow+`]}`))
}

// Where only a stated Deny counts, a session policy that leaves the action out
// is none, and one that denies it is.
func TestStatedDenyOfASessionPolicy(t *testing.T) {
	manager := newTestSTSIntegrationManager(t)
	s3a := &S3ApiServer{iam: &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}}
	require.NoError(t, manager.CreateRole(context.Background(), "", "engineer", &integration.RoleDefinition{}))
	const getTable = `{"Effect":"Allow","Action":"s3tables:GetTable","Resource":"*"}`
	for name, tc := range map[string]struct {
		statements          string
		limited, statedDeny bool
	}{
		"left out": {getTable, true, false},
		"denied":   {getTable + `,{"Effect":"Deny","Action":"s3tables:GetTableData","Resource":"*"}`, true, true},
		"allowed":  {`{"Effect":"Allow","Action":"s3tables:*","Resource":"*"}`, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			creds, _, err := NewSTSHandlers(manager.GetSTSService(), s3a.iam).prepareSTSCredentials(context.Background(),
				"arn:aws:iam::"+defaultAccountID+":role/engineer", "", "job", nil, `{"Version":"2012-10-17","Statement":[`+tc.statements+`]}`, nil)
			require.NoError(t, err)
			r := httptest.NewRequest(http.MethodPost, "/", nil)
			r.Header.Set(s3_constants.SeaweedFSSessionTokenHeader, creds.SessionToken)
			identity, _, _ := s3a.iam.validateSTSSessionToken(r, creds.SessionToken, creds.AccessKeyId)
			require.NotNil(t, identity)
			r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), identity))
			for stated, want := range map[bool]bool{false: tc.limited, true: tc.statedDeny} {
				_, denied := s3a.EvaluateIAMPolicy(r, "s3tables:GetTableData", "arn:aws:s3tables:us-east-1:000000000000:bucket/b/table/ns/t", &s3tables.PolicyContext{StatedDenyOnly: stated})
				require.Equal(t, want, denied, "stated Deny only: %v", stated)
			}
		})
	}
}
