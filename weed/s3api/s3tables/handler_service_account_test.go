package s3tables

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type serviceAccountIdentity struct {
	Name               string
	Account            *testIdentityAccount
	Actions            []string
	PrincipalArn       string
	permissionBoundary []string
}

type allowAllAuthorizer struct{}

func (allowAllAuthorizer) IsActionAllowed(context.Context, *integration.ActionRequest) (bool, error) {
	return true, nil
}

func serveAs(t *testing.T, fs *s3tablestest.MemFiler, identity *serviceAccountIdentity, operation string, input interface{}) (int, string) {
	t.Helper()
	body, err := json.Marshal(input)
	require.NoError(t, err)
	m := NewManager()
	m.SetDefaultAllow(false)
	req, err := newManagerRequest(s3_constants.SetIdentityInContext(assignedCtx(), identity), operation, body, identity.Name)
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	m.handler.HandleRequest(recorder, req, NewManagerClient(fs.Client))
	return recorder.Code, recorder.Body.String()
}

func TestServiceAccountBoundaryOnEveryOperation(t *testing.T) {
	arn := mustBucketARN(t)
	tableARN := arn + "/table/ns/t"
	ns := []string{"ns"}
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:GetTable","Resource":"*"}]}`
	operations := []struct {
		name    string
		request interface{}
		needs   []string
	}{
		{"CreateTableBucket", &CreateTableBucketRequest{Name: "fresh"}, nil},
		{"GetTableBucket", &GetTableBucketRequest{TableBucketARN: arn}, nil},
		{"ListTableBuckets", &ListTableBucketsRequest{}, []string{"GetTableBucket"}},
		{"DeleteTableBucket", &DeleteTableBucketRequest{TableBucketARN: arn}, nil},
		{"PutTableBucketPolicy", &PutTableBucketPolicyRequest{TableBucketARN: arn, ResourcePolicy: policy}, nil},
		{"GetTableBucketPolicy", &GetTableBucketPolicyRequest{TableBucketARN: arn}, nil},
		{"DeleteTableBucketPolicy", &DeleteTableBucketPolicyRequest{TableBucketARN: arn}, nil},
		{"CreateNamespace", &CreateNamespaceRequest{TableBucketARN: arn, Namespace: []string{"fresh"}}, nil},
		{"GetNamespace", &GetNamespaceRequest{TableBucketARN: arn, Namespace: ns}, nil},
		{"UpdateNamespace", &UpdateNamespaceRequest{TableBucketARN: arn, Namespace: ns, Properties: map[string]string{"k": "v"}}, nil},
		{"ListNamespaces", &ListNamespacesRequest{TableBucketARN: arn}, nil},
		{"DeleteNamespace", &DeleteNamespaceRequest{TableBucketARN: arn, Namespace: ns}, nil},
		{"CreateTable", &CreateTableRequest{TableBucketARN: arn, Namespace: ns, Name: "fresh", Format: "ICEBERG"}, nil},
		{"GetTable", &GetTableRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, nil},
		{"GetTableMetadataLocation", &GetTableRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, nil},
		{"ListTables", &ListTablesRequest{TableBucketARN: arn}, nil},
		{"ListTables", &ListTablesRequest{TableBucketARN: arn, Namespace: ns}, nil},
		{"UpdateTable", &UpdateTableRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, nil},
		{"DeleteTable", &DeleteTableRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, nil},
		{"RenameTable", &RenameTableRequest{TableBucketARN: arn, SourceNamespace: ns, SourceName: "t", DestNamespace: ns, DestName: "t2"}, []string{"RenameTable", "CreateTable"}},
		{"PutTablePolicy", &PutTablePolicyRequest{TableBucketARN: arn, Namespace: ns, Name: "t", ResourcePolicy: policy}, nil},
		{"GetTablePolicy", &GetTablePolicyRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, nil},
		{"DeleteTablePolicy", &DeleteTablePolicyRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, nil},
		{"CreateView", &CreateViewRequest{TableBucketARN: arn, Namespace: ns, Name: "fresh"}, nil},
		{"ListViews", &ListViewsRequest{TableBucketARN: arn, Namespace: ns}, nil},
		{"GetTableBucketMaintenanceConfiguration", &GetTableBucketMaintenanceConfigurationRequest{TableBucketARN: arn}, nil},
		{"GetTableMaintenanceConfiguration", &GetTableMaintenanceConfigurationRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, nil},
		{"GetTableMaintenanceJobStatus", &GetTableMaintenanceJobStatusRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, nil},
		{"TagResource", &TagResourceRequest{ResourceARN: tableARN, Tags: map[string]string{"k": "v"}}, nil},
		{"ListTagsForResource", &ListTagsForResourceRequest{ResourceARN: tableARN}, nil},
		{"UntagResource", &UntagResourceRequest{ResourceARN: tableARN, TagKeys: []string{"k"}}, nil},
	}
	parents := []serviceAccountIdentity{
		{Name: "root", Account: &testIdentityAccount{Id: s3_constants.AccountAdminId}, Actions: []string{"Admin"}},
		{Name: "owner", Account: &testIdentityAccount{Id: DefaultAccountID}, Actions: []string{"Read", "Write"}},
	}
	outsider := &serviceAccountIdentity{Name: "outsider", Account: &testIdentityAccount{Id: "outsider"}, Actions: []string{"Read"},
		permissionBoundary: []string{"Read:public-bucket"}}

	for _, parent := range parents {
		for _, op := range operations {
			t.Run(parent.Name+"/"+op.name, func(t *testing.T) {
				serve := func(identity *serviceAccountIdentity) (int, string) {
					fs, m := startRenameManager(t)
					switch op.name {
					case "GetTableBucketPolicy":
						require.NoError(t, m.Execute(assignedCtx(), NewManagerClient(fs.Client), "PutTableBucketPolicy", &PutTableBucketPolicyRequest{TableBucketARN: arn, ResourcePolicy: policy}, nil, ""))
					case "GetTablePolicy":
						require.NoError(t, m.Execute(assignedCtx(), NewManagerClient(fs.Client), "PutTablePolicy", &PutTablePolicyRequest{TableBucketARN: arn, Namespace: ns, Name: "t", ResourcePolicy: policy}, nil, ""))
					}
					return serveAs(t, fs, identity, op.name, op.request)
				}
				parentCode, parentBody := serve(&parent)
				wantCode, wantBody := serve(outsider)
				require.NotEqual(t, wantBody, parentBody, "the parent must be allowed what an outsider is not")

				key := parent
				key.permissionBoundary = outsider.permissionBoundary
				gotCode, gotBody := serve(&key)
				assert.Equal(t, wantCode, gotCode)
				assert.Equal(t, strings.ReplaceAll(wantBody, outsider.Account.Id, parent.Account.Id), gotBody)

				needs := op.needs
				if needs == nil {
					needs = []string{op.name}
				}
				for _, scope := range []string{"", ":*"} {
					key.permissionBoundary = nil
					for _, action := range needs {
						key.permissionBoundary = append(key.permissionBoundary, "s3tables:"+action+scope)
					}
					gotCode, gotBody = serve(&key)
					assert.Equal(t, parentCode, gotCode, "%v: %s", key.permissionBoundary, gotBody)
				}
			})
		}
	}
}

func TestServiceAccountBoundaryIsNotAdmin(t *testing.T) {
	admin := &testIdentityAccount{Id: s3_constants.AccountAdminId}
	arn := mustBucketARN(t)

	t.Run("a bucket policy Deny applies", func(t *testing.T) {
		fs, m := startRenameManager(t)
		require.NoError(t, m.Execute(assignedCtx(), NewManagerClient(fs.Client), "PutTableBucketPolicy", &PutTableBucketPolicyRequest{TableBucketARN: arn,
			ResourcePolicy: `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:ListNamespaces","Resource":"*"}]}`}, nil, ""))
		request := &ListNamespacesRequest{TableBucketARN: arn}
		for _, tc := range []struct {
			boundary []string
			allowed  bool
		}{{nil, true}, {[]string{"Admin"}, true}, {[]string{"s3tables:ListNamespaces"}, false}, {[]string{"s3tables:*"}, false}} {
			code, body := serveAs(t, fs, &serviceAccountIdentity{Name: "root", Account: admin, Actions: []string{"Admin"}, permissionBoundary: tc.boundary}, "ListNamespaces", request)
			assert.Equal(t, tc.allowed, code == http.StatusOK, "%v: %d %s", tc.boundary, code, body)
		}
	})

	t.Run("an ownerless bucket is not repaired", func(t *testing.T) {
		for _, tc := range []struct {
			boundary []string
			want     int
		}{{[]string{"s3tables:*"}, http.StatusForbidden}, {[]string{"Admin"}, http.StatusOK}} {
			fs := s3tablestest.Start(t)
			fs.Put(TablesPath, renameTestBucket, map[string][]byte{ExtendedKeyTableBucket: []byte("true")})
			code, body := serveAs(t, fs, &serviceAccountIdentity{Name: "root", Account: admin, Actions: []string{"Admin"}, permissionBoundary: tc.boundary},
				"CreateNamespace", &CreateNamespaceRequest{TableBucketARN: arn, Namespace: []string{"ns"}})
			assert.Equal(t, tc.want, code, "%v: %s", tc.boundary, body)
		}
	})
}

func TestServiceAccountBoundaryCapsIAMGrants(t *testing.T) {
	fs, _ := startRenameManager(t)
	client := NewManagerClient(fs.Client)
	h := NewManager().handler
	h.SetDefaultAllow(false)
	h.SetIAMAuthorizer(allowAllAuthorizer{}, nil)
	arn := mustBucketARN(t)

	for _, tc := range []struct {
		boundary []string
		allowed  bool
	}{
		{nil, true},
		{[]string{"Read"}, false},
		{[]string{"s3tables:CreateTableBucket", "s3tables:PutTableData"}, true},
		{[]string{"s3tables:CreateTableBucket:fresh", "s3tables:PutTableData:" + renameTestBucket}, true},
		{[]string{"s3tables:CreateTableBucket:other", "s3tables:PutTableData:other"}, false},
	} {
		identity := &serviceAccountIdentity{Name: "granted", Account: &testIdentityAccount{Id: "granted"},
			PrincipalArn: "arn:aws:iam::000000000000:user/granted", permissionBoundary: tc.boundary}
		ctx := s3_constants.SetIdentityInContext(assignedCtx(), identity)

		req, err := newManagerRequest(ctx, "CreateTableBucket", []byte(`{"name":"fresh"}`), identity.Name)
		require.NoError(t, err)
		recorder := httptest.NewRecorder()
		h.HandleRequest(recorder, req, client)
		assert.Equal(t, tc.allowed, recorder.Code != http.StatusForbidden, "%v: %s", tc.boundary, recorder.Body.String())

		for name, want := range map[string]error{"t": nil, "missing": filer_pb.ErrNotFound} {
			_, err = h.AuthorizeTableActions(req, client, arn+"/table/ns/"+name, []string{"s3tables:PutTableData"})
			if tc.allowed {
				assert.ErrorIs(t, err, want, "%v %s", tc.boundary, name)
			} else {
				var denied *AuthError
				assert.ErrorAs(t, err, &denied, "%v %s", tc.boundary, name)
			}
		}
	}
}
