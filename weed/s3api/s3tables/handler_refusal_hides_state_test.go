package s3tables

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// callbackErrors records what the callbacks returned, other than not found. The
// gateway's client takes such an error for a failure of the filer when no
// lookup found anything.
type callbackErrors struct {
	FilerClient
	errs []error
}

func (c *callbackErrors) WithFilerClient(streamingMode bool, fn func(client filer_pb.SeaweedFilerClient) error) error {
	err := c.FilerClient.WithFilerClient(streamingMode, fn)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		c.errs = append(c.errs, err)
	}
	return err
}

// A refused caller gets the same status and body whether the names in its
// request are unused, a plain bucket, or catalog entries in any condition.
func TestRefusalIsTheSameInEveryState(t *testing.T) {
	const policy = `{"Statement":[{"Effect":"Allow","Principal":"someone","Action":"s3tables:*","Resource":"*"}]}`
	arn, ns := mustBucketARN(t), []string{"ns"}
	tableARN := arn + "/table/ns/t"
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	edit := func(fs *s3tablestest.MemFiler, dir, name, key string, value []byte) {
		ext := fs.Get(dir, name).Extended
		ext[key] = value
		fs.Put(dir, name, ext)
	}
	catalog := func(t *testing.T) *s3tablestest.MemFiler {
		fs, m := startRenameManager(t)
		requireOK(t, m, fs, "CreateView", createViewRequest(t, "v"))
		return fs
	}
	lance, err := json.Marshal(tableBucketMetadata{Name: renameTestBucket, OwnerAccountID: DefaultAccountID, Format: FormatLance})
	require.NoError(t, err)

	absent := s3tablestest.Start(t)
	plain := s3tablestest.Start(t)
	plain.Put(TablesPath, renameTestBucket, nil)
	empty, _ := startEmptyBucket(t)
	policies := catalog(t)
	edit(policies, TablesPath, renameTestBucket, ExtendedKeyPolicy, []byte(policy))
	edit(policies, nsPath, "t", ExtendedKeyPolicy, []byte(policy))
	edit(policies, nsPath, "v", ExtendedKeyPolicy, []byte(policy))
	otherFormat := catalog(t)
	edit(otherFormat, TablesPath, renameTestBucket, ExtendedKeyMetadata, lance)
	states := map[string]*s3tablestest.MemFiler{"plain bucket": plain, "empty bucket": empty,
		"catalog": catalog(t), "policies": policies, "lance bucket": otherFormat}

	m := NewManager()
	m.SetTrusted(false)
	m.SetDefaultAllow(false)
	m.SetSharedPrincipalChecker(func(principal, name string) bool { return true })
	callers := map[string]*testIdentity{
		"anonymous": {Name: "anonymous", Account: &testIdentityAccount{Id: s3_constants.AccountAnonymousId}, Actions: []string{"Read:public"}},
		// in the owner's account, but not the identity the bucket belongs to
		"account member": {Name: "member", Account: &testIdentityAccount{Id: DefaultAccountID}, Actions: []string{"Read:public"}},
	}
	enabled := &MaintenanceConfigurationValue{Status: MaintenanceStatusEnabled}
	for _, tc := range []struct {
		name, operation string
		request         interface{}
		want            int
	}{
		{"DeleteTableBucket", "DeleteTableBucket", &DeleteTableBucketRequest{TableBucketARN: arn}, http.StatusNotFound},
		{"PutTableBucketPolicy", "PutTableBucketPolicy", &PutTableBucketPolicyRequest{TableBucketARN: arn, ResourcePolicy: policy}, http.StatusNotFound},
		{"GetTableBucketPolicy", "GetTableBucketPolicy", &GetTableBucketPolicyRequest{TableBucketARN: arn}, http.StatusNotFound},
		{"DeleteTableBucketPolicy", "DeleteTableBucketPolicy", &DeleteTableBucketPolicyRequest{TableBucketARN: arn}, http.StatusNotFound},
		{"PutTableBucketMaintenanceConfiguration", "PutTableBucketMaintenanceConfiguration", &PutTableBucketMaintenanceConfigurationRequest{TableBucketARN: arn,
			Type: MaintenanceTypeIcebergUnreferencedFileRemoval, Value: enabled}, http.StatusNotFound},
		{"GetTableBucketMaintenanceConfiguration", "GetTableBucketMaintenanceConfiguration", &GetTableBucketMaintenanceConfigurationRequest{TableBucketARN: arn}, http.StatusNotFound},
		{"TagResource bucket", "TagResource", &TagResourceRequest{ResourceARN: arn, Tags: map[string]string{"k": "v"}}, http.StatusForbidden},
		{"ListTagsForResource bucket", "ListTagsForResource", &ListTagsForResourceRequest{ResourceARN: arn}, http.StatusForbidden},
		{"UntagResource bucket", "UntagResource", &UntagResourceRequest{ResourceARN: arn, TagKeys: []string{"k"}}, http.StatusForbidden},
		{"TagResource table", "TagResource", &TagResourceRequest{ResourceARN: tableARN, Tags: map[string]string{"k": "v"}}, http.StatusForbidden},
		{"ListTagsForResource table", "ListTagsForResource", &ListTagsForResourceRequest{ResourceARN: tableARN}, http.StatusForbidden},
		{"UntagResource table", "UntagResource", &UntagResourceRequest{ResourceARN: tableARN, TagKeys: []string{"k"}}, http.StatusForbidden},
		{"PutTablePolicy", "PutTablePolicy", &PutTablePolicyRequest{TableBucketARN: arn, Namespace: ns, Name: "t", ResourcePolicy: policy}, http.StatusNotFound},
		{"GetTablePolicy", "GetTablePolicy", &GetTablePolicyRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, http.StatusNotFound},
		{"DeleteTablePolicy", "DeleteTablePolicy", &DeleteTablePolicyRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, http.StatusNotFound},
		{"PutTableMaintenanceConfiguration", "PutTableMaintenanceConfiguration", &PutTableMaintenanceConfigurationRequest{TableBucketARN: arn, Namespace: ns, Name: "t",
			Type: MaintenanceTypeIcebergCompaction, Value: enabled}, http.StatusNotFound},
		{"GetTableMaintenanceConfiguration", "GetTableMaintenanceConfiguration", &GetTableMaintenanceConfigurationRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, http.StatusNotFound},
		{"GetTableMaintenanceJobStatus", "GetTableMaintenanceJobStatus", &GetTableMaintenanceJobStatusRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, http.StatusNotFound},
		{"CreateView", "CreateView", createViewRequest(t, "v2"), http.StatusForbidden},
		{"UpdateView", "UpdateView", &UpdateViewRequest{TableBucketARN: arn, Namespace: ns, Name: "v", VersionToken: "wrong",
			MetadataLocation: "s3://" + renameTestBucket + "/ns/v/metadata/v2.metadata.json"}, http.StatusNotFound},
		{"DeleteView", "DeleteView", deleteViewRequest(t, "v", "wrong"), http.StatusNotFound},
		{"ListTables", "ListTables", &ListTablesRequest{TableBucketARN: arn}, http.StatusForbidden},
		{"ListTables namespace", "ListTables", &ListTablesRequest{TableBucketARN: arn, Namespace: ns}, http.StatusForbidden},
		{"ListViews", "ListViews", &ListViewsRequest{TableBucketARN: arn, Namespace: ns}, http.StatusForbidden},
	} {
		for caller, identity := range callers {
			t.Run(tc.name+" by "+caller, func(t *testing.T) {
				answer := func(client FilerClient) (int, string) {
					body, err := json.Marshal(tc.request)
					require.NoError(t, err)
					req, err := newManagerRequest(s3_constants.SetIdentityInContext(assignedCtx(), identity), tc.operation, body, identity.Name)
					require.NoError(t, err)
					recorder := httptest.NewRecorder()
					m.handler.HandleRequest(recorder, req, client)
					return recorder.Code, recorder.Body.String()
				}
				missing := &callbackErrors{FilerClient: NewManagerClient(absent.Client)}
				wantCode, wantBody := answer(missing)
				assert.Equal(t, tc.want, wantCode, wantBody)
				assert.Empty(t, missing.errs, "a refusal is no failure of the filer")
				for state, fs := range states {
					code, body := answer(NewManagerClient(fs.Client))
					assert.Equal(t, wantCode, code, state)
					assert.Equal(t, wantBody, body, state)
				}
			})
		}
	}
}

// A caller granted the operation is told what is missing, and one that may only
// read the target that it was refused.
func TestPermittedCallersLearnTheState(t *testing.T) {
	arn, ns := mustBucketARN(t), []string{"ns"}
	absentARN, err := BuildBucketARN(DefaultRegion, DefaultAccountID, "absentbkt")
	require.NoError(t, err)
	fs, m := startRenameManager(t)
	requireOK(t, m, fs, "CreateView", createViewRequest(t, "v"))
	m.SetTrusted(false)
	m.SetDefaultAllow(false)

	for _, tc := range []struct {
		operation, granted string
		request            interface{}
		want               string
	}{
		{"GetTableBucketPolicy", "GetTableBucketPolicy", &GetTableBucketPolicyRequest{TableBucketARN: absentARN}, ErrCodeNoSuchBucket},
		{"GetTableBucketPolicy", "GetTableBucketPolicy", &GetTableBucketPolicyRequest{TableBucketARN: arn}, ErrCodeNoSuchPolicy},
		{"GetTableBucketPolicy", "GetTableBucket", &GetTableBucketPolicyRequest{TableBucketARN: arn}, ErrCodeAccessDenied},
		{"DeleteTableBucketPolicy", "GetTableBucket", &DeleteTableBucketPolicyRequest{TableBucketARN: arn}, ErrCodeAccessDenied},
		{"GetTableBucketMaintenanceConfiguration", "GetTableBucket", &GetTableBucketMaintenanceConfigurationRequest{TableBucketARN: arn}, ErrCodeAccessDenied},
		{"GetTablePolicy", "GetTablePolicy", &GetTablePolicyRequest{TableBucketARN: arn, Namespace: ns, Name: "ghost"}, ErrCodeNoSuchTable},
		{"GetTablePolicy", "GetTablePolicy", &GetTablePolicyRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, ErrCodeNoSuchPolicy},
		{"GetTablePolicy", "GetTable", &GetTablePolicyRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, ErrCodeAccessDenied},
		{"GetTableMaintenanceConfiguration", "GetTable", &GetTableMaintenanceConfigurationRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}, ErrCodeAccessDenied},
		{"CreateView", "CreateView", &CreateViewRequest{TableBucketARN: arn, Namespace: []string{"ghost"}, Name: "v"}, ErrCodeNoSuchNamespace},
		{"CreateView", "CreateView", &CreateViewRequest{TableBucketARN: absentARN, Namespace: ns, Name: "v"}, ErrCodeNoSuchNamespace},
		{"DeleteView", "GetView", deleteViewRequest(t, "v", ""), ErrCodeAccessDenied},
		{"DeleteView", "DeleteView", deleteViewRequest(t, "v", "wrong"), ErrCodeConflict},
	} {
		got := runRequestAs(t, m, fs, tc.operation, tc.request, []string{"s3tables:" + tc.granted})
		assert.Equal(t, tc.want, got.body.Type, "%s as %s", tc.operation, tc.granted)
	}
}
