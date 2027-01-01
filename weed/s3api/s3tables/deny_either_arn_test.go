package s3tables

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runWithBucketPolicy runs operation as "reader" on a bucket with a table t, a
// view v and the given bucket policy, and returns the HTTP status.
func runWithBucketPolicy(t *testing.T, policy, operation string, request interface{}) (int, *s3tablestest.MemFiler) {
	t.Helper()
	fs, m := startRenameManager(t)
	m.SetTrusted(false)
	m.SetDefaultAllow(false)
	seedView(t, fs, "v")
	otherMeta, _ := json.Marshal(namespaceMetadata{Namespace: []string{"other"}, OwnerAccountID: DefaultAccountID})
	fs.Put(GetTableBucketPath(renameTestBucket), "other", map[string][]byte{ExtendedKeyMetadata: otherMeta})
	table := fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t")
	require.NotNil(t, table)
	table.Extended[ExtendedKeyPolicy] = []byte(`{"Statement":[]}`)
	fs.Get(TablesPath, renameTestBucket).Extended[ExtendedKeyPolicy] = []byte(policy)
	return runRequestAs(t, m, fs, operation, request, []string{"Read"}).status, fs
}

func assertRefused(t *testing.T, status int, message string) {
	t.Helper()
	assert.Contains(t, []int{403, 404}, status, message)
}

func policyStatement(effect, resource string) string {
	return fmt.Sprintf(`{"Effect":%q,"Principal":"reader","Action":"s3tables:*","Resource":%q}`, effect, resource)
}

// A bucket policy Deny on the ARN of a table or view holds for the operations
// on it and for the creates and renames that would add it.
func TestBucketPolicyDenyOnEntryARN(t *testing.T) {
	bucketARN := mustBucketARN(t)
	ns := []string{"ns"}
	rename := func(source, destNamespace, dest string) *RenameTableRequest {
		return &RenameTableRequest{TableBucketARN: bucketARN, SourceNamespace: ns, SourceName: source, DestNamespace: []string{destNamespace}, DestName: dest}
	}
	for _, tc := range []struct {
		name, operation, entry string
		request                interface{}
	}{
		{"get table", "GetTable", "table/ns/t", &GetTableRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "t"}},
		{"get table metadata location", "GetTableMetadataLocation", "table/ns/t", &GetTableRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "t"}},
		{"update table", "UpdateTable", "table/ns/t", &UpdateTableRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "t"}},
		{"delete table", "DeleteTable", "table/ns/t", &DeleteTableRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "t"}},
		{"rename table", "RenameTable", "table/ns/t", rename("t", "ns", "x")},
		{"rename table into", "RenameTable", "table/other/x", rename("t", "other", "x")},
		{"create table", "CreateTable", "table/ns/x", &CreateTableRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "x", Format: FormatIceberg}},
		{"create existing table", "CreateTable", "table/ns/t", &CreateTableRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "t", Format: FormatIceberg}},
		{"register table", "RegisterTable", "table/ns/x", &RegisterTableRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "x", MetadataLocation: "s3://" + renameTestBucket + "/ns/x/metadata/v1.metadata.json"}},
		{"get view", "GetView", "view/ns/v", &GetViewRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "v"}},
		{"update view", "UpdateView", "view/ns/v", &UpdateViewRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "v"}},
		{"delete view", "DeleteView", "view/ns/v", &DeleteViewRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "v"}},
		{"rename view", "RenameView", "view/ns/v", rename("v", "ns", "x")},
		{"rename view into", "RenameView", "view/other/x", rename("v", "other", "x")},
		{"create view", "CreateView", "view/ns/x", &CreateViewRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "x"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := func(denied string) int {
				status, _ := runWithBucketPolicy(t, fmt.Sprintf(`{"Statement":[%s,%s]}`,
					policyStatement("Allow", bucketARN), policyStatement("Deny", bucketARN+"/"+denied)), tc.operation, tc.request)
				return status
			}
			assert.Equal(t, 200, run("*/unrelated/*"), "a Deny on other entries")
			assertRefused(t, run(tc.entry), "a Deny on the entry")
			assertRefused(t, run(tc.entry[:len(tc.entry)-1]+"*"), "a Deny on a pattern")
		})
	}
}

// A bucket policy Deny on the bucket ARN holds for the policy, tags and
// maintenance of the tables in it, as it does for GetTable.
func TestBucketPolicyDenyOnBucketARNCoversTableSettings(t *testing.T) {
	bucketARN := mustBucketARN(t)
	tableARN := bucketARN + "/table/ns/t"
	ns := []string{"ns"}
	for _, tc := range []struct {
		operation string
		request   interface{}
	}{
		{"PutTablePolicy", &PutTablePolicyRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "t", ResourcePolicy: `{"Statement":[]}`}},
		{"GetTablePolicy", &GetTablePolicyRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "t"}},
		{"DeleteTablePolicy", &DeleteTablePolicyRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "t"}},
		{"TagResource", &TagResourceRequest{ResourceARN: tableARN, Tags: map[string]string{"k": "v"}}},
		{"ListTagsForResource", &ListTagsForResourceRequest{ResourceARN: tableARN}},
		{"UntagResource", &UntagResourceRequest{ResourceARN: tableARN, TagKeys: []string{"k"}}},
		{"PutTableMaintenanceConfiguration", &PutTableMaintenanceConfigurationRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "t",
			Type: MaintenanceTypeIcebergCompaction, Value: &MaintenanceConfigurationValue{Status: MaintenanceStatusEnabled}}},
		{"GetTableMaintenanceConfiguration", &GetTableMaintenanceConfigurationRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "t"}},
		{"GetTableMaintenanceJobStatus", &GetTableMaintenanceJobStatusRequest{TableBucketARN: bucketARN, Namespace: ns, Name: "t"}},
	} {
		t.Run(tc.operation, func(t *testing.T) {
			run := func(statements string) int {
				status, _ := runWithBucketPolicy(t, `{"Statement":[`+statements+`]}`, tc.operation, tc.request)
				return status
			}
			allow := policyStatement("Allow", bucketARN+"/table/*")
			assert.Less(t, run(allow+","+policyStatement("Deny", bucketARN+"-2")), 300, "a Deny on another bucket")
			assertRefused(t, run(allow+","+policyStatement("Deny", bucketARN)), "a Deny on the bucket")
			assertRefused(t, run(policyStatement("Allow", bucketARN)), "an Allow on the bucket alone grants nothing here")
		})
	}
}

// Only a Deny is looked up by both ARNs: an Allow on the table ARN in the
// bucket policy grants as little as before.
func TestBucketPolicyAllowOnTableARNAlone(t *testing.T) {
	bucketARN := mustBucketARN(t)
	policy := fmt.Sprintf(`{"Statement":[%s]}`, policyStatement("Allow", bucketARN+"/table/*"))

	status, _ := runWithBucketPolicy(t, policy, "GetTable", &GetTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "t"})
	assertRefused(t, status, "")
	status, fs := runWithBucketPolicy(t, policy, "DeleteTable", &DeleteTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "t"})
	assertRefused(t, status, "")
	assert.NotNil(t, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t").Extended[ExtendedKeyMetadata])
	status, _ = runWithBucketPolicy(t, policy, "CreateTable", &CreateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "x", Format: FormatIceberg})
	assertRefused(t, status, "")
}

// A Deny on the bucket ARN of a bucket whose record names no owner applies,
// since the ARN to compare it with cannot be built.
func TestBucketPolicyDenyWithUnknownBucketOwner(t *testing.T) {
	for _, metadata := range []string{"", "{}", "not json"} {
		fs, m := startRenameManager(t)
		m.SetTrusted(false)
		m.SetDefaultAllow(false)
		bucketARN := mustBucketARN(t)
		bucket := fs.Get(TablesPath, renameTestBucket)
		bucket.Extended[ExtendedKeyMetadata] = []byte(metadata)
		bucket.Extended[ExtendedKeyPolicy] = []byte(fmt.Sprintf(`{"Statement":[%s,%s]}`,
			policyStatement("Allow", bucketARN+"/table/*"), policyStatement("Deny", bucketARN)))

		got := runRequestAs(t, m, fs, "TagResource", &TagResourceRequest{
			ResourceARN: bucketARN + "/table/ns/t", Tags: map[string]string{"k": "v"},
		}, []string{"Read"})
		assertRefused(t, got.status, "bucket metadata "+metadata)
	}
}

// A Deny on the new entry refuses the bucket owner as well, from the bucket
// policy or from the caller's IAM policies. The admin is exempt from the former.
func TestCheckCreatePermissionDenies(t *testing.T) {
	bucketARN := mustBucketARN(t)
	entryARN := bucketARN + "/table/ns/x"
	deny := `{"Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:CreateTable","Resource":"` + bucketARN + `/table/ns/*"}]}`
	check := func(principal, bucketPolicy string, ctx *PolicyContext) bool {
		return checkCreatePermission("CreateTable", principal, "owner", "", entryARN, nil, "owner", bucketPolicy, bucketARN, ctx)
	}
	iamDeny := &PolicyContext{IdentityPolicy: func(_, resource string, _ *PolicyContext) (bool, bool) {
		return false, resource == entryARN
	}}

	assert.True(t, check("owner", "", &PolicyContext{}))
	assert.False(t, check("owner", deny, &PolicyContext{}))
	assert.False(t, check("owner", "", iamDeny))
	assert.True(t, check("admin", deny, &PolicyContext{}))
	assert.False(t, check("admin", "", iamDeny))
}

// A Deny on the new name of a rename reads the tags that the entry keeps, and
// one on a name that is being created the tags of the bucket and the request.
func TestBucketPolicyDenyOnNewEntryReadsItsTags(t *testing.T) {
	bucketARN := mustBucketARN(t)
	ns := []string{"ns"}
	rename := func(source string) *RenameTableRequest {
		return &RenameTableRequest{TableBucketARN: bucketARN, SourceNamespace: ns, SourceName: source, DestNamespace: []string{"other"}, DestName: "x"}
	}
	protected := map[string]string{"protected": "true"}
	create := &CreateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"other"}, Name: "x", Format: FormatIceberg, Tags: protected}
	for _, tc := range []struct {
		name, operation, action, denied, condition string
		request                                    interface{}
		bucketTags, entryTags                      map[string]string
		refused                                    bool
	}{
		{"tagged table", "RenameTable", "CreateTable", "table", "aws:ResourceTag", rename("t"), nil, protected, true},
		{"table in a tagged bucket", "RenameTable", "CreateTable", "table", "aws:ResourceTag", rename("t"), protected, nil, false},
		{"tagged view", "RenameView", "CreateView", "view", "aws:ResourceTag", rename("v"), nil, protected, true},
		{"view in a tagged bucket", "RenameView", "CreateView", "view", "aws:ResourceTag", rename("v"), protected, nil, false},
		{"create in a tagged bucket", "CreateTable", "CreateTable", "table", "aws:ResourceTag", create, protected, nil, true},
		{"create with the tag requested", "CreateTable", "CreateTable", "table", "aws:RequestTag", create, nil, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startRenameManager(t)
			m.SetTrusted(false)
			m.SetDefaultAllow(false)
			seedView(t, fs, "v")
			otherMeta, _ := json.Marshal(namespaceMetadata{Namespace: []string{"other"}, OwnerAccountID: DefaultAccountID})
			fs.Put(GetTableBucketPath(renameTestBucket), "other", map[string][]byte{ExtendedKeyMetadata: otherMeta})
			setTags := func(dir, name string, tags map[string]string) {
				if data, _ := json.Marshal(tags); tags != nil {
					fs.Get(dir, name).Extended[ExtendedKeyTags] = data
				}
			}
			setTags(TablesPath, renameTestBucket, tc.bucketTags)
			setTags(GetNamespacePath(renameTestBucket, "ns"), "t", tc.entryTags)
			setTags(GetNamespacePath(renameTestBucket, "ns"), "v", tc.entryTags)
			fs.Get(TablesPath, renameTestBucket).Extended[ExtendedKeyPolicy] = []byte(fmt.Sprintf(
				`{"Statement":[%s,{"Effect":"Deny","Principal":"*","Action":"s3tables:%s","Resource":%q,"Condition":{"StringEquals":{"%s/protected":"true"}}}]}`,
				policyStatement("Allow", bucketARN), tc.action, bucketARN+"/"+tc.denied+"/other/*", tc.condition))

			status := runRequestAs(t, m, fs, tc.operation, tc.request, []string{"Read"}).status
			if tc.refused {
				assertRefused(t, status, "")
			} else {
				assert.Equal(t, 200, status)
			}
		})
	}
}
