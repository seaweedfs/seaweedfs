package s3tables

import (
	"context"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const sharedAccountID = "team1"

// runAs returns a function that runs an operation as the named identity of
// sharedAccountID.
func runAs(t *testing.T) (*s3tablestest.MemFiler, *Manager, func(name, op string, req, resp interface{}, actions ...string) error) {
	t.Helper()
	fs := s3tablestest.Start(t)
	m := NewManager()
	return fs, m, func(name, op string, req, resp interface{}, actions ...string) error {
		identity := &testIdentity{Name: name, Account: &testIdentityAccount{Id: sharedAccountID}, Actions: append(actions, "Read:public")}
		return m.Execute(s3_constants.SetIdentityInContext(context.Background(), identity), NewManagerClient(fs.Client), op, req, resp, name)
	}
}

// Every operation on a table bucket and on what it holds needs a grant from a
// member of the account that did not create the bucket.
func TestAccountMemberNeedsGrant(t *testing.T) {
	for _, tc := range []struct {
		allowed string
		actions []string
	}{
		{allowed: "creator"},
		{allowed: "granted", actions: []string{"s3tables:*:lake"}},
	} {
		t.Run(tc.allowed, func(t *testing.T) {
			_, _, run := runAs(t)
			var created CreateTableBucketResponse
			require.NoError(t, run("creator", "CreateTableBucket", &CreateTableBucketRequest{Name: "lake"}, &created, "s3tables:CreateTableBucket"))
			bucketARN, err := BuildBucketARN(DefaultRegion, sharedAccountID, "lake")
			require.NoError(t, err)
			assert.Equal(t, bucketARN, created.ARN, "the account is still what the ARN names")
			tableARN, err := BuildTableARN(DefaultRegion, sharedAccountID, "lake", "ns", "t")
			require.NoError(t, err)

			var listed ListTableBucketsResponse
			require.NoError(t, run("member", "ListTableBuckets", &ListTableBucketsRequest{}, &listed))
			assert.Empty(t, listed.TableBuckets)
			require.NoError(t, run(tc.allowed, "ListTableBuckets", &ListTableBucketsRequest{}, &listed, tc.actions...))
			assert.Len(t, listed.TableBuckets, 1)

			type args map[string]interface{}
			ns := []string{"ns"}
			policy := `{"Statement":[{"Effect":"Allow","Principal":"someone","Action":"s3tables:GetTable","Resource":"*"}]}`
			enabled := &MaintenanceConfigurationValue{Status: MaintenanceStatusEnabled}
			for _, step := range []struct {
				op  string
				req args
			}{
				{"GetTableBucket", args{}},
				{"PutTableBucketPolicy", args{"resourcePolicy": policy}},
				{"GetTableBucketPolicy", args{}},
				{"DeleteTableBucketPolicy", args{}},
				{"DeleteTableBucketPolicy", args{}},
				{"PutTableBucketMaintenanceConfiguration", args{"type": MaintenanceTypeIcebergUnreferencedFileRemoval, "value": enabled}},
				{"GetTableBucketMaintenanceConfiguration", args{}},
				{"TagResource", args{"resourceArn": bucketARN, "tags": map[string]string{"k": "v"}}},
				{"ListTagsForResource", args{"resourceArn": bucketARN}},
				{"UntagResource", args{"resourceArn": bucketARN, "tagKeys": []string{"k"}}},
				{"CreateNamespace", args{"namespace": ns}},
				{"GetNamespace", args{"namespace": ns}},
				{"UpdateNamespace", args{"namespace": ns, "properties": map[string]string{"k": "v"}}},
				{"ListNamespaces", args{}},
				{"CreateTable", args{"namespace": ns, "name": "t", "format": FormatIceberg}},
				{"GetTable", args{"namespace": ns, "name": "t"}},
				{"GetTableMetadataLocation", args{"namespace": ns, "name": "t"}},
				{"ListTables", args{}},
				{"ListTables", args{"namespace": ns}},
				{"UpdateTable", args{"namespace": ns, "name": "t"}},
				{"PutTablePolicy", args{"namespace": ns, "name": "t", "resourcePolicy": policy}},
				{"GetTablePolicy", args{"namespace": ns, "name": "t"}},
				{"DeleteTablePolicy", args{"namespace": ns, "name": "t"}},
				{"PutTableMaintenanceConfiguration", args{"namespace": ns, "name": "t", "type": MaintenanceTypeIcebergCompaction, "value": enabled}},
				{"GetTableMaintenanceConfiguration", args{"namespace": ns, "name": "t"}},
				{"GetTableMaintenanceJobStatus", args{"namespace": ns, "name": "t"}},
				{"TagResource", args{"resourceArn": tableARN, "tags": map[string]string{"k": "v"}}},
				{"ListTagsForResource", args{"resourceArn": tableARN}},
				{"UntagResource", args{"resourceArn": tableARN, "tagKeys": []string{"k"}}},
				{"RegisterTable", args{"namespace": ns, "name": "r", "metadataLocation": "s3://lake/ns/r/metadata/v1.metadata.json"}},
				{"DeleteTable", args{"namespace": ns, "name": "r"}},
				{"RenameTable", args{"sourceNamespace": ns, "sourceName": "t", "destNamespace": ns, "destName": "t2"}},
				{"DeleteTable", args{"namespace": ns, "name": "t2"}},
				{"CreateView", args{"namespace": ns, "name": "v"}},
				{"GetView", args{"namespace": ns, "name": "v"}},
				{"ListViews", args{"namespace": ns}},
				{"UpdateView", args{"namespace": ns, "name": "v"}},
				{"DeleteView", args{"namespace": ns, "name": "v"}},
				{"DeleteNamespace", args{"namespace": ns}},
				{"DeleteTableBucket", args{}},
			} {
				step.req["tableBucketARN"] = bucketARN
				assert.Error(t, run("member", step.op, step.req, nil), "%s by another member of the account", step.op)
				require.NoError(t, run(tc.allowed, step.op, step.req, nil, tc.actions...), "%s by %s", step.op, tc.allowed)
			}
		})
	}
}

func TestTableBucketOwnerAmongAccountMembers(t *testing.T) {
	arn, err := BuildBucketARN(DefaultRegion, sharedAccountID, "lake")
	require.NoError(t, err)
	for _, tc := range []struct {
		name, recorded string
		shared         bool
		actions        []string
		policy         string
		allowed        bool
	}{
		{name: "no creator, only member", allowed: true},
		{name: "no creator, several members", shared: true},
		{name: "no creator, several members, action", shared: true, actions: []string{"s3tables:*:lake"}, allowed: true},
		{name: "no creator, several members, policy for the account", shared: true, allowed: true,
			policy: `{"Statement":[{"Effect":"Allow","Principal":{"AWS":"team1"},"Action":"s3tables:*","Resource":"*"}]}`},
		{name: "another creator, only member", recorded: "bob"},
		{name: "creator, several members", recorded: "alice", shared: true, allowed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m, run := runAs(t)
			m.SetSharedPrincipalChecker(func(principal, name string) bool {
				assert.Equal(t, sharedAccountID, principal)
				assert.Equal(t, "alice", name)
				return tc.shared
			})
			metadata, err := json.Marshal(&tableBucketMetadata{Name: "lake", CreatedAt: time.Now(), OwnerAccountID: sharedAccountID, OwnerIdentity: tc.recorded})
			require.NoError(t, err)
			extended := map[string][]byte{ExtendedKeyTableBucket: []byte("true"), ExtendedKeyMetadata: metadata}
			if tc.policy != "" {
				extended[ExtendedKeyPolicy] = []byte(tc.policy)
			}
			fs.Put(TablesPath, "lake", extended)
			err = run("alice", "GetTableBucket", &GetTableBucketRequest{TableBucketARN: arn}, nil, tc.actions...)
			assert.Equal(t, tc.allowed, err == nil, "error: %v", err)
		})
	}
}

func TestListGrantShowsOwnAccountsBuckets(t *testing.T) {
	fs, _, run := runAs(t)
	require.NoError(t, run("creator", "CreateTableBucket", &CreateTableBucketRequest{Name: "lake"}, nil, "s3tables:CreateTableBucket"))
	other, err := json.Marshal(&tableBucketMetadata{Name: "pond", CreatedAt: time.Now(), OwnerAccountID: "team2"})
	require.NoError(t, err)
	fs.Put(TablesPath, "pond", map[string][]byte{ExtendedKeyTableBucket: []byte("true"), ExtendedKeyMetadata: other})

	var listed ListTableBucketsResponse
	require.NoError(t, run("member", "ListTableBuckets", &ListTableBucketsRequest{}, &listed, "s3tables:ListTableBuckets"))
	require.Len(t, listed.TableBuckets, 1)
	assert.Equal(t, "lake", listed.TableBuckets[0].Name)
}

// A context that does not say who owns the bucket lets in the whole account.
func TestEveryHandlerContextNamesTheOwner(t *testing.T) {
	files, err := filepath.Glob("handler*.go")
	require.NoError(t, err)
	checked := 0
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		require.NoError(t, err)
		ast.Inspect(parsed, func(n ast.Node) bool {
			lit, ok := n.(*ast.CompositeLit)
			if !ok {
				return true
			}
			if name, ok := lit.Type.(*ast.Ident); !ok || name.Name != "PolicyContext" {
				return true
			}
			fields := map[string]bool{}
			for _, elt := range lit.Elts {
				fields[elt.(*ast.KeyValueExpr).Key.(*ast.Ident).Name] = true
			}
			if fields["DefaultAllow"] {
				checked++
				assert.True(t, fields["isOwner"], "a PolicyContext in %s has no isOwner", file)
			}
			return true
		})
	}
	assert.NotZero(t, checked)
}
