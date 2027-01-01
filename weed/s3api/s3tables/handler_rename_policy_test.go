package s3tables

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const renameAnalyst = "analyst"

// startRenamePolicyManager adds ns2 and the policies to the bucket of
// startRenameManager. The bucket policy allows the analyst everything else.
func startRenamePolicyManager(t *testing.T, tablePolicy, bucketDeny string) (*s3tablestest.MemFiler, *Manager) {
	t.Helper()
	fs, m := startRenameManager(t)
	m.SetTrusted(false)
	m.SetDefaultAllow(false)
	addRenameNamespace(t, fs, "ns2")
	statements := `{"Effect":"Allow","Principal":"` + renameAnalyst + `","Action":"s3tables:*","Resource":"*"}`
	if bucketDeny != "" {
		statements += "," + bucketDeny
	}
	fs.Get(TablesPath, renameTestBucket).Extended[ExtendedKeyPolicy] = []byte(`{"Statement":[` + statements + `]}`)
	if tablePolicy != "" {
		fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t").Extended[ExtendedKeyPolicy] = []byte(tablePolicy)
	}
	return fs, m
}

func renameTTo(t *testing.T, namespace, name string) *RenameTableRequest {
	req := renameTToT2(t, "")
	req.DestNamespace, req.DestName = []string{namespace}, name
	return req
}

func getTableAs(t *testing.T, m *Manager, fs *s3tablestest.MemFiler, namespace, name, identity string) error {
	t.Helper()
	return runPolicyOp(t, m, fs, "GetTable", &GetTableRequest{
		TableBucketARN: mustBucketARN(t), Namespace: []string{namespace}, Name: name,
	}, identity)
}

// A Deny in the policy of a table stays in force when the table is renamed, whoever
// renames it. If it goes by the old name in a way that cannot be carried over, the
// table keeps its name.
func TestRenameTableKeepsItsPolicyDeny(t *testing.T) {
	bucketARN := mustBucketARN(t)
	tableARN := bucketARN + "/table/ns/t"
	deny := func(resource, condition string) string {
		return `{"Statement":[{"Effect":"Deny","Principal":"` + renameAnalyst + `","Action":"s3tables:GetTable","Resource":` + resource + condition + `}]}`
	}
	const onName = `,"Condition":{"StringEquals":{"s3tables:tableName":"t"}}`
	const onNamespace = `,"Condition":{"StringEquals":{"S3Tables:Namespace":"ns"}}`
	const onTag = `,"Condition":{"StringNotEquals":{"aws:ResourceTag/env":"dev"}}`

	for _, tc := range []struct {
		name, policy, destNamespace string
		refused, readable           bool
	}{
		{name: "table ARN", policy: deny(`"`+tableARN+`"`, ""), destNamespace: "ns"},
		{name: "table ARN in a list", policy: deny(`["arn:other", "`+tableARN+`"]`, ""), destNamespace: "ns2"},
		{name: "any region and account", policy: deny(`"arn:aws:s3tables:*:*:bucket/`+renameTestBucket+`/table/ns/t"`, ""), destNamespace: "ns2"},
		{name: "table ARN and a tag", policy: deny(`"`+tableARN+`"`, onTag), destNamespace: "ns"},
		{name: "any resource", policy: deny(`"*"`, ""), destNamespace: "ns2"},
		{name: "wildcard of the namespace", policy: deny(`"`+bucketARN+`/table/ns/*"`, ""), destNamespace: "ns"},
		{name: "condition on the namespace", policy: deny(`"*"`, onNamespace), destNamespace: "ns"},
		{name: "another table", policy: deny(`"`+bucketARN+`/table/ns/tt"`, ""), destNamespace: "ns", readable: true},
		{name: "wildcard of the old namespace", policy: deny(`"`+bucketARN+`/table/ns/*"`, ""), destNamespace: "ns2", refused: true},
		{name: "escaped table ARN", policy: deny(`"`+strings.ReplaceAll(tableARN, "/", `\/`)+`"`, ""), destNamespace: "ns"},
		{name: "tag with the table ARN", policy: deny(`"*"`, `,"Condition":{"StringEquals":{"aws:ResourceTag/arn":"`+tableARN+`"}}`), destNamespace: "ns"},
		{name: "condition on the old name", policy: deny(`"`+tableARN+`"`, onName), destNamespace: "ns", refused: true},
		{name: "condition on the old namespace", policy: deny(`"*"`, onNamespace), destNamespace: "ns2", refused: true},
	} {
		for _, renamer := range []string{renameAnalyst, DefaultAccountID} {
			t.Run(tc.name+"/"+renamer, func(t *testing.T) {
				fs, m := startRenamePolicyManager(t, tc.policy, "")
				fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t").Extended[ExtendedKeyTags] = []byte(`{"arn":"` + tableARN + `"}`)
				if !tc.readable {
					requireS3TablesError(t, getTableAs(t, m, fs, "ns", "t", renameAnalyst), ErrCodeNoSuchTable)
				}

				err := runPolicyOp(t, m, fs, "RenameTable", renameTTo(t, tc.destNamespace, "t2"), renamer)
				namespace, name := tc.destNamespace, "t2"
				if tc.refused {
					requireS3TablesError(t, err, ErrCodeInvalidRequest)
					namespace, name = "ns", "t"
				} else {
					require.NoError(t, err)
				}

				require.NoError(t, getTableAs(t, m, fs, namespace, name, DefaultAccountID))
				err = getTableAs(t, m, fs, namespace, name, renameAnalyst)
				if tc.readable {
					require.NoError(t, err)
				} else {
					requireS3TablesError(t, err, ErrCodeNoSuchTable)
				}
			})
		}
	}
}

// Only the ARN in a Resource changes, and it changes with every rename.
func TestRenameTableMovesThePolicyARN(t *testing.T) {
	const policy = `{ "Id":"kept", "Statement": [ {"Sid":"%[1]s/table/ns/t", "Effect":"Allow", "Principal":"other", "Action":"s3tables:GetTable",` +
		` "resource": %[2]s, "Condition":{"StringEquals":{"aws:ResourceTag/arn":"%[1]s/table/ns/t"}} },` +
		` {"Effect":"Allow","Principal":"other","Action":"s3tables:GetTable","Resource":[ "%[1]s\/table/ns/t3", 7 ]} ]}`
	bucketARN := mustBucketARN(t)
	for _, resource := range []string{`"%s/table/%s"`, `["%s/table/%s","` + bucketARN + `/table/ns/t3","` + bucketARN + `/view/ns/t"]`} {
		before := fmt.Sprintf(policy, bucketARN, fmt.Sprintf(resource, bucketARN, "ns/t"))
		fs, m := startRenamePolicyManager(t, before, "")

		from := renameTTo(t, "ns2", "t2")
		require.NoError(t, runPolicyOp(t, m, fs, "RenameTable", from, DefaultAccountID))
		assert.Equal(t, fmt.Sprintf(policy, bucketARN, fmt.Sprintf(resource, bucketARN, "ns2/t2")),
			string(fs.Get(GetNamespacePath(renameTestBucket, "ns2"), "t2").Extended[ExtendedKeyPolicy]))

		back := &RenameTableRequest{TableBucketARN: bucketARN, SourceNamespace: from.DestNamespace, SourceName: from.DestName,
			DestNamespace: from.SourceNamespace, DestName: from.SourceName}
		require.NoError(t, runPolicyOp(t, m, fs, "RenameTable", back, DefaultAccountID))
		assert.Equal(t, before, string(fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t").Extended[ExtendedKeyPolicy]))
	}
}

func TestMovedPolicyOfOtherForms(t *testing.T) {
	const src, dest = "arn:aws:s3tables:us-east-1:1:bucket/b/table/ns/t", "arn:aws:s3tables:us-east-1:1:bucket/b/table/ns/t2"
	for policy, want := range map[string]string{
		"": "",
		`{"Statement":{"Resource":"` + src + `"}} `:                             `{"Statement":{"Resource":"` + dest + `"}} `,
		`{"Statement":{"Resource":"arn:aws:s3tables:*:*:bucket/b/table/ns/t"}}`: `{"Statement":{"Resource":"arn:aws:s3tables:*:*:bucket/b/table/ns/t2"}}`,
		`{"Statement":[{"Resource":"` + src:                                     `{"Statement":[{"Resource":"` + src,
		`{"Statement":null}`:                                                    `{"Statement":null}`,
		`{"Resource":"` + src + `"}`:                                            `{"Resource":"` + src + `"}`,
	} {
		assert.Equal(t, want, movedPolicy(policy, src, dest))
	}
}

// The bucket policy goes by names, so a caller that it denies something on the table
// cannot move the table to a name where it does not. Others can.
func TestRenameTableUnderABucketPolicyDeny(t *testing.T) {
	bucketARN := mustBucketARN(t)
	deny := func(action, resource, condition string) string {
		return `{"Effect":"Deny","Principal":"` + renameAnalyst + `","Action":"s3tables:` + action + `","Resource":"` + resource + `"` + condition + `}`
	}
	const onNamespace = `,"Condition":{"StringEquals":{"s3tables:namespace":"ns"}}`
	const onRequestTag = `,"Condition":{"StringEquals":{"aws:RequestTag/env":"prod","s3tables:namespace":"%s"}}`
	const onTagKeys = `,"Condition":{"StringEquals":{"s3tables:namespace":"ns"},"ForAnyValue:StringEquals":{"aws:TagKeys":"env"}}`
	const onTableTag = `,"Condition":{"StringEquals":{"s3tables:namespace":"ns","aws:ResourceTag/env":"prod"}}`

	for _, tc := range []struct {
		name, deny, destNamespace string
		refused                   bool
	}{
		{"table ARN", deny("PutTablePolicy", bucketARN+"/table/ns/t", ""), "ns", true},
		{"condition on the old namespace", deny("GetTable", "*", onNamespace), "ns2", true},
		{"condition on the namespace", deny("GetTable", "*", onNamespace), "ns", false},
		{"any table", deny("GetTable", "*", ""), "ns2", false},
		{"request tag in the old namespace", deny("TagResource", "*", fmt.Sprintf(onRequestTag, "ns")), "ns2", true},
		{"tag keys in the old namespace", deny("UntagResource", "*", onTagKeys), "ns2", true},
		{"request tag in the namespace", deny("TagResource", "*", fmt.Sprintf(onRequestTag, "ns")), "ns", false},
		{"request tag in another namespace", deny("TagResource", "*", fmt.Sprintf(onRequestTag, "ns3")), "ns2", false},
		{"tag that the table does not have", deny("DeleteTable", "*", onTableTag), "ns2", false},
		{"creating in the old namespace", deny("CreateTable", "*", onNamespace), "ns2", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startRenamePolicyManager(t, "", tc.deny)
			err := runPolicyOp(t, m, fs, "RenameTable", renameTTo(t, tc.destNamespace, "t2"), renameAnalyst)
			if tc.refused {
				requireS3TablesError(t, err, ErrCodeAccessDenied)
				require.NoError(t, getTableAs(t, m, fs, "ns", "t", DefaultAccountID))
			} else {
				require.NoError(t, err)
			}

			fs, m = startRenamePolicyManager(t, "", tc.deny)
			require.NoError(t, runPolicyOp(t, m, fs, "RenameTable", renameTTo(t, tc.destNamespace, "t2"), DefaultAccountID))
		})
	}
}

// denyOnResource is an IAM policy evaluator with one Deny.
type denyOnResource struct{ action, resource string }

func (d denyOnResource) EvaluateIAMPolicy(_ *http.Request, action, resource string, _ *PolicyContext) (allowed, denied bool) {
	return false, action == d.action && resource == d.resource
}

// The same holds for a Deny in the IAM policies of the caller.
func TestRenameTableUnderAnIAMDeny(t *testing.T) {
	bucketARN := mustBucketARN(t)
	for name, refused := range map[string]bool{"t": true, "t2": false} {
		t.Run(name, func(t *testing.T) {
			fs, m := startRenamePolicyManager(t, "", "")
			m.SetIAMPolicyEvaluator(denyOnResource{"s3tables:DeleteTable", bucketARN + "/table/ns/" + name})
			ctx := s3_constants.SetIdentityInContext(assignedCtx(), &struct{ Name string }{renameAnalyst})
			err := m.Execute(ctx, NewManagerClient(fs.Client), "RenameTable", renameTToT2(t, ""), nil, renameAnalyst)
			if refused {
				requireS3TablesError(t, err, ErrCodeAccessDenied)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
