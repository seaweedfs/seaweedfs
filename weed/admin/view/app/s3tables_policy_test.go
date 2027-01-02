package app

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"testing"

	"github.com/a-h/templ"
	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
	"github.com/seaweedfs/seaweedfs/weed/iam"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// addedStatement returns the statement that the policy dialog of a page starts with.
func addedStatement(t *testing.T, page templ.Component, init, editor, button string) map[string]any {
	t.Helper()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not installed")
	}
	var html bytes.Buffer
	require.NoError(t, page.Render(t.Context(), &html))
	var scripts []string
	for _, name := range []string{"policy_editor.js", "s3tables.js"} {
		script, err := os.ReadFile("../../static/js/" + name)
		require.NoError(t, err)
		scripts = append(scripts, string(script))
	}
	input, err := json.Marshal(map[string]any{"page": html.String(), "scripts": scripts, "init": init, "editor": editor, "button": button})
	require.NoError(t, err)
	cmd := exec.Command(node, "testdata/s3tables_policy.js")
	cmd.Stdin = bytes.NewReader(input)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	require.NoError(t, err)
	var policy struct{ Statement []map[string]any }
	require.NoError(t, json.Unmarshal(out, &policy))
	require.Len(t, policy.Statement, 1)
	return policy.Statement[0]
}

// A statement keeps the resources that the dialog fills in, and so has to apply to
// the table or the bucket that the dialog is open for.
func TestS3TablesPolicyDialogNamesItsResource(t *testing.T) {
	const (
		owner     = "000123456789" // not the account of the admin server
		bucketARN = "arn:aws:s3tables:us-east-1:" + owner + ":bucket/analytics"
		tableARN  = bucketARN + "/table/sales/orders"
	)
	onTable := addedStatement(t, S3TablesTables(dash.S3TablesTablesData{
		BucketARN: "arn:aws:s3tables:us-east-1:admin:bucket/analytics",
		Namespace: "sales",
		Tables:    []s3tables.TableSummary{{Name: "orders", TableARN: tableARN}},
	}), "initS3TablesTables", "s3tablesTable", "s3tables-table-policy-btn")
	onBucket := addedStatement(t, S3TablesBuckets(dash.S3TablesBucketsData{
		Buckets: []dash.S3TablesBucketSummary{{Name: "analytics", ARN: bucketARN}},
	}), "initS3TablesBuckets", "s3tablesBucket", "s3tables-bucket-policy-btn")

	policy := func(statement map[string]any, effect, action string) string {
		// The dialog suggests the users of this server by this ARN.
		statement["Principal"] = map[string]string{"AWS": iam.UserArn("alice")}
		statement["Effect"], statement["Action"] = effect, action
		document, err := json.Marshal(map[string]any{"Version": "2012-10-17", "Statement": []any{statement}})
		require.NoError(t, err)
		return string(document)
	}
	mayGet := func(tablePolicy, bucketPolicy string, actions ...string) bool {
		return s3tables.CheckTableOrBucketPermission("GetTable", "alice", owner, tablePolicy, tableARN, owner, bucketPolicy, bucketARN,
			&s3tables.PolicyContext{CallerArns: []string{iam.UserArn("alice")}, IdentityActions: actions})
	}
	const action = "s3tables:GetTable"
	require.True(t, mayGet("", "", action))
	require.False(t, mayGet("", ""))
	assert.False(t, mayGet(policy(onTable, "Deny", action), "", action), "Deny for the table: %v", onTable)
	assert.True(t, mayGet(policy(onTable, "Allow", action), ""), "Allow for the table: %v", onTable)
	assert.False(t, mayGet("", policy(onBucket, "Deny", action), action), "Deny for the bucket: %v", onBucket)
	assert.True(t, mayGet("", policy(onBucket, "Allow", action)), "Allow for the bucket: %v", onBucket)
}
