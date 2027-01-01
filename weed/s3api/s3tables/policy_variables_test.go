package s3tables

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// The policies of tables and table buckets have no variables. They are refused, and a stored
// Deny with one applies whatever text it stands for, a stored Allow never.
func TestTablePolicyVariables(t *testing.T) {
	const arn = "arn:aws:s3tables:us-east-1:1:bucket/b"
	statement := func(effect, principal, action, resource, condition string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"` + effect + `","Principal":` + principal + `,"Action":` + action + `,"Resource":` + resource + condition + `}]}`
	}
	ctx := &PolicyContext{ResourceTags: map[string]string{"owner": "${aws:username}"}}
	for _, tt := range []struct{ name, principal, action, resource, condition string }{
		{"resource", `"*"`, `"s3tables:GetTableBucket"`, `"arn:aws:s3tables:us-east-1:1:bucket/${aws:username}"`, ``},
		{"resources", `"*"`, `"s3tables:GetTableBucket"`, `["arn:aws:s3tables:us-east-1:1:bucket/c","arn:aws:s3tables:*:bucket/${aws:username, 'b'}"]`, ``},
		{"principal", `{"AWS":["${aws:username}"]}`, `"s3tables:GetTableBucket"`, `"*"`, ``},
		{"action", `"*"`, `"s3tables:Get${aws:username}"`, `"*"`, ``},
		{"condition", `"*"`, `"s3tables:GetTableBucket"`, `"*"`, `,"Condition":{"StringEquals":{"aws:ResourceTag/owner":"${aws:username}"}}`},
		{"conditions", `"*"`, `"s3tables:GetTableBucket"`, `"*"`, `,"Condition":{"StringNotLike":{"aws:ResourceTag/owner":["a","${aws:username}"]}}`},
	} {
		allow, deny := statement("Allow", tt.principal, tt.action, tt.resource, tt.condition), statement("Deny", tt.principal, tt.action, tt.resource, tt.condition)
		for _, policy := range []string{allow, deny} {
			assert.ErrorContains(t, validatePolicyDocument(policy), "${aws:username", policy)
		}
		for _, caller := range []string{"alice", "${aws:username}"} {
			assert.False(t, CheckPermissionWithContext("GetTableBucket", caller, "owner", allow, arn, ctx), "%s: %s", tt.name, caller)
			assert.True(t, matchesDenyStatement("GetTableBucket", caller, deny, arn, ctx), "%s: %s", tt.name, caller)
		}
	}

	// The names without a variable still count.
	mixed := statement("Allow", `{"AWS":["${aws:username}","alice"]}`, `"s3tables:GetTableBucket"`, `["${aws:username}","`+arn+`"]`, ``)
	assert.True(t, CheckPermissionWithContext("GetTableBucket", "alice", "owner", mixed, arn, ctx))
	assert.False(t, matchesDenyStatement("GetTableBucket", "alice", statement("Deny", `"*"`, `"s3tables:*"`, `"arn:aws:s3tables:us-east-1:1:bucket/c-${aws:username}"`, ``), arn, ctx))
}
