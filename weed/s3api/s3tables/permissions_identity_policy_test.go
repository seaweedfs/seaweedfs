package s3tables

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIdentityPolicyGrantsAndVetoes(t *testing.T) {
	const bucketARN = "arn:aws:s3tables:us-east-1:000000000000:bucket/b"
	const tableARN = bucketARN + "/table/ns/t"
	verdict := func(allow, deny string) func(action, resource string, ctx *PolicyContext) (bool, bool) {
		return func(action, resource string, ctx *PolicyContext) (bool, bool) {
			return resource == allow && action == "s3tables:GetTable", resource == deny
		}
	}
	ctx := func(allow, deny string) *PolicyContext {
		return &PolicyContext{IdentityActions: []string{}, IdentityPolicy: verdict(allow, deny)}
	}

	assert.True(t, CheckPermissionWithContext("GetTable", "alice", "owner", "", tableARN, ctx(tableARN, "")))
	assert.False(t, CheckPermissionWithContext("GetTableBucket", "alice", "owner", "", tableARN, ctx(tableARN, "")))
	assert.False(t, CheckPermissionWithContext("GetTable", "owner", "owner", "", tableARN, ctx("", tableARN)), "a Deny vetoes the owner")

	assert.True(t, CheckTableOrBucketPermission("GetTable", "alice", "owner", "", tableARN, "owner", "", bucketARN, ctx(bucketARN, "")))
	assert.False(t, CheckTableOrBucketPermission("GetTable", "owner", "owner", "", tableARN, "owner", "", bucketARN, ctx("", tableARN)))
	assert.False(t, CheckTableOrBucketPermission("GetTable", "owner", "owner", "", tableARN, "owner", "", bucketARN, ctx("", bucketARN)))

	assert.True(t, deniedByPolicy("GetTable", "alice", "", tableARN, ctx("", tableARN)))
	assert.False(t, deniedByPolicy("GetTable", "alice", "", tableARN, ctx(tableARN, "")))
}
