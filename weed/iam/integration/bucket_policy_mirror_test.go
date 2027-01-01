package integration

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A mirror that is not the policy of the bucket is replaced, and one that is, is kept.
func TestEnsureBucketPolicyReplacesOutdatedMirror(t *testing.T) {
	manager := newMemoryIAMManager(t)
	ctx := context.Background()
	outdated := []byte(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::finance/*"}]}`)
	current := []byte(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":["*"]},"Action":["s3:GetObject"],"NotResource":"arn:aws:s3:::finance/secret/*","Condition":{"Bool":{"aws:SecureTransport":"true"}}}]}`)
	require.NoError(t, manager.UpdateBucketPolicy(ctx, "finance", outdated))

	wrote, err := manager.EnsureBucketPolicy(ctx, "finance", current)
	require.NoError(t, err)
	assert.True(t, wrote)

	allowed, err := manager.IsActionAllowed(ctx, &ActionRequest{
		Principal:      "arn:aws:iam::000000000000:user/dave",
		Action:         "s3:GetObject",
		Resource:       "arn:aws:s3:::finance/secret/q4.csv",
		RequestContext: map[string]interface{}{"aws:SecureTransport": "true"},
		PolicyNames:    []string{"none"},
	})
	require.NoError(t, err)
	assert.False(t, allowed)

	wrote, err = manager.EnsureBucketPolicy(ctx, "finance", current)
	require.NoError(t, err)
	assert.False(t, wrote)
}
