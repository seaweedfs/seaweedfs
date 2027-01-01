package memory

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A policy keeps its description and its tags when its document is replaced, and loses them when
// it goes.
func TestPolicyDetails(t *testing.T) {
	ctx := context.Background()
	document := policy_engine.PolicyDocument{Version: "2012-10-17"}
	for name, remove := range map[string]func(store *MemoryStore) error{
		"deleted":                         func(store *MemoryStore) error { return store.DeletePolicy(ctx, "p") },
		"not in the configuration loaded": func(store *MemoryStore) error { return store.SaveConfiguration(ctx, &iam_pb.S3ApiConfiguration{}) },
	} {
		store := &MemoryStore{}
		require.NoError(t, store.Initialize(nil, ""))
		addTag := func(details *credential.PolicyDetails) error {
			details.Tags = append(details.Tags, &iam_pb.UserTag{Key: "env", Value: "prod"})
			return nil
		}
		assert.ErrorIs(t, store.ChangePolicyDetails(ctx, "p", addTag), credential.ErrPolicyNotFound)
		require.NoError(t, store.CreatePolicyWithDetails(ctx, "p", document, credential.PolicyDetails{Description: "reads"}))
		assert.ErrorIs(t, store.CreatePolicyWithDetails(ctx, "p", policy_engine.PolicyDocument{}, credential.PolicyDetails{Description: "other"}), credential.ErrPolicyAlreadyExists)
		assert.ErrorIs(t, store.CreatePolicy(ctx, "p", policy_engine.PolicyDocument{}), credential.ErrPolicyAlreadyExists)
		stored, err := store.GetPolicy(ctx, "p")
		require.NoError(t, err)
		assert.Equal(t, &document, stored)
		require.NoError(t, store.ChangePolicyDetails(ctx, "p", addTag))
		require.NoError(t, store.PutPolicy(ctx, "p", document))
		config, err := store.LoadConfiguration(ctx)
		require.NoError(t, err)
		require.NoError(t, store.SaveConfiguration(ctx, config))
		details, err := store.GetPolicyDetails(ctx, "p")
		require.NoError(t, err)
		assert.Equal(t, credential.PolicyDetails{Description: "reads", Tags: []*iam_pb.UserTag{{Key: "env", Value: "prod"}}}, details)

		require.NoError(t, remove(store), name)
		_, err = store.GetPolicyDetails(ctx, "p")
		assert.ErrorIs(t, err, credential.ErrPolicyNotFound, name)
		require.NoError(t, store.PutPolicy(ctx, "p", document))
		details, err = store.GetPolicyDetails(ctx, "p")
		require.NoError(t, err)
		assert.Empty(t, details, name)
	}
}
