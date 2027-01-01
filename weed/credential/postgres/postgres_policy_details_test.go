package postgres

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A policy keeps its description and its tags when its document is replaced, and loses them when
// it is deleted. Tags from two servers at the same time are all kept.
func TestPolicyDetails(t *testing.T) {
	db := store_test.NewPostgresTestDatabase(t)
	servers := []*PostgresStore{newTestStore(t, db), newTestStore(t, db)}
	store := servers[0]
	ctx := context.Background()
	document := policy_engine.PolicyDocument{Version: "2012-10-17"}
	addTag := func(key string) func(details *credential.PolicyDetails) error {
		return func(details *credential.PolicyDetails) error {
			details.Tags = append(details.Tags, &iam_pb.UserTag{Key: key, Value: "v"})
			return nil
		}
	}

	assert.ErrorIs(t, store.ChangePolicyDetails(ctx, "p", addTag("a")), credential.ErrPolicyNotFound)
	require.NoError(t, store.CreatePolicyWithDetails(ctx, "p", document, credential.PolicyDetails{Description: "reads"}))
	assert.ErrorIs(t, servers[1].CreatePolicyWithDetails(ctx, "p", policy_engine.PolicyDocument{}, credential.PolicyDetails{Description: "other"}), credential.ErrPolicyAlreadyExists)
	stored, err := store.GetPolicy(ctx, "p")
	require.NoError(t, err)
	assert.Equal(t, &document, stored)
	const tags = 10
	var wg sync.WaitGroup
	for i := range tags {
		wg.Go(func() { assert.NoError(t, servers[i%2].ChangePolicyDetails(ctx, "p", addTag(fmt.Sprint("key", i)))) })
	}
	wg.Wait()
	require.NoError(t, store.PutPolicy(ctx, "p", document))
	require.NoError(t, store.UpdatePolicy(ctx, "p", document))
	details, err := store.GetPolicyDetails(ctx, "p")
	require.NoError(t, err)
	assert.Equal(t, "reads", details.Description)
	assert.Len(t, details.Tags, tags)

	require.NoError(t, store.DeletePolicy(ctx, "p"))
	_, err = store.GetPolicyDetails(ctx, "p")
	assert.ErrorIs(t, err, credential.ErrPolicyNotFound)
	require.NoError(t, store.PutPolicy(ctx, "p", document))
	details, err = store.GetPolicyDetails(ctx, "p")
	require.NoError(t, err)
	assert.Empty(t, details.Description)
	assert.Empty(t, details.Tags)
}
