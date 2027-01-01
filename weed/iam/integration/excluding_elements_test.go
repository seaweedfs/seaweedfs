package integration

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newMemoryIAMManager(t *testing.T) *IAMManager {
	t.Helper()
	manager := NewIAMManager()
	require.NoError(t, manager.Initialize(&IAMConfig{
		STS: &sts.STSConfig{
			TokenDuration:    sts.FlexibleDuration{Duration: time.Hour},
			MaxSessionLength: sts.FlexibleDuration{Duration: 12 * time.Hour},
			Issuer:           "test-sts",
			SigningKey:       []byte("test-signing-key-32-characters-long"),
		},
		Policy: &policy.PolicyEngineConfig{DefaultEffect: string(policy.EffectDeny), StoreType: sts.StoreTypeMemory},
		Roles:  &RoleStoreConfig{StoreType: sts.StoreTypeMemory},
	}, func() string { return "localhost:8888" }))
	return manager
}

// The policies of a user hold when they are written with NotResource, NotAction
// or NotPrincipal.
func TestAttachedPolicyWithExcludingElements(t *testing.T) {
	const alice, bob = "arn:aws:iam::000000000000:user/alice", "arn:aws:iam::000000000000:user/bob"
	const own, other = "arn:aws:s3:::team/alice/a.txt", "arn:aws:s3:::team/bob/a.txt"
	manager := newMemoryIAMManager(t)
	ctx := context.Background()
	require.NoError(t, manager.SyncRuntimePolicies(ctx, []*iam_pb.Policy{
		{Name: "team", Content: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::team/*"}]}`},
		{Name: "deny-not-resource", Content: `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:*","NotResource":"arn:aws:s3:::team/alice/*"}]}`},
		{Name: "deny-not-action", Content: `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","NotAction":"s3:GetObject","Resource":"*"}]}`},
		{Name: "deny-not-principal", Content: `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","NotPrincipal":{"AWS":"` + alice + `"},"Action":"s3:*","Resource":"*"}]}`},
		{Name: "allow-not-principal", Content: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","NotPrincipal":{"AWS":"` + alice + `"},"Action":"s3:*","Resource":"*"}]}`},
	}, nil))

	for _, tc := range []struct {
		principal, action, resource string
		policies                    []string
		want                        bool
	}{
		{alice, "s3:GetObject", own, []string{"team", "deny-not-resource"}, true},
		{alice, "s3:GetObject", other, []string{"team", "deny-not-resource"}, false},
		{alice, "s3:GetObject", own, []string{"team", "deny-not-action"}, true},
		{alice, "s3:DeleteObject", own, []string{"team", "deny-not-action"}, false},
		{alice, "s3:GetObject", own, []string{"team", "deny-not-principal"}, true},
		{bob, "s3:GetObject", own, []string{"team", "deny-not-principal"}, false},
		{alice, "s3:GetObject", own, []string{"allow-not-principal"}, false},
		{bob, "s3:GetObject", own, []string{"allow-not-principal"}, true},
	} {
		allowed, err := manager.IsActionAllowed(ctx, &ActionRequest{
			Principal: tc.principal, Action: tc.action, Resource: tc.resource, PolicyNames: tc.policies,
		})
		require.NoError(t, err)
		assert.Equal(t, tc.want, allowed, "%s %s %s with %v", tc.principal, tc.action, tc.resource, tc.policies)
	}
}
