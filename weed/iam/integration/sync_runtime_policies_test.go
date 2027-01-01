package integration

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The policies the S3 server holds are evaluated next to those in the filer, which
// does not get them.
func TestSyncRuntimePoliciesWithFilerPolicyStore(t *testing.T) {
	const (
		allow = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`
		deny  = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:*","Resource":"*"}]}`
	)
	ctx := context.Background()
	roles, filer := newTestFilerRoleStore(t)
	m := NewIAMManager()
	require.NoError(t, m.Initialize(&IAMConfig{
		STS:    &sts.STSConfig{Issuer: "test", SigningKey: []byte("test-signing-key-32-characters!!")},
		Policy: &policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "filer"},
		Roles:  &RoleStoreConfig{StoreType: "memory"},
	}, roles.filerAddressProvider))
	m.SetFilerClient(func(_ context.Context, _ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
		return roles.withFilerClient(roles.filerAddressProvider(), fn)
	})

	static := map[string]*iam_pb.Policy{}
	sync := func(contents map[string]string) {
		t.Helper()
		var policies []*iam_pb.Policy
		for name, content := range contents {
			policies = append(policies, &iam_pb.Policy{Name: name, Content: content})
		}
		require.NoError(t, m.SyncRuntimePolicies(ctx, policies, static))
	}
	evaluate := func(bucket string, names ...string) (bool, error) {
		return m.IsActionAllowed(ctx, &ActionRequest{
			Principal:   "arn:aws:iam::111122223333:user/test",
			Action:      "s3:GetObject",
			Resource:    "arn:aws:s3:::" + bucket + "/key",
			PolicyNames: names,
		})
	}
	requireAllowed := func(want bool, step, bucket string, names ...string) {
		t.Helper()
		allowed, err := evaluate(bucket, names...)
		require.NoError(t, err, step)
		require.Equal(t, want, allowed, step)
	}
	requireNotLoaded := func(step, bucket string, names ...string) {
		t.Helper()
		allowed, err := evaluate(bucket, names...)
		require.ErrorIs(t, err, policy.ErrPolicyNotLoaded, step)
		require.False(t, allowed, step)
	}

	filer.entries["stored.json"] = &filer_pb.Entry{Name: "stored.json", Content: []byte(allow)}
	requireAllowed(true, "stored policy", "docs", "stored")
	sync(map[string]string{"inline": deny})
	requireAllowed(true, "stored policy after a sync", "docs", "stored")
	requireAllowed(false, "runtime policy", "docs", "stored", "inline")
	require.NotContains(t, filer.entries, "inline.json")

	sync(map[string]string{"stored": deny})
	requireAllowed(false, "the server has another document than the cache", "docs", "stored")

	sync(map[string]string{"usable": allow, "unusable": `{"Statement":[]}`})
	requireAllowed(true, "another policy cannot be used", "docs", "usable")
	requireAllowed(false, "attached policy that cannot be used", "docs", "usable", "unusable")
	static["unusable"] = &iam_pb.Policy{}
	sync(map[string]string{"usable": allow, "unusable": ""})
	requireAllowed(true, "attached policy that the config file no longer has", "docs", "usable", "unusable")
	delete(static, "unusable")

	static["stored"] = &iam_pb.Policy{}
	sync(map[string]string{"stored": "{"})
	requireAllowed(false, "config-file policy without a usable document", "docs", "stored")
	delete(static, "stored")

	// The server can have read a bucket policy before it was replaced.
	var document policy.PolicyDocument
	require.NoError(t, json.Unmarshal([]byte(deny), &document))
	require.NoError(t, m.CreatePolicy(ctx, "", "config", &document))
	require.NoError(t, m.UpdateBucketPolicy(ctx, "pics", []byte(deny)))
	sync(map[string]string{"bucket-policy:pics": allow})
	requireAllowed(false, "policy only in the store", "docs", "config")
	requireAllowed(false, "bucket policy", "pics", "stored")

	requireAllowed(true, "stored policy again", "docs", "stored")
	filer.lookupErr = status.Error(codes.Internal, "store error")
	sync(map[string]string{"inline": allow})
	requireNotLoaded("policy only in the store while the filer cannot be read", "docs", "config", "inline")
	filer.lookupErr = nil
	filer.entries["stored.json"] = &filer_pb.Entry{Name: "stored.json", Content: []byte(allow[:20])}
	sync(nil)
	requireNotLoaded("stored policy that cannot be decoded", "docs", "stored")
	delete(filer.entries, "stored.json")
	delete(filer.entries, "bucket-policy:pics.json")
	sync(nil)
	requireAllowed(false, "deleted policy", "docs", "stored")
	sync(map[string]string{"inline": allow})
	requireAllowed(true, "deleted bucket policy", "pics", "inline")
}
