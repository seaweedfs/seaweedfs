package integration

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// roleStoreFiler reaches the filer of a role store.
type roleStoreFiler struct{ *FilerRoleStore }

func (f roleStoreFiler) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return f.withFilerClient(f.filerAddressProvider(), fn)
}
func (f roleStoreFiler) AdjustedUrl(*filer_pb.Location) string { return "" }
func (f roleStoreFiler) GetDataCenter() string                 { return "" }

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
	m.SetFilerClient(roleStoreFiler{roles})

	sync := func(contents map[string]string) {
		t.Helper()
		var policies []*iam_pb.Policy
		for name, content := range contents {
			policies = append(policies, &iam_pb.Policy{Name: name, Content: content})
		}
		require.NoError(t, m.SyncRuntimePolicies(ctx, policies))
	}
	requireAllowed := func(want bool, step, bucket string, names ...string) {
		t.Helper()
		allowed, err := m.IsActionAllowed(ctx, &ActionRequest{
			Principal:   "arn:aws:iam::111122223333:user/test",
			Action:      "s3:GetObject",
			Resource:    "arn:aws:s3:::" + bucket + "/key",
			PolicyNames: names,
		})
		if !errors.Is(err, policy.ErrPolicyNotLoaded) {
			require.NoError(t, err)
		}
		require.Equal(t, want, allowed, step)
	}

	filer.entries["stored.json"] = &filer_pb.Entry{Name: "stored.json", Content: []byte(allow)}
	requireAllowed(true, "stored policy", "docs", "stored")
	sync(map[string]string{"inline": deny})
	requireAllowed(true, "stored policy after a sync", "docs", "stored")
	requireAllowed(false, "runtime policy", "docs", "stored", "inline")
	require.NotContains(t, filer.entries, "inline.json")

	sync(map[string]string{"stored": deny})
	requireAllowed(false, "the server has another document than the cache", "docs", "stored")

	// The server can have read a config-file policy or a bucket policy before it was replaced.
	var document policy.PolicyDocument
	require.NoError(t, json.Unmarshal([]byte(deny), &document))
	require.NoError(t, m.CreatePolicy(ctx, "", "config", &document))
	require.NoError(t, m.UpdateBucketPolicy(ctx, "pics", []byte(deny)))
	sync(map[string]string{"config": allow, "bucket-policy:pics": allow})
	requireAllowed(false, "config-file policy", "docs", "config")
	requireAllowed(false, "bucket policy", "pics", "stored")

	requireAllowed(true, "stored policy again", "docs", "stored")
	filer.lookupErr = status.Error(codes.Internal, "store error")
	sync(map[string]string{"inline": allow})
	requireAllowed(false, "config-file policy while the filer cannot be read", "docs", "config", "inline")
	filer.lookupErr = nil
	filer.entries["stored.json"] = &filer_pb.Entry{Name: "stored.json", Content: []byte(allow[:20])}
	sync(nil)
	requireAllowed(false, "stored policy that cannot be decoded", "docs", "stored")
	delete(filer.entries, "stored.json")
	delete(filer.entries, "bucket-policy:pics.json")
	sync(nil)
	requireAllowed(false, "deleted policy", "docs", "stored")
	sync(map[string]string{"inline": allow})
	requireAllowed(true, "deleted bucket policy", "pics", "inline")
}
