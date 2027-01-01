package s3api

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func bucketEntryWithPolicy(name, policy string) *filer_pb.Entry {
	entry := &filer_pb.Entry{Name: name}
	if policy != "" {
		entry.Extended = map[string][]byte{BUCKET_POLICY_METADATA_KEY: []byte(policy)}
	}
	return entry
}

func TestBucketPolicyMirrorOps(t *testing.T) {
	policyA := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow"}]}`
	policyB := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny"}]}`

	tests := []struct {
		name         string
		oldEntry     *filer_pb.Entry
		newEntry     *filer_pb.Entry
		removeName   string
		updateName   string
		updatePolicy string
	}{
		{
			name:     "create without policy",
			newEntry: bucketEntryWithPolicy("a", ""),
		},
		{
			name:         "policy set",
			oldEntry:     bucketEntryWithPolicy("a", ""),
			newEntry:     bucketEntryWithPolicy("a", policyA),
			updateName:   "a",
			updatePolicy: policyA,
		},
		{
			name:         "policy replaced",
			oldEntry:     bucketEntryWithPolicy("a", policyA),
			newEntry:     bucketEntryWithPolicy("a", policyB),
			updateName:   "a",
			updatePolicy: policyB,
		},
		{
			name:     "policy unchanged",
			oldEntry: bucketEntryWithPolicy("a", policyA),
			newEntry: bucketEntryWithPolicy("a", policyA),
		},
		{
			name:       "policy removed",
			oldEntry:   bucketEntryWithPolicy("a", policyA),
			newEntry:   bucketEntryWithPolicy("a", ""),
			removeName: "a",
		},
		{
			name:       "bucket deleted",
			oldEntry:   bucketEntryWithPolicy("a", policyA),
			removeName: "a",
		},
		{
			name:     "bucket deleted without policy",
			oldEntry: bucketEntryWithPolicy("a", ""),
		},
		{
			// The rename case: same policy bytes on both sides must still
			// move the mirror to the new name.
			name:         "renamed with unchanged policy",
			oldEntry:     bucketEntryWithPolicy("a", policyA),
			newEntry:     bucketEntryWithPolicy("b", policyA),
			removeName:   "a",
			updateName:   "b",
			updatePolicy: policyA,
		},
		{
			name:         "renamed with changed policy",
			oldEntry:     bucketEntryWithPolicy("a", policyA),
			newEntry:     bucketEntryWithPolicy("b", policyB),
			removeName:   "a",
			updateName:   "b",
			updatePolicy: policyB,
		},
		{
			name:       "renamed and policy dropped",
			oldEntry:   bucketEntryWithPolicy("a", policyA),
			newEntry:   bucketEntryWithPolicy("b", ""),
			removeName: "a",
		},
		{
			name:         "renamed without prior policy",
			oldEntry:     bucketEntryWithPolicy("a", ""),
			newEntry:     bucketEntryWithPolicy("b", policyA),
			updateName:   "b",
			updatePolicy: policyA,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			removeName, updateName, updatePolicy := bucketPolicyMirrorOps(tc.oldEntry, tc.newEntry)
			if removeName != tc.removeName {
				t.Errorf("removeName = %q, want %q", removeName, tc.removeName)
			}
			if updateName != tc.updateName {
				t.Errorf("updateName = %q, want %q", updateName, tc.updateName)
			}
			if string(updatePolicy) != tc.updatePolicy {
				t.Errorf("updatePolicy = %q, want %q", updatePolicy, tc.updatePolicy)
			}
		})
	}
}

// The IAM mirror can be kept on the filer. Loading a bucket makes it the policy
// of the bucket as it is now, whatever happened to it while no gateway ran.
func TestLoadedBucketReplacesFormerPolicyInIAM(t *testing.T) {
	policyFor := func(user string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::111122223333:user/` + user + `"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::team-1/*"}]}`
	}
	version := func(stampNs int64, policy string) *filer_pb.Entry {
		entry := bucketEntryWithPolicy(policyLoadBucket, policy)
		entry.IsDirectory, entry.Attributes, entry.CommitTsNs = true, &filer_pb.FuseAttributes{}, stampNs
		return entry
	}
	for _, tc := range []struct {
		name, policy, changed, allowed string
	}{
		{name: "no policy"},
		{name: "another policy", policy: policyFor("carol"), allowed: "carol"},
		{name: "a policy set before the former one is removed", changed: policyFor("carol"), allowed: "carol"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, filer := newPolicyLoadTestServer(t)
			s3a.bucketRegistry = NewBucketRegistry(s3a)
			manager := newTestIAMManager(t)
			s3a.iam.SetIAMIntegration(NewS3IAMIntegration(manager, ""))
			require.NoError(t, manager.UpdateBucketPolicy(context.Background(), policyLoadBucket, []byte(policyFor("bob"))))
			loaded := version(1, tc.policy)
			filer.entries["/buckets/"+policyLoadBucket] = loaded

			_, code := s3a.getBucketConfig(policyLoadBucket)
			require.Equal(t, s3err.ErrNone, code)
			require.True(t, s3a.bucketConfigCache.Contains(policyLoadBucket))
			if tc.changed != "" {
				c := s3a.bucketCopies.get(policyLoadBucket)
				require.NoError(t, s3a.onBucketMetadataChange("/buckets", loaded, version(2, tc.changed)))
				require.True(t, s3a.ensureBucketPolicyInIAM(policyLoadBucket, c))
			}
			for _, user := range []string{"bob", "carol"} {
				allowed, err := manager.IsActionAllowed(context.Background(), &integration.ActionRequest{
					Principal:   "arn:aws:iam::111122223333:user/" + user,
					Action:      "s3:GetObject",
					Resource:    "arn:aws:s3:::team-1/key",
					PolicyNames: []string{"none"},
				})
				require.NoError(t, err)
				assert.Equal(t, user == tc.allowed, allowed, user)
			}
		})
	}

	t.Run("the store does not answer", func(t *testing.T) {
		s3a, filer := newPolicyLoadTestServer(t)
		manager := newTestIAMManagerWithPolicyStore(t, "filer")
		s3a.iam.SetIAMIntegration(NewS3IAMIntegration(manager, ""))
		filer.entries["/buckets/"+policyLoadBucket] = version(1, "")
		load := func() (cached bool) {
			_, code := s3a.getBucketConfig(policyLoadBucket)
			require.Equal(t, s3err.ErrNone, code)
			return s3a.bucketConfigCache.Contains(policyLoadBucket)
		}
		manager.SetFilerClient(func(context.Context, bool, func(filer_pb.SeaweedFilerClient) error) error {
			return errors.New("filer is away")
		})
		require.False(t, load(), "the next request tries again")
		manager.SetFilerClient((&policyFiler{}).withFilerClient)
		require.True(t, load())
	})
}
