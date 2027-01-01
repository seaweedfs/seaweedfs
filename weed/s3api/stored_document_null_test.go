package s3api

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
)

// The metadata subscription parses what is stored on a bucket, outside of any
// request.
func TestBucketEventWithNullInADocument(t *testing.T) {
	for _, key := range []string{
		BUCKET_POLICY_METADATA_KEY,
		s3_constants.ExtAmzAclKey,
		bucketLifecycleConfigurationXMLKey,
		s3_constants.ExtNotificationConfigurationKey,
		s3_constants.ExtPublicAccessBlockKey,
	} {
		for _, document := range []string{`null`, `{}`, `[]`, `[null]`, `{"Statement":[null]}`, `{"Version":"2012-10-17","Statement":[null]}`, `[{"Grantee":{},"Permission":"READ"}]`, `[{"Grantee":null}]`} {
			t.Run(key+"="+document, func(t *testing.T) {
				s3a, filer := newPolicyLoadTestServer(t)
				s3a.option.BucketsPath = "/buckets"
				s3a.iam.SetIAMIntegration(NewS3IAMIntegration(newTestIAMManager(t), ""))
				s3a.bucketRegistry = NewBucketRegistry(s3a)
				before := filer.entries["/buckets/"+policyLoadBucket]
				_, code := s3a.getBucketConfig(policyLoadBucket)
				assert.Equal(t, s3err.ErrNone, code)

				after := &filer_pb.Entry{Name: policyLoadBucket, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					key: []byte(document), s3_constants.ExtLifecycleTtlFastPathKey: []byte("true"),
				}}
				assert.NotPanics(t, func() {
					assert.NoError(t, s3a.onBucketMetadataChange("/buckets", before, after))
					buildAccessControlList(s3a.iam, GetAcpGrants(after.Extended), "owner", "owner")
				})
			})
		}
	}
}

// What an unreadable policy denies is not known, so it denies everything
// but an admin's request to replace or delete it.
func TestUnreadableBucketPolicyDenies(t *testing.T) {
	bob := &Identity{Name: "bob", Account: &Account{Id: "bob"}, Actions: []Action{"Admin:team-*"}}
	admin := &Identity{Name: "admin", Account: &Account{Id: "admin"}, Actions: []Action{s3_constants.ACTION_ADMIN}}
	for _, policy := range []string{`null`, `{`, `{}`, `{"Version":"2012-10-17","Statement":[null]}`} {
		t.Run(policy, func(t *testing.T) {
			s3a, filer := newPolicyLoadTestServer(t)
			filer.entries["/buckets/"+policyLoadBucket].Extended[BUCKET_POLICY_METADATA_KEY] = []byte(policy)
			for _, tc := range []struct {
				method, object, query string
				action                Action
			}{
				{http.MethodGet, "", "", s3_constants.ACTION_LIST},
				{http.MethodGet, "key", "", s3_constants.ACTION_READ},
				{http.MethodPut, "key", "", s3_constants.ACTION_WRITE},
				{http.MethodPut, "", "policy", s3_constants.ACTION_PUT_BUCKET_POLICY},
				{http.MethodDelete, "", "policy", s3_constants.ACTION_DELETE_BUCKET_POLICY},
			} {
				r := func() *http.Request { return policyLoadRequest(tc.method, policyLoadBucket, tc.object, tc.query) }
				assert.Equal(t, s3err.ErrAccessDenied, s3a.iam.authorizeRequest(r(), bob, tc.action), "%s %q", tc.method, tc.object)
				want := s3err.ErrAccessDenied
				if tc.query == "policy" {
					want = s3err.ErrNone
				}
				assert.Equal(t, want, s3a.iam.authorizeRequest(r(), admin, tc.action), "%s %q as admin", tc.method, tc.object)
			}
			assert.Equal(t, s3err.ErrNone, s3a.iam.authorizeRequest(policyLoadRequest(http.MethodGet, "team-2", "key", ""), bob, s3_constants.ACTION_READ), "another bucket")

			code, body := writeSubresource(t, &fakeLookupFiler{entry: filer.entries["/buckets/"+policyLoadBucket]}, http.MethodDelete, policyLoadBucket, "",
				func(s3a *S3ApiServer) http.HandlerFunc { return s3a.DeleteBucketPolicyHandler })
			assert.Equal(t, http.StatusNoContent, code, body)
		})
	}
}

// A policy that can be read counts as it is, also if it says what stands in for an
// unreadable one.
func TestReadablePolicyThatDeniesEverythingBindsAdmins(t *testing.T) {
	admin := &Identity{Name: "admin", Account: &Account{Id: "admin"}, Actions: []Action{s3_constants.ACTION_ADMIN}}
	s3a, filer := newPolicyLoadTestServer(t)
	policy, err := json.Marshal(unreadableBucketPolicy)
	assert.NoError(t, err)
	filer.entries["/buckets/"+policyLoadBucket].Extended[BUCKET_POLICY_METADATA_KEY] = policy
	r := policyLoadRequest(http.MethodDelete, policyLoadBucket, "", "policy")
	assert.Equal(t, s3err.ErrAccessDenied, s3a.iam.authorizeRequest(r, admin, s3_constants.ACTION_DELETE_BUCKET_POLICY))
}
