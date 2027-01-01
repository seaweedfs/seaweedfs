package s3api

import (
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
