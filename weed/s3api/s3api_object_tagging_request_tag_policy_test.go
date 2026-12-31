package s3api

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

const requestTagDenyPolicy = `{
	"Version": "2012-10-17",
	"Statement": [
		{"Effect": "Allow", "Principal": "*", "Action": "s3:*", "Resource": ["arn:aws:s3:::b", "arn:aws:s3:::b/*"]},
		{"Effect": "Deny", "Principal": "*", "Action": "s3:PutObjectTagging", "Resource": "arn:aws:s3:::b/*",
			"Condition": {"StringEquals": {"s3:RequestObjectTag/classification": "public"}}},
		{"Effect": "Deny", "Principal": "*", "Action": "s3:PutObjectTagging", "Resource": "arn:aws:s3:::b/*",
			"Condition": {"ForAnyValue:StringEquals": {"s3:RequestObjectTagKeys": "exempt"}}}
	]
}`

func tagSetBody(key, value string) string {
	return fmt.Sprintf("<Tagging><TagSet><Tag><Key>%s</Key><Value>%s</Value></Tag></TagSet></Tagging>", key, value)
}

// PutObjectTagging carries its tags in the body, and a bucket policy's
// s3:RequestObjectTag conditions apply to them as they do to X-Amz-Tagging.
func TestPutObjectTaggingHonorsRequestObjectTagDeny(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningSuspended} {
		t.Run("versioning="+versioning, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, versioning)
			s3a.policyEngine = NewBucketPolicyEngine()
			require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", requestTagDenyPolicy))
			filer.mu.Lock()
			filer.entries["/buckets/b/o"] = objectWithData("3,0100000001", "e1", "owner")
			filer.entries["/buckets/b/o"].Extended[S3TAG_PREFIX+"classification"] = []byte("secret")
			filer.mu.Unlock()
			identity := &Identity{Name: "tagger", PrincipalArn: "arn:aws:iam::123456789012:user/tagger"}
			put := func(body string) int {
				return sendInBucketB(s3a, identity, http.MethodPut, "/b/o?tagging", body, nil, func(s3a *S3ApiServer, w http.ResponseWriter, r *http.Request) {
					s3a.iam.Auth(s3a.PutObjectTaggingHandler, s3_constants.ACTION_TAGGING)(w, r)
				}).Code
			}
			classification := func() string {
				filer.mu.Lock()
				defer filer.mu.Unlock()
				return string(filer.entries["/buckets/b/o"].Extended[S3TAG_PREFIX+"classification"])
			}

			require.Equal(t, http.StatusForbidden, put(tagSetBody("classification", "public")))
			require.Equal(t, http.StatusForbidden, put(tagSetBody("exempt", "yes")))
			require.Equal(t, "secret", classification())

			require.Equal(t, http.StatusOK, put(tagSetBody("classification", "internal")))
			require.Equal(t, "internal", classification())
		})
	}
}
