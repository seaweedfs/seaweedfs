package s3api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// An upload that sets tags needs s3:PutObjectTagging. Without that, who may upload could
// give an object the tag that a policy asks for.
func TestUploadWithTagsNeedsPutObjectTagging(t *testing.T) {
	statement := func(effect, principal, actions string) string {
		return `{"Effect":"` + effect + `",` + principal + `"Action":[` + actions + `],"Resource":"arn:aws:s3:::b/*"}`
	}
	const (
		ofBucket = `"Principal":"*",`
		upload   = `"s3:PutObject"`
		both     = `"s3:PutObject","s3:PutObjectTagging"`
		tagging  = `"s3:PutObjectTagging"`
	)
	for _, tc := range []struct {
		name         string
		actions      []string // of the identity
		bucketPolicy string
		ownPolicy    string
		want         s3err.ErrorCode
	}{
		{"the bucket policy allows the upload only", nil, statement("Allow", ofBucket, upload), "", s3err.ErrAccessDenied},
		{"the bucket policy allows both", nil, statement("Allow", ofBucket, both), "", s3err.ErrNone},
		{"the own policy allows the upload only", nil, "", statement("Allow", "", upload), s3err.ErrAccessDenied},
		{"the own policy allows both", nil, "", statement("Allow", "", both), s3err.ErrNone},
		{"one policy for each", nil, statement("Allow", ofBucket, tagging), statement("Allow", "", upload), s3err.ErrNone},
		{"the own policy denies the tags", nil, statement("Allow", ofBucket, both), statement("Deny", "", tagging), s3err.ErrAccessDenied},

		{"the action Write", []string{"Write"}, "", "", s3err.ErrNone},
		{"the action Write, and the bucket policy denies the tags", []string{"Write"}, statement("Deny", ofBucket, tagging), "", s3err.ErrAccessDenied},
		{"the action Read, and the bucket policy allows the upload only", []string{"Read"}, statement("Allow", ofBucket, upload), "", s3err.ErrAccessDenied},
		{"an administrator", []string{"Admin"}, "", "", s3err.ErrNone},
		{"an administrator, and the bucket policy denies the tags", []string{"Admin"}, statement("Deny", ofBucket, tagging), "", s3err.ErrAccessDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			iam := &IdentityAccessManagement{isAuthEnabled: true, policyEngine: NewBucketPolicyEngine()}
			bob := &iam_pb.Identity{Name: "bob", Actions: tc.actions}
			config := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{bob}}
			if tc.ownPolicy != "" {
				bob.PolicyNames = []string{"p"}
				config.Policies = []*iam_pb.Policy{{Name: "p", Content: `{"Version":"2012-10-17","Statement":[` + tc.ownPolicy + `]}`}}
			}
			require.NoError(t, iam.ReplaceS3ApiConfiguration(config))
			if tc.bucketPolicy != "" {
				require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[`+tc.bucketPolicy+`]}`))
			}
			request := func(method, query string, headers ...string) *http.Request {
				r := httptest.NewRequest(method, "/b/key?"+query, nil)
				for _, header := range headers {
					name, value, _ := strings.Cut(header, ": ")
					r.Header.Set(name, value)
				}
				return mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "key"})
			}
			const tags = "X-Amz-Tagging: class=public"
			for name, upload := range map[string]struct {
				r        *http.Request
				withTags bool
			}{
				"PutObject":               {request(http.MethodPut, "", tags), true},
				"PutObject without tags":  {request(http.MethodPut, ""), false},
				"CopyObject":              {request(http.MethodPut, "", tags, "X-Amz-Tagging-Directive: REPLACE", "X-Amz-Copy-Source: /b/src"), true},
				"CopyObject, same tags":   {request(http.MethodPut, "", tags, "X-Amz-Copy-Source: /b/src"), false},
				"CreateMultipartUpload":   {request(http.MethodPost, "uploads", tags), true},
				"UploadPart":              {request(http.MethodPut, "partNumber=1&uploadId=u", tags), false},
				"CompleteMultipartUpload": {request(http.MethodPost, "uploadId=u", tags), false},
			} {
				want := s3err.ErrNone
				if upload.withTags {
					want = tc.want
				}
				assert.Equal(t, want, iam.authorizeRequest(upload.r, iam.lookupByIdentityName("bob"), s3_constants.ACTION_WRITE), name)
			}
			if len(tc.actions) > 0 && tc.actions[0] == "Admin" {
				return // a key that the URL does not name is not checked for an administrator
			}
			assert.Equal(t, tc.want, iam.AuthorizeObjectWrite(request(http.MethodPut, "", tags), iam.lookupByIdentityName("bob"), "b", "other"), "a key that the URL does not name")
		})
	}
}
