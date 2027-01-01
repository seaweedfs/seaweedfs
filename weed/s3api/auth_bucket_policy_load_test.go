package s3api

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
)

const policyLoadBucket = "team-1"

// newPolicyLoadTestServer has a bucket that is not loaded yet, whose policy on
// the filer denies everything to everybody.
func newPolicyLoadTestServer(t *testing.T) *S3ApiServer {
	s3a, filer := newAnonymousReadTestServer(t)
	s3a.iam.primeBucketForIAM = func(bucket string) s3err.ErrorCode {
		_, code := s3a.getBucketConfig(bucket)
		return code
	}
	filer.entries["/buckets/"+policyLoadBucket] = &filer_pb.Entry{
		Name: policyLoadBucket, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{},
		Extended: map[string][]byte{
			BUCKET_POLICY_METADATA_KEY: []byte(`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",
				"Action":"s3:*","Resource":["arn:aws:s3:::team-1","arn:aws:s3:::team-1/*"]}]}`),
			s3_constants.ExtOwnershipKey: []byte(s3_constants.OwnershipObjectWriter),
			s3_constants.ExtAmzAclKey:    anonymousReadGrant(s3_constants.PermissionRead),
		},
	}
	return s3a
}

func policyLoadRequest(method, bucket, object, query string) *http.Request {
	r := httptest.NewRequest(method, "/"+url.PathEscape(bucket)+"/"+object+"?"+query, nil)
	return mux.SetURLVars(r, map[string]string{"bucket": bucket, "object": object})
}

// The policy of a bucket is loaded before the first request on it is decided.
func TestAuthorizeRequestLoadsBucketPolicy(t *testing.T) {
	bob := &Identity{Name: "bob", Account: &Account{Id: "bob"}, Actions: []Action{"Admin:team-*"}}
	for _, tc := range []struct {
		name, method, object, query string
		action                      Action
	}{
		{"PutBucketPolicy", http.MethodPut, "", "policy", s3_constants.ACTION_PUT_BUCKET_POLICY},
		{"DeleteBucket", http.MethodDelete, "", "", s3_constants.ACTION_DELETE_BUCKET},
		{"ListObjects", http.MethodGet, "", "prefix=a/", s3_constants.ACTION_LIST},
		{"ListMultipartUploads", http.MethodGet, "", "uploads", s3_constants.ACTION_READ},
		{"GetObject", http.MethodGet, "key", "", s3_constants.ACTION_READ},
		{"DeleteObject", http.MethodDelete, "key", "", s3_constants.ACTION_WRITE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a := newPolicyLoadTestServer(t)
			authorize := func(bucket string) s3err.ErrorCode {
				return s3a.iam.authorizeRequest(policyLoadRequest(tc.method, bucket, tc.object, tc.query), bob, tc.action)
			}

			assert.Equal(t, s3err.ErrAccessDenied, authorize(policyLoadBucket), "the first request")
			assert.Equal(t, s3err.ErrNone, authorize("team-missing"), "no bucket, no policy")
			assert.Equal(t, s3err.ErrNone, authorize("team-\xff"), "a name that no bucket can have")
		})
	}
}
