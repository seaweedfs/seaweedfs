package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const policyLoadBucket = "team-1"

// newPolicyLoadTestServer has a bucket that is not loaded yet, whose policy on
// the filer denies everything to everybody.
func newPolicyLoadTestServer(t *testing.T) (*S3ApiServer, *anonymousReadFiler) {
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
	return s3a, filer
}

func (f *anonymousReadFiler) failLookups(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lookupErr = err
}

func policyLoadRequest(method, bucket, object, query string) *http.Request {
	r := httptest.NewRequest(method, "/"+url.PathEscape(bucket)+"/"+object+"?"+query, nil)
	return mux.SetURLVars(r, map[string]string{"bucket": bucket, "object": object})
}

// The policy of a bucket is loaded before the first request on it is decided,
// and a request whose policy cannot be read is not decided without it.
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
			s3a, filer := newPolicyLoadTestServer(t)
			authorize := func(bucket string) s3err.ErrorCode {
				return s3a.iam.authorizeRequest(policyLoadRequest(tc.method, bucket, tc.object, tc.query), bob, tc.action)
			}

			filer.failLookups(status.Error(codes.Unavailable, "filer is away"))
			assert.Equal(t, s3err.ErrInternalError, authorize(policyLoadBucket), "the filer does not answer")
			filer.failLookups(nil)
			assert.Equal(t, s3err.ErrAccessDenied, authorize(policyLoadBucket), "the filer is back")
			assert.Equal(t, s3err.ErrNone, authorize("team-missing"), "no bucket, no policy")
			assert.Equal(t, s3err.ErrNone, authorize("team-\xff"), "a name that no bucket can have")
		})
	}
}

// What the IAM integration decides about a bucket needs its policy, too.
func TestAuthorizeWithIAMStopsWhenTheBucketDoesNotLoad(t *testing.T) {
	iam, identity := newNativeFloorTestIAM(t)
	iam.primeBucketForIAM = func(string) s3err.ErrorCode { return s3err.ErrInternalError }
	assert.Equal(t, s3err.ErrInternalError, iam.VerifyActionPermission(putObjectRequest(), identity, s3_constants.ACTION_WRITE, "mybucket", "file.txt"))
	assert.Equal(t, s3err.ErrNone, iam.VerifyActionPermission(putObjectRequest(), identity, "iam:GetUser", "arn:aws:iam::111122223333:user/admin", ""), "not about a bucket")

	iam.primeBucketForIAM = func(string) s3err.ErrorCode { return s3err.ErrNoSuchBucket }
	assert.Equal(t, s3err.ErrNone, iam.VerifyActionPermission(putObjectRequest(), identity, s3_constants.ACTION_WRITE, "mybucket", "file.txt"))
}

// ListBuckets fails when it cannot tell whether a bucket is visible. Leaving
// the bucket out would look as if it was deleted.
func TestListBucketsFailsWhenABucketDoesNotLoad(t *testing.T) {
	iam, identity := newNativeFloorTestIAM(t)
	identity.Actions = []Action{s3_constants.ACTION_LIST}
	iam.isAuthEnabled = true
	s3a := newPutTestServer(t, startFakeFiler(t, &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{
		"/buckets/team-1": {Name: "team-1", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
	}}))
	s3a.iam = iam
	r := httptest.NewRequest(http.MethodGet, "/", nil)

	iam.primeBucketForIAM = func(string) s3err.ErrorCode { return s3err.ErrNone }
	_, _, err := s3a.scanVisibleBuckets(r, identity, "", "", 10)
	require.NoError(t, err)

	iam.primeBucketForIAM = func(string) s3err.ErrorCode { return s3err.ErrInternalError }
	_, _, err = s3a.scanVisibleBuckets(r, identity, "", "", 10)
	assert.Error(t, err)
}

// The owner index has the buckets of the identity itself. One that an action
// names is read to list it, and is left out only if it does not exist.
func TestListBucketsFromOwnerIndexFailsWhenABucketDoesNotLoad(t *testing.T) {
	filer := &ambiguousPutFiler{
		entries: map[string]*filer_pb.Entry{
			"/buckets/team-1": {Name: "team-1", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
		},
		lookupErr:     status.Error(codes.Unavailable, "filer is away"),
		lookupFailKey: "/buckets/team-1",
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	s3a.iam = &IdentityAccessManagement{isAuthEnabled: true}
	bob := &Identity{Name: "bob", Account: &Account{Id: "bob"}, Actions: []Action{"List:team-1", "List:team-missing"}}
	list := func() ([]ListAllMyBucketsEntry, error) {
		buckets, _, err := s3a.listBucketsFromOwnerIndex(httptest.NewRequest(http.MethodGet, "/", nil), bob, []string{"team-1", "team-missing"}, "", "", 10)
		return buckets, err
	}

	_, err := list()
	assert.Error(t, err, "the filer does not answer")

	filer.mu.Lock()
	filer.lookupErr = nil
	filer.mu.Unlock()
	buckets, err := list()
	require.NoError(t, err, "the filer is back")
	require.Len(t, buckets, 1)
	assert.Equal(t, "team-1", buckets[0].Name)
}

// What an ACL grants to everybody does not count while the policy of the
// bucket, which can deny it, is not known.
func TestPublicReadLoadsBucketPolicy(t *testing.T) {
	s3a, filer := newPolicyLoadTestServer(t)
	list := func() int {
		rr := httptest.NewRecorder()
		s3a.AuthWithPublicRead(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }, s3_constants.ACTION_LIST)(
			rr, policyLoadRequest(http.MethodGet, policyLoadBucket, "", "list-type=2"))
		return rr.Code
	}
	probe := func() s3err.ErrorCode {
		return s3a.authorizeAnonymousBucketList(policyLoadRequest(http.MethodGet, policyLoadBucket, "key", ""), policyLoadBucket)
	}

	missingKey := func() int {
		rr := httptest.NewRecorder()
		r := policyLoadRequest(http.MethodGet, policyLoadBucket, "key", "")
		s3a.writeAnonymousAwareNotFound(rr, r.WithContext(context.WithValue(r.Context(), anonymousObjectReadContextKey{}, true)), policyLoadBucket, s3err.ErrNoSuchKey)
		return rr.Code
	}

	filer.failLookups(status.Error(codes.Unavailable, "filer is away"))
	assert.Equal(t, http.StatusInternalServerError, list())
	assert.Equal(t, s3err.ErrInternalError, probe())
	assert.Equal(t, http.StatusInternalServerError, missingKey())
	filer.failLookups(nil)
	assert.Equal(t, s3err.ErrAccessDenied, probe(), "the first to ask for the bucket")
	assert.Equal(t, http.StatusForbidden, list())
	assert.Equal(t, http.StatusForbidden, missingKey())
}
