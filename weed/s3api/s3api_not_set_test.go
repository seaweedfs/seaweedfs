package s3api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// A delete of a policy or an encryption that a bucket does not have is no error in S3, and
// an object without a retention or a legal hold has a code of its own.
func TestAnswersForWhatIsNotSet(t *testing.T) {
	filer := newStampingFiler(t)
	filer.entries["/buckets/b"].Extended = map[string][]byte{
		s3_constants.ExtAmzOwnerKey:          []byte(AccountAdmin.Id),
		s3_constants.ExtVersioningKey:        []byte(s3_constants.VersioningEnabled),
		s3_constants.ExtObjectLockEnabledKey: []byte(s3_constants.ObjectLockEnabled),
	}
	filer.entries["/buckets/b/o"] = &filer_pb.Entry{Name: "o", Attributes: &filer_pb.FuseAttributes{Mtime: 1, FileSize: 1}, Content: []byte("x")}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketRegistry = NewBucketRegistry(s3a)
	admin := &Identity{Name: "admin", Account: &AccountAdmin, Actions: []Action{s3_constants.ACTION_ADMIN}}

	for _, tc := range []struct {
		name, bucket string
		handler      http.HandlerFunc
		status       int
		code         string
	}{
		{"DeleteBucketPolicy", "b", s3a.DeleteBucketPolicyHandler, http.StatusNoContent, ""},
		{"DeleteBucketPolicy", "missing", s3a.DeleteBucketPolicyHandler, http.StatusNotFound, "NoSuchBucket"},
		{"DeleteBucketEncryption", "b", s3a.DeleteBucketEncryptionHandler, http.StatusNoContent, ""},
		{"DeleteBucketEncryption", "missing", s3a.DeleteBucketEncryptionHandler, http.StatusNotFound, "NoSuchBucket"},
		// A bucket has BucketOwnerEnforced until its ownership controls are deleted.
		{"GetBucketOwnershipControls", "b", s3a.GetBucketOwnershipControls, http.StatusOK, s3_constants.OwnershipBucketOwnerEnforced},
		{"DeleteBucketOwnershipControls", "b", s3a.DeleteBucketOwnershipControls, http.StatusNoContent, ""},
		{"GetBucketOwnershipControls", "b", s3a.GetBucketOwnershipControls, http.StatusNotFound, "OwnershipControlsNotFoundError"},
		{"DeleteBucketOwnershipControls", "b", s3a.DeleteBucketOwnershipControls, http.StatusNotFound, "OwnershipControlsNotFoundError"},
		{"DeleteBucketOwnershipControls", "missing", s3a.DeleteBucketOwnershipControls, http.StatusNotFound, "NoSuchBucket"},
		{"GetObjectRetention", "b", s3a.GetObjectRetentionHandler, http.StatusNotFound, "NoSuchObjectLockConfiguration"},
		{"GetObjectLegalHold", "b", s3a.GetObjectLegalHoldHandler, http.StatusNotFound, "NoSuchObjectLockConfiguration"},
	} {
		r := httptest.NewRequest(http.MethodGet, "/"+tc.bucket+"/o", nil)
		r = mux.SetURLVars(r, map[string]string{"bucket": tc.bucket, "object": "o"})
		r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), admin))
		r.Header.Set(s3_constants.AmzAccountId, AccountAdmin.Id)
		w := httptest.NewRecorder()
		tc.handler(w, r)
		require.Equal(t, tc.status, w.Code, "%s of %s: %s", tc.name, tc.bucket, w.Body.String())
		assert.Contains(t, w.Body.String(), tc.code, "%s of %s", tc.name, tc.bucket)
	}
}
