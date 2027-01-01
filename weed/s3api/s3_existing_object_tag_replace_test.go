package s3api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

func tagDenyServer(t *testing.T, versioning, action string) (*S3ApiServer, *stampingFiler) {
	t.Helper()
	s3a, filer, _ := routedNotificationServer(t, versioning)
	s3a.iam.isAuthEnabled = true
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.iam.policyEngine = s3a.policyEngine
	s3a.iam.objectEntryForPolicy = s3a.objectEntryForPolicy
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{
		"Effect":"Deny","Principal":"*","Action":"`+action+`","Resource":"arn:aws:s3:::b/*",
		"Condition":{"StringEquals":{"s3:ExistingObjectTag/protected":"true"}}}]}`))
	return s3a, filer
}

func asTagDenyWriter(r *http.Request) *http.Request {
	r.Header.Set(s3_constants.AmzAccountId, "writer") // as Auth does
	return r.WithContext(s3_constants.SetIdentityInContext(r.Context(), &Identity{
		Name: "writer", Account: &Account{Id: "writer"},
		Actions: []Action{"Read:b", "Write:b", "BypassGovernanceRetention:b", "PutObjectRetention:b"},
	}))
}

// putAsTagDenyWriter returns the version id of the object it stores.
func putAsTagDenyWriter(t *testing.T, s3a *S3ApiServer, object string) string {
	t.Helper()
	w := httptest.NewRecorder()
	s3a.PutObjectHandler(w, asTagDenyWriter(objectRequest(http.MethodPut, object, "", "content")))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	return w.Header().Get("x-amz-version-id")
}

func (f *stampingFiler) setExtended(path string, values map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.entries[path].Extended == nil {
		f.entries[path].Extended = map[string][]byte{}
	}
	for key, value := range values {
		f.entries[path].Extended[key] = []byte(value)
	}
}

func (f *stampingFiler) entry(path string) *filer_pb.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.entries[path]
}

// A rename replaces what is stored at its destination, as a PUT there does.
func TestRenameDestinationHonorsExistingObjectTagDeny(t *testing.T) {
	s3a, filer := tagDenyServer(t, "", "s3:PutObject")
	for _, key := range []string{"source", "protected", "plain"} {
		putAsTagDenyWriter(t, s3a, key)
	}
	filer.setExtended("/buckets/b/protected", map[string]string{s3_constants.AmzObjectTaggingPrefix + "protected": "true"})
	protected := filer.entry("/buckets/b/protected")

	rename := func(source, destination string) *httptest.ResponseRecorder {
		r := objectRequest(http.MethodPut, destination, "renameObject", "")
		r.Header.Set(s3_constants.AmzRenameSource, source)
		w := httptest.NewRecorder()
		s3a.RenameObjectHandler(w, asTagDenyWriter(r))
		return w
	}
	w := rename("source", "protected")
	require.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
	require.Same(t, protected, filer.entry("/buckets/b/protected"))
	require.NotNil(t, filer.entry("/buckets/b/source"))

	for _, destination := range []string{"plain", "fresh"} {
		w = rename("source", destination)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Nil(t, filer.entry("/buckets/b/source"))
		putAsTagDenyWriter(t, s3a, "source")
	}
}
