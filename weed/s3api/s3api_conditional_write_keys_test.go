package s3api

import (
	"bytes"
	"encoding/xml"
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

// The first two policies are those of
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html,
// and the third that of .../conditional-delete-enforce.html.
const (
	onlyIfAbsentPolicy = `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*","Condition":{"Null":{"s3:if-none-match":"false"}}},
		{"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*","Condition":{"Bool":{"s3:ObjectCreationOperation":"false"}}}]}`
	onlyIfMatchPolicy = `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*"},
		{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*","Condition":{"Null":{"s3:if-match":"true"},"Bool":{"s3:ObjectCreationOperation":"true"}}}]}`
	onlyConditionalDeletesPolicy = `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Principal":"*","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::b/*","Condition":{"Null":{"s3:if-match":"false"}}}]}`
	onlyThisETagPolicy = `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Principal":"*","Action":["s3:PutObject","s3:DeleteObject"],"Resource":"arn:aws:s3:::b/*","Condition":{"StringEquals":{"S3:If-Match":"abc"}}}]}`
)

func TestPoliciesThatAskForConditionalWrites(t *testing.T) {
	for _, tc := range []struct {
		name, policy, method, query, header string
		allowed                             bool
	}{
		{"only if absent: it is", onlyIfAbsentPolicy, http.MethodPut, "", "If-None-Match: *", true},
		{"only if absent: not asked", onlyIfAbsentPolicy, http.MethodPut, "", "", false},
		{"only if absent: an ETag that no object has", onlyIfAbsentPolicy, http.MethodPut, "", `If-None-Match: "none"`, false},
		{"only if absent: start of an upload", onlyIfAbsentPolicy, http.MethodPost, "uploads", "", true},
		{"only if absent: a part", onlyIfAbsentPolicy, http.MethodPut, "partNumber=1&uploadId=u", "", true},
		{"only if absent: the end of the upload", onlyIfAbsentPolicy, http.MethodPost, "uploadId=u", "", false},
		{"only if absent: the end of the upload, conditional", onlyIfAbsentPolicy, http.MethodPost, "uploadId=u", "If-None-Match: *", true},

		{"only if it matches: it does", onlyIfMatchPolicy, http.MethodPut, "", `If-Match: "abc"`, true},
		{"only if it matches: not asked", onlyIfMatchPolicy, http.MethodPut, "", "", false},
		{"only if it matches: any object", onlyIfMatchPolicy, http.MethodPut, "", "If-Match: *", false},
		{"only if it matches: a part", onlyIfMatchPolicy, http.MethodPut, "partNumber=1&uploadId=u", "", true},
		{"only if it matches: the end of the upload", onlyIfMatchPolicy, http.MethodPost, "uploadId=u", "", false},

		{"conditional deletes: with an ETag", onlyConditionalDeletesPolicy, http.MethodDelete, "", `If-Match: "abc"`, true},
		{"conditional deletes: any object", onlyConditionalDeletesPolicy, http.MethodDelete, "", "If-Match: *", true},
		{"conditional deletes: not asked", onlyConditionalDeletesPolicy, http.MethodDelete, "", "", false},

		{"one ETag: with quotes", onlyThisETagPolicy, http.MethodPut, "", `If-Match: "abc"`, true},
		{"one ETag: without", onlyThisETagPolicy, http.MethodPut, "", "If-Match: abc", true},
		{"one ETag: another one", onlyThisETagPolicy, http.MethodPut, "", `If-Match: "abd"`, false},
		{"one ETag: or another one", onlyThisETagPolicy, http.MethodPut, "", `If-Match: "abd", "abc"`, false},
		{"one ETag: a delete", onlyThisETagPolicy, http.MethodDelete, "", `If-Match: "abc"`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, "/b/key?"+tc.query, nil)
			if name, value, found := strings.Cut(tc.header, ": "); found {
				r.Header.Set(name, value)
			}
			r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "key"})
			want := s3err.ErrAccessDenied
			if tc.allowed {
				want = s3err.ErrNone
			}

			ofBucket := &IdentityAccessManagement{isAuthEnabled: true, policyEngine: NewBucketPolicyEngine()}
			require.NoError(t, ofBucket.policyEngine.engine.SetBucketPolicy("b", tc.policy))
			bob := &Identity{Name: "bob", Account: &AccountAdmin}
			assert.Equal(t, want, ofBucket.authorizeRequest(r, bob, s3_constants.ACTION_WRITE), "as the policy of the bucket")

			ofIdentity := strings.ReplaceAll(tc.policy, `"Principal":"*",`, "")
			for _, integrated := range []bool{false, true} {
				iam := &IdentityAccessManagement{isAuthEnabled: true}
				if integrated {
					iam.SetIAMIntegration(NewS3IAMIntegration(newTestSTSIntegrationManager(t), ""))
				}
				require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
					Identities: []*iam_pb.Identity{{Name: "bob", PolicyNames: []string{"p"}}},
				}))
				require.NoError(t, iam.PutPolicy("p", ofIdentity))
				assert.Equal(t, want, iam.authorizeRequest(r, iam.lookupByIdentityName("bob"), s3_constants.ACTION_WRITE), "as a policy of the identity, IAM integration %v", integrated)
			}
		})
	}
}

// The condition on a key of DeleteObjects is its ETag in the body, and that on the source
// of a rename has a header of its own. The If-Match of the request is for neither.
func TestConditionalDeletesOfKeysThatTheRequestDoesNotName(t *testing.T) {
	const etag = "30313233343536373839616263646566" // of the keys of batchDeleteServer
	statement := `{"Effect":"Allow","Principal":"*","Action":["s3:GetObject","s3:PutObject"],"Resource":"arn:aws:s3:::b/*"},`
	policy := strings.Replace(onlyConditionalDeletesPolicy, `"Statement":[`, `"Statement":[`+statement, 1)
	s3a, _ := batchDeleteServer(t, "kept", "deleted")
	s3a.iam.isAuthEnabled = true
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.iam.policyEngine = s3a.policyEngine
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", policy))
	bob := &Identity{Name: "bob", Account: &AccountAdmin}

	body, err := xml.Marshal(DeleteObjectsRequest{Objects: []ObjectIdentifier{{Key: "kept"}, {Key: "deleted", ETag: etag}}})
	require.NoError(t, err)
	r := httptest.NewRequest(http.MethodPost, "/b?delete", bytes.NewReader(body))
	r.Header.Set("If-Match", etag)
	r = mux.SetURLVars(r, map[string]string{"bucket": "b"})
	w := httptest.NewRecorder()
	s3a.DeleteMultipleObjectsHandler(w, r.WithContext(s3_constants.SetIdentityInContext(r.Context(), bob)))
	var response DeleteObjectsResponse
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &response), w.Body.String())
	require.Len(t, response.Errors, 1, w.Body.String())
	assert.Equal(t, "kept", response.Errors[0].Key)
	assert.Equal(t, "AccessDenied", response.Errors[0].Code)
	require.Len(t, response.DeletedObjects, 1, w.Body.String())
	assert.Equal(t, "deleted", response.DeletedObjects[0].Key)

	s3a, filer, _ := routedNotificationServer(t, "")
	putObjectThroughHandler(t, s3a, "source", "same")
	putObjectThroughHandler(t, s3a, "target", "same")
	s3a.iam.isAuthEnabled = true
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.iam.policyEngine = s3a.policyEngine
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", policy))
	const ofBoth = "51037a4a37730f52c8732586d3aaa316"
	for _, tc := range []struct {
		header string
		want   int
	}{{"If-Match", http.StatusForbidden}, {s3_constants.AmzRenameSourceIfMatch, http.StatusOK}} {
		r := objectRequest(http.MethodPut, "target", "renameObject", "")
		r.Header.Set(s3_constants.AmzRenameSource, "source")
		r.Header.Set(tc.header, ofBoth)
		w := httptest.NewRecorder()
		s3a.RenameObjectHandler(w, r.WithContext(s3_constants.SetIdentityInContext(r.Context(), bob)))
		assert.Equal(t, tc.want, w.Code, "%s: %s", tc.header, w.Body.String())
		filer.mu.Lock()
		assert.Equal(t, tc.want != http.StatusOK, filer.entries["/buckets/b/source"] != nil, "%s: the source is still there", tc.header)
		filer.mu.Unlock()
	}
}
