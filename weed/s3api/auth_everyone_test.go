package s3api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// An anonymous request may do what the policy of the bucket allows everyone, and nothing
// else, also if no identity is configured for such requests.
func TestAnonymousRequestAllowedByBucketPolicy(t *testing.T) {
	const allowUploads = `{"Effect":"Allow","Principal":"*","Action":["s3:PutObject","s3:GetObjectTagging"],"Resource":"arn:aws:s3:::drop/in/*"}`
	newIAM := func(statements ...string) *IdentityAccessManagement {
		iam := &IdentityAccessManagement{isAuthEnabled: true, policyEngine: NewBucketPolicyEngine()}
		require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("drop", `{"Version":"2012-10-17","Statement":[`+strings.Join(statements, ",")+`]}`))
		return iam
	}
	uploads := newIAM(allowUploads,
		`{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::drop/in/locked"}`,
		`{"Effect":"Allow","Principal":"*","Action":["s3:GetBucketPolicy","s3:PutBucketPolicy","s3:GetBucketVersioning"],"Resource":"arn:aws:s3:::drop"}`)
	disabled := newIAM(allowUploads)
	disabled.identityAnonymous = &Identity{Name: s3_constants.AccountAnonymousId, Account: &AccountAnonymous, Disabled: true}
	toOneUser := newIAM(strings.Replace(allowUploads, `"*"`, `{"AWS":"arn:aws:iam::000000000000:user/bob"}`, 1))

	for _, tc := range []struct {
		name           string
		iam            *IdentityAccessManagement
		method, target string
		action         Action
		header         string
		want           int
	}{
		{"upload", uploads, http.MethodPut, "/drop/in/file", s3_constants.ACTION_WRITE, "", http.StatusOK},
		{"upload with a trailing checksum", uploads, http.MethodPut, "/drop/in/file", s3_constants.ACTION_WRITE, "X-Amz-Content-Sha256: " + streamingUnsignedPayload, http.StatusOK},
		{"multipart upload", uploads, http.MethodPost, "/drop/in/file?uploads", s3_constants.ACTION_WRITE, "", http.StatusOK},
		{"tags", uploads, http.MethodGet, "/drop/in/file?tagging", s3_constants.ACTION_READ, "", http.StatusOK},
		{"configuration of the bucket", uploads, http.MethodGet, "/drop?versioning", s3_constants.ACTION_READ, "", http.StatusOK},

		{"another folder", uploads, http.MethodPut, "/drop/out/file", s3_constants.ACTION_WRITE, "", http.StatusForbidden},
		{"another action", uploads, http.MethodDelete, "/drop/in/file", s3_constants.ACTION_WRITE, "", http.StatusForbidden},
		{"another bucket", uploads, http.MethodPut, "/other/in/file", s3_constants.ACTION_WRITE, "", http.StatusForbidden},
		{"a denied key", uploads, http.MethodPut, "/drop/in/locked", s3_constants.ACTION_WRITE, "", http.StatusForbidden},
		{"reading the policy", uploads, http.MethodGet, "/drop?policy", s3_constants.ACTION_READ, "", http.StatusForbidden},
		{"replacing the policy", uploads, http.MethodPut, "/drop?policy", s3_constants.ACTION_PUT_BUCKET_POLICY, "", http.StatusForbidden},
		{"a signature that is wrong", uploads, http.MethodPut, "/drop/in/file", s3_constants.ACTION_WRITE, "Authorization: AWS4-HMAC-SHA256 Credential=nobody/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=0", http.StatusForbidden},
		{"a policy for one user", toOneUser, http.MethodPut, "/drop/in/file", s3_constants.ACTION_WRITE, "", http.StatusForbidden},
		{"anonymous access disabled", disabled, http.MethodPut, "/drop/in/file", s3_constants.ACTION_WRITE, "", http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.target, nil)
			req.Header.Set("X-Amz-Date", time.Now().UTC().Format(iso8601Format))
			if name, value, found := strings.Cut(tc.header, ": "); found {
				req.Header.Set(name, value)
			}
			bucket, object, _ := strings.Cut(strings.TrimPrefix(req.URL.Path, "/"), "/")
			req = mux.SetURLVars(req, map[string]string{"bucket": bucket, "object": object})
			rec := httptest.NewRecorder()
			tc.iam.Auth(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, s3_constants.AccountAnonymousId, s3_constants.GetIdentityNameFromContext(r))
				assert.False(t, (&S3ApiServer{iam: tc.iam}).isUserAdmin(r))
			}, tc.action)(rec, req)
			assert.Equal(t, tc.want, rec.Code, rec.Body.String())
		})
	}
}

// A group can still list the anonymous identity after its removal. Its policies are for
// that identity, and not for everyone.
func TestAnonymousRequestWithoutIdentityHasNoGroups(t *testing.T) {
	config := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read"), {Name: s3_constants.AccountAnonymousId}},
		Policies:   []*iam_pb.Policy{{Name: "all", Content: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`}},
		Groups:     []*iam_pb.Group{{Name: "g", Members: []string{s3_constants.AccountAnonymousId}, PolicyNames: []string{"all"}}},
	}
	iam := &IdentityAccessManagement{isAuthEnabled: true, policyEngine: NewBucketPolicyEngine()}
	require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("drop", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::drop/*"}]}`))
	for _, want := range []int{http.StatusOK, http.StatusForbidden} {
		require.NoError(t, iam.ReplaceS3ApiConfiguration(config))
		req := mux.SetURLVars(httptest.NewRequest(http.MethodDelete, "/drop/file", nil), map[string]string{"bucket": "drop", "object": "file"})
		rec := httptest.NewRecorder()
		iam.Auth(func(http.ResponseWriter, *http.Request) {}, s3_constants.ACTION_WRITE)(rec, req)
		assert.Equal(t, want, rec.Code, "%d identities", len(config.Identities))
		config.Identities = config.Identities[:1]
	}
}

// The end of the policy ends the requests that it allowed to everyone, and no other
// change does. Those are requests that authentication admits, so not reads of an object,
// which the handler authorizes on the object.
func TestAbortAnonymousRequestsOfARemovedPolicy(t *testing.T) {
	iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Read"))
	iam.policyEngine = NewBucketPolicyEngine()
	for _, bucket := range []string{"bkt", "other"} {
		require.NoError(t, iam.policyEngine.engine.SetBucketPolicy(bucket,
			`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObjectTagging","Resource":"arn:aws:s3:::`+bucket+`/*"}]}`))
	}
	started := make(chan struct{}, 2)
	base := serveRevokeS3(t, started, authRead(iam))
	revoked := download(t, base+"/bkt/object?tagging", "", "")
	kept := download(t, base+"/other/object?tagging", "", "")
	waitStarted(t, started, 2)

	require.NoError(t, iam.policyEngine.DeleteBucketPolicy("bkt"))
	iam.revalidateInFlight()

	assert.Error(t, downloadResult(t, revoked, time.Second), "the policy that allowed it is gone")
	assert.NoError(t, downloadResult(t, kept, 5*time.Second), "its policy still allows it")
}
