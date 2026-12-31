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

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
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
		limitedTo    []string // as a service account
		bucketPolicy string
		ownPolicy    string
		want         s3err.ErrorCode
	}{
		{"the bucket policy allows the upload only", nil, nil, statement("Allow", ofBucket, upload), "", s3err.ErrAccessDenied},
		{"the bucket policy allows both", nil, nil, statement("Allow", ofBucket, both), "", s3err.ErrNone},
		{"the own policy allows the upload only", nil, nil, "", statement("Allow", "", upload), s3err.ErrAccessDenied},
		{"the own policy allows both", nil, nil, "", statement("Allow", "", both), s3err.ErrNone},
		{"one policy for each", nil, nil, statement("Allow", ofBucket, tagging), statement("Allow", "", upload), s3err.ErrNone},
		{"the own policy denies the tags", nil, nil, statement("Allow", ofBucket, both), statement("Deny", "", tagging), s3err.ErrAccessDenied},

		{"the action Write", []string{"Write"}, nil, "", "", s3err.ErrNone},
		{"the action Write, and the bucket policy denies the tags", []string{"Write"}, nil, statement("Deny", ofBucket, tagging), "", s3err.ErrAccessDenied},
		{"the action Read, and the bucket policy allows the upload only", []string{"Read"}, nil, statement("Allow", ofBucket, upload), "", s3err.ErrAccessDenied},
		{"an administrator", []string{"Admin"}, nil, "", "", s3err.ErrNone},
		{"an administrator, and the bucket policy denies the tags", []string{"Admin"}, nil, statement("Deny", ofBucket, tagging), "", s3err.ErrAccessDenied},

		{"a service account for Write", []string{"Read", "Write"}, []string{"Write"}, "", "", s3err.ErrNone},
		{"a service account for Write of an administrator", []string{"Admin"}, []string{"Write"}, "", "", s3err.ErrNone},
		{"a service account for Write, and the bucket policy denies the tags", []string{"Write"}, []string{"Write"}, statement("Deny", ofBucket, tagging), "", s3err.ErrAccessDenied},
		{"a service account for Write of one whose policy allows the upload only", nil, []string{"Write"}, "", statement("Allow", "", upload), s3err.ErrAccessDenied},
		{"a service account for Write of one whose policy allows both", nil, []string{"Write"}, "", statement("Allow", "", both), s3err.ErrNone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			iam := &IdentityAccessManagement{isAuthEnabled: true}
			bob := &iam_pb.Identity{Name: "bob", Actions: tc.actions}
			config := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{bob}}
			if tc.ownPolicy != "" {
				bob.PolicyNames = []string{"p"}
				config.Policies = []*iam_pb.Policy{{Name: "p", Content: `{"Version":"2012-10-17","Statement":[` + tc.ownPolicy + `]}`}}
			}
			require.NoError(t, iam.ReplaceS3ApiConfiguration(config))
			// The policy comes into the engine with the bucket.
			load := func() {
				iam.policyEngine = NewBucketPolicyEngine()
				iam.primeBucketForIAM = func(string) s3err.ErrorCode {
					if tc.bucketPolicy != "" {
						require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[`+tc.bucketPolicy+`]}`))
					}
					return s3err.ErrNone
				}
			}
			load()
			caller := iam.lookupByIdentityName("bob")
			if tc.limitedTo != nil {
				credential := &iam_pb.Credential{AccessKey: "key", SecretKey: "secret"}
				caller = identityForServiceAccount(caller, &iam_pb.ServiceAccount{Id: "sa", ParentUser: "bob", Actions: tc.limitedTo, Credential: credential}, &Credential{AccessKey: "key", SecretKey: "secret"})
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
				assert.Equal(t, want, iam.authorizeRequest(upload.r, caller, s3_constants.ACTION_WRITE), name)
			}
			load() // without the policy again
			assert.Equal(t, tc.want, iam.AuthorizeObjectWrite(request(http.MethodPut, "", tags), caller, "b", "other"), "a key that the URL does not name")
		})
	}
}

// The conditions on the tags are about the upload as it is sent, also if that is a POST.
func TestUploadTagsConditions(t *testing.T) {
	iam := &IdentityAccessManagement{isAuthEnabled: true, policyEngine: NewBucketPolicyEngine()}
	require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*"},
		{"Effect":"Allow","Principal":"*","Action":"s3:PutObjectTagging","Resource":"arn:aws:s3:::b/*","Condition":{"StringEquals":{"s3:RequestObjectTag/class":"public","s3:RequestMethod":"POST"}}}]}`))
	bob := &Identity{Name: "bob", Account: &AccountAdmin}
	for _, tc := range []struct {
		method, query, tags string
		want                s3err.ErrorCode
	}{
		{http.MethodPost, "uploads", "class=public", s3err.ErrNone},
		{http.MethodPost, "uploads", "class=secret", s3err.ErrAccessDenied},
		{http.MethodPut, "", "class=public", s3err.ErrAccessDenied},
	} {
		r := httptest.NewRequest(tc.method, "/b/key?"+tc.query, nil)
		r.Header.Set("X-Amz-Tagging", tc.tags)
		r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "key"})
		assert.Equal(t, tc.want, iam.authorizeRequest(r, bob, s3_constants.ACTION_WRITE), "%s with %s", tc.method, tc.tags)
	}
}

// A copy stores the tags of its source unless told to replace them, so it cannot bring
// tags into a bucket whose policy does not let the caller set them.
func TestCopyWithTagsOfItsSourceNeedsPutObjectTagging(t *testing.T) {
	util_http.InitGlobalHttpClient()
	const tagKey = s3_constants.AmzObjectTaggingPrefix + "classification"
	allow := func(actions string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":[` + actions + `],"Resource":"arn:aws:s3:::vault/*"}]}`
	}
	uploadOnly := allow(`"s3:GetObject","s3:PutObject"`)
	denyTags := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:PutObjectTagging","Resource":"arn:aws:s3:::vault/*"}]}`
	for _, tc := range []struct {
		name, policy, source string
		actions              []Action
		replace              bool
		wantCode             int
		wantTag              string
	}{
		{name: "upload only", policy: uploadOnly, source: "tagged", wantCode: http.StatusForbidden},
		{name: "upload only, source without tags", policy: uploadOnly, source: "plain", wantCode: http.StatusOK},
		{name: "upload only, tags dropped", policy: uploadOnly, source: "tagged", replace: true, wantCode: http.StatusOK},
		{name: "both", policy: allow(`"s3:GetObject","s3:PutObject","s3:PutObjectTagging"`), source: "tagged", wantCode: http.StatusOK, wantTag: "public"},
		{name: "the action Write", source: "tagged", actions: []Action{"Read", "Write"}, wantCode: http.StatusOK, wantTag: "public"},
		{name: "the action Write, and the policy denies the tags", policy: denyTags, source: "tagged", actions: []Action{"Read", "Write"}, wantCode: http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filer := &ambiguousPutFiler{volume: startFakeVolumeServer(t), apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/vault/tagged": taggedEntry("tagged", "public"),
				"/buckets/vault/plain":  taggedEntry("plain", ""),
			}}
			addr := startFakeFiler(t, filer)
			s3a := newPutTestServer(t, addr)
			s3a.policyEngine = NewBucketPolicyEngine()
			s3a.iam = &IdentityAccessManagement{isAuthEnabled: true, policyEngine: s3a.policyEngine}
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("vault", &BucketConfig{Name: "vault"})
			s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
			if tc.policy != "" {
				require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("vault", tc.policy))
			}
			bob := &Identity{Name: "bob", Account: &AccountAdmin, Actions: tc.actions}

			r := httptest.NewRequest(http.MethodPut, "/vault/copy", nil)
			r.Header.Set("X-Amz-Copy-Source", "/vault/"+tc.source)
			if tc.replace {
				r.Header.Set(s3_constants.AmzObjectTaggingDirective, DirectiveReplace)
			}
			r = mux.SetURLVars(r, map[string]string{"bucket": "vault", "object": "copy"})
			r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), bob))
			require.Equal(t, s3err.ErrNone, s3a.iam.authorizeRequest(r, bob, s3_constants.ACTION_WRITE))
			rec := httptest.NewRecorder()
			s3a.CopyObjectHandler(rec, r)

			require.Equal(t, tc.wantCode, rec.Code, rec.Body.String())
			filer.mu.Lock()
			defer filer.mu.Unlock()
			copied := filer.entries["/buckets/vault/copy"]
			if tc.wantCode != http.StatusOK {
				require.Nil(t, copied)
				return
			}
			require.NotNil(t, copied)
			assert.Equal(t, tc.wantTag, string(copied.Extended[tagKey]))
		})
	}
}
