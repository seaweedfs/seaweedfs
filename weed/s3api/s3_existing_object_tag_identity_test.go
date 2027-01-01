package s3api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	identityTagBucket    = "tag-bucket"
	identityTagAccessKey = "LOCALIDTAGKEY0000001"
	identityTagSecretKey = "local-id-tag-secret-for-loopback-only"
)

func statusTags(value string) map[string][]byte {
	return map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "status": []byte(value)}
}

var identityTagObjects = map[string]map[string][]byte{
	"private.txt":  statusTags("private"),
	"public.txt":   statusTags("public"),
	"untagged.txt": nil,
}

// identityTagStatements are attached to the caller; there is no bucket policy.
var identityTagStatements = map[string]struct {
	statements string
	want       map[string]s3err.ErrorCode
}{
	"Deny StringEquals": {
		`{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::tag-bucket/*"},
		 {"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::tag-bucket/*",
		  "Condition":{"StringEquals":{"s3:ExistingObjectTag/status":"private"}}}`,
		map[string]s3err.ErrorCode{"private.txt": s3err.ErrAccessDenied, "public.txt": s3err.ErrNone, "untagged.txt": s3err.ErrNone},
	},
	"Allow StringEquals": {
		`{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::tag-bucket/*",
		  "Condition":{"StringEquals":{"s3:ExistingObjectTag/status":"public"}}}`,
		map[string]s3err.ErrorCode{"private.txt": s3err.ErrAccessDenied, "public.txt": s3err.ErrNone, "untagged.txt": s3err.ErrAccessDenied},
	},
	"Allow StringNotEquals": {
		`{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::tag-bucket/*",
		  "Condition":{"StringNotEquals":{"s3:ExistingObjectTag/status":"private"}}}`,
		map[string]s3err.ErrorCode{"private.txt": s3err.ErrAccessDenied, "public.txt": s3err.ErrNone, "untagged.txt": s3err.ErrNone},
	},
}

func newIdentityTagIAM(t *testing.T, statements string) *IdentityAccessManagement {
	t.Helper()
	iam := &IdentityAccessManagement{hashes: make(map[string]*sync.Pool), hashCounters: make(map[string]*int32)}
	require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{
			Name:        "reader",
			PolicyNames: []string{"reader-policy"},
			Credentials: []*iam_pb.Credential{{AccessKey: identityTagAccessKey, SecretKey: identityTagSecretKey}},
		}},
		Policies: []*iam_pb.Policy{{Name: "reader-policy", Content: `{"Version":"2012-10-17","Statement":[` + statements + `]}`}},
	}))
	iam.objectEntryForPolicy = func(r *http.Request, bucket, object string) (map[string][]byte, bool) {
		extended, found := identityTagObjects[strings.TrimPrefix(object, "/")]
		return extended, found && bucket == identityTagBucket
	}
	return iam
}

func identityTagRequest(t *testing.T, method, key string) *http.Request {
	t.Helper()
	req := mustNewRequest(method, "http://127.0.0.1:9000/"+identityTagBucket+"/"+key, 0, nil, t)
	require.NoError(t, signRequestV4(req, identityTagAccessKey, identityTagSecretKey))
	object, _, _ := strings.Cut(key, "?")
	return mux.SetURLVars(req, map[string]string{"bucket": identityTagBucket, "object": object})
}

// The caller's attached policies decide s3:ExistingObjectTag on the tags the
// object has, as AWS does, with or without a bucket policy.
func TestAttachedPolicyDecidesExistingObjectTagOnObjectTags(t *testing.T) {
	for name, tc := range identityTagStatements {
		for _, withBucketPolicy := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s bucketPolicy=%v", name, withBucketPolicy), func(t *testing.T) {
				iam := newIdentityTagIAM(t, tc.statements)
				if withBucketPolicy {
					iam.policyEngine = NewBucketPolicyEngine()
					require.NoError(t, iam.policyEngine.engine.SetBucketPolicy(identityTagBucket, `{"Version":"2012-10-17","Statement":[{
						"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+identityTagBucket+`/never/*"}]}`))
				}
				reader := iam.lookupByIdentityName("reader")
				require.NotNil(t, reader)
				for key, want := range tc.want {
					req := identityTagRequest(t, http.MethodGet, key)
					_, got := iam.authRequest(req, s3_constants.ACTION_READ)
					assert.Equal(t, want, got, key)
					assert.Equal(t, want, iam.AuthorizeCopySource(req, reader, identityTagBucket, key, ""), "copy source %s", key)
				}
			})
		}
	}
}

// A bucket policy Allow does not override a Deny on the tags in the caller's
// own policies.
func TestBucketAllowKeepsIdentityExistingObjectTagDeny(t *testing.T) {
	iam := newIdentityTagIAM(t, identityTagStatements["Deny StringEquals"].statements)
	iam.policyEngine = NewBucketPolicyEngine()
	require.NoError(t, iam.policyEngine.engine.SetBucketPolicy(identityTagBucket, `{"Version":"2012-10-17","Statement":[{
		"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+identityTagBucket+`/*"}]}`))
	for key, want := range identityTagStatements["Deny StringEquals"].want {
		_, got := iam.authRequest(identityTagRequest(t, http.MethodGet, key), s3_constants.ACTION_READ)
		assert.Equal(t, want, got, key)
	}
}

// Policies that do not look at the tags cost no entry lookup.
func TestIdentityPolicyWithoutExistingObjectTagSkipsEntryLookup(t *testing.T) {
	iam := newIdentityTagIAM(t, `{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::tag-bucket/*"},
		{"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::tag-bucket/other/*",
		 "Condition":{"StringEquals":{"s3:ExistingObjectTag/status":"private"}}}`)
	lookups := 0
	iam.objectEntryForPolicy = func(*http.Request, string, string) (map[string][]byte, bool) {
		lookups++
		return nil, true
	}
	_, got := iam.authRequest(identityTagRequest(t, http.MethodGet, "private.txt"), s3_constants.ACTION_READ)
	assert.Equal(t, s3err.ErrNone, got)
	assert.Zero(t, lookups)
}

// The tags can change between the check at the door and the read; the
// handler decides the caller's policies again on the entry it serves.
func TestRecheckDecidesIdentityPolicyOnServedObjectTags(t *testing.T) {
	iam := newIdentityTagIAM(t, identityTagStatements["Deny StringEquals"].statements)
	s3a := &S3ApiServer{iam: iam}

	req := identityTagRequest(t, http.MethodGet, "public.txt")
	ctx, _ := policy_engine.WithObjectTagUse(req.Context())
	req = req.WithContext(ctx)
	identity, got := iam.authRequest(req, s3_constants.ACTION_READ)
	require.Equal(t, s3err.ErrNone, got)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), identity))

	assert.Equal(t, s3err.ErrNone, s3a.recheckPolicyWithObjectEntry(req, identityTagBucket, "public.txt", string(s3_constants.ACTION_READ), statusTags("public"), "test"))
	assert.Equal(t, s3err.ErrAccessDenied, s3a.recheckPolicyWithObjectEntry(req, identityTagBucket, "public.txt", string(s3_constants.ACTION_READ), statusTags("private"), "test"))
}

// A table catalog decides on the tags of the entry that it has read, whose
// request carries no note of its own.
func TestMayReadEntryDecidesOnTheTagsOfTheEntry(t *testing.T) {
	iam := newIdentityTagIAM(t, identityTagStatements["Deny StringEquals"].statements)
	iam.isAuthEnabled = true
	s3a := &S3ApiServer{iam: iam}
	req := identityTagRequest(t, http.MethodGet, "public.txt")
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), iam.lookupByIdentityName("reader")))

	assert.True(t, s3a.MayReadEntry(req, identityTagBucket, "public.txt", statusTags("public")))
	assert.False(t, s3a.MayReadEntry(req, identityTagBucket, "public.txt", statusTags("private")))
}

// Policies evaluated through the IAM integration decide on the tags too.
func TestIAMIntegrationPolicyDecidesExistingObjectTagOnObjectTags(t *testing.T) {
	for name, tc := range identityTagStatements {
		t.Run(name, func(t *testing.T) {
			mgr := newTestIAMManager(t)
			var doc policy.PolicyDocument
			require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[`+tc.statements+`]}`), &doc))
			require.NoError(t, mgr.CreatePolicy(context.Background(), "", "reader-policy", &doc))
			iam := newIdentityTagIAM(t, tc.statements)
			iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))
			reader := iam.lookupByIdentityName("reader")
			require.NotNil(t, reader)
			reader.PrincipalArn = "arn:aws:iam::111122223333:user/reader"
			for key, want := range tc.want {
				req := identityTagRequest(t, http.MethodGet, key)
				assert.Equal(t, want, iam.AuthorizeCopySource(req, reader, identityTagBucket, key, ""), key)
			}
		})
	}
}

// By an Allow in the caller's own policy or in the bucket's, a tag lets the
// caller read or delete an object, not replace it. It can keep the caller from
// any of these.
func TestAllowOnObjectTagsDoesNotGrantPutObject(t *testing.T) {
	const (
		public  = `"Condition":{"StringEquals":{"s3:ExistingObjectTag/status":"public"}}`
		private = `"Condition":{"StringEquals":{"s3:ExistingObjectTag/status":"private"}}`
		objects = `"Resource":"arn:aws:s3:::` + identityTagBucket + `/*"`
	)
	denied, allowed := s3err.ErrAccessDenied, s3err.ErrNone
	for name, tc := range map[string]struct {
		own, bucket string
		want        map[string][2]s3err.ErrorCode // public.txt, private.txt
	}{
		"own Allow": {
			own:  `{"Effect":"Allow","Action":"s3:*",` + objects + `,` + public + `}`,
			want: map[string][2]s3err.ErrorCode{http.MethodGet: {allowed, denied}, http.MethodPut: {denied, denied}, http.MethodDelete: {allowed, denied}},
		},
		"Allow of the bucket": {
			own:    `{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::other/*"}`,
			bucket: `{"Effect":"Allow","Principal":"*","Action":"s3:*",` + objects + `,` + public + `}`,
			want:   map[string][2]s3err.ErrorCode{http.MethodGet: {allowed, denied}, http.MethodPut: {denied, denied}, http.MethodDelete: {allowed, denied}},
		},
		"negated Allow of the bucket": {
			own:    `{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::other/*"}`,
			bucket: `{"Effect":"Allow","Principal":"*","Action":"s3:*",` + objects + `,` + strings.ReplaceAll(private, "StringEquals", "StringNotEquals") + `}`,
			want:   map[string][2]s3err.ErrorCode{http.MethodGet: {allowed, denied}, http.MethodPut: {allowed, denied}, http.MethodDelete: {allowed, denied}},
		},
		"own Allow with a Deny on the tags": {
			own: `{"Effect":"Allow","Action":["s3:PutObject","s3:DeleteObject"],` + objects + `,` + public + `},
				{"Effect":"Deny","Action":"s3:*",` + objects + `,` + private + `}`,
			want: map[string][2]s3err.ErrorCode{http.MethodPut: {denied, denied}, http.MethodDelete: {allowed, denied}},
		},
		"own Allow with a tag as a variable": {
			own: `{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::` + identityTagBucket + `/${s3:ExistingObjectTag/status}.txt",
					"Condition":{"StringEqualsIfExists":{"s3:ExistingObjectTag/status":"public"}}},
				{"Effect":"Deny","Action":"s3:*",` + objects + `,` + private + `}`,
			want: map[string][2]s3err.ErrorCode{http.MethodPut: {denied, denied}},
		},
		"Deny on the tags": {
			own: `{"Effect":"Allow","Action":"s3:*",` + objects + `},
				{"Effect":"Deny","Action":"s3:*",` + objects + `,` + private + `}`,
			want: map[string][2]s3err.ErrorCode{http.MethodGet: {allowed, denied}, http.MethodPut: {allowed, denied}, http.MethodDelete: {allowed, denied}},
		},
		"own Allow if the tag exists": {
			own:  `{"Effect":"Allow","Action":"s3:*",` + objects + `,` + strings.ReplaceAll(public, "StringEquals", "StringEqualsIfExists") + `}`,
			want: map[string][2]s3err.ErrorCode{http.MethodGet: {allowed, denied}, http.MethodPut: {allowed, denied}, http.MethodDelete: {allowed, denied}},
		},
		"own negated Allow": {
			own:  `{"Effect":"Allow","Action":"s3:*",` + objects + `,` + strings.ReplaceAll(private, "StringEquals", "StringNotEquals") + `}`,
			want: map[string][2]s3err.ErrorCode{http.MethodGet: {allowed, denied}, http.MethodPut: {allowed, denied}, http.MethodDelete: {allowed, denied}},
		},
	} {
		for _, integrated := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s integrated=%v", name, integrated), func(t *testing.T) {
				iam := newIdentityTagIAM(t, tc.own)
				bucketPolicy := `{"Version":"2012-10-17","Statement":[` + tc.bucket + `]}`
				if tc.bucket != "" {
					iam.policyEngine = NewBucketPolicyEngine()
					require.NoError(t, iam.policyEngine.engine.SetBucketPolicy(identityTagBucket, bucketPolicy))
				}
				if integrated {
					mgr := newTestIAMManager(t)
					var doc policy.PolicyDocument
					require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[`+tc.own+`]}`), &doc))
					require.NoError(t, mgr.CreatePolicy(context.Background(), "", "reader-policy", &doc))
					if tc.bucket != "" {
						require.NoError(t, mgr.UpdateBucketPolicy(context.Background(), identityTagBucket, []byte(bucketPolicy)))
					}
					iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))
					iam.lookupByIdentityName("reader").PrincipalArn = "arn:aws:iam::111122223333:user/reader"
				}
				for method, want := range tc.want {
					action := Action(s3_constants.ACTION_WRITE)
					if method == http.MethodGet {
						action = s3_constants.ACTION_READ
					}
					for i, key := range []string{"public.txt", "private.txt"} {
						_, got := iam.authRequest(identityTagRequest(t, method, key), action)
						assert.Equal(t, want[i], got, "%s %s", method, key)
					}
				}
			})
		}
	}
}

// A part and the completion of an upload send no encryption header. A condition
// on it, in the caller's own policies or in the bucket's, means what the upload
// was created with.
func TestAttachedPolicyConditionSeesTheUploadsEncryption(t *testing.T) {
	denyPlain := `{"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::tag-bucket/*",
		"Condition":{"Null":{"s3:x-amz-server-side-encryption":"true"}}}`
	iam := newIdentityTagIAM(t, `{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::tag-bucket/*"},`+denyPlain)
	iam.policyEngine = NewBucketPolicyEngine()
	iam.policyEngine.UploadConditions = func(_, _, uploadID string) map[string][]string {
		if uploadID == "encrypted" {
			return map[string][]string{"s3:x-amz-server-side-encryption": {"AES256"}}
		}
		return nil
	}
	request := func(method, query string) *http.Request {
		req := mustNewRequest(method, "http://127.0.0.1:9000/"+identityTagBucket+"/big.bin?"+query, 0, nil, t)
		require.NoError(t, signRequestV4(req, identityTagAccessKey, identityTagSecretKey))
		return mux.SetURLVars(req, map[string]string{"bucket": identityTagBucket, "object": "big.bin"})
	}
	for upload, want := range map[string]s3err.ErrorCode{"encrypted": s3err.ErrNone, "plain": s3err.ErrAccessDenied} {
		_, got := iam.authRequest(request(http.MethodPut, "partNumber=1&uploadId="+upload), s3_constants.ACTION_WRITE)
		assert.Equal(t, want, got, "part of the %s upload", upload)
		_, got = iam.authRequest(request(http.MethodPost, "uploadId="+upload), s3_constants.ACTION_WRITE)
		assert.Equal(t, want, got, "completion of the %s upload", upload)
	}
}
