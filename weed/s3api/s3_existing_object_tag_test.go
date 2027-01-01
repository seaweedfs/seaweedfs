package s3api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/mux"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCheckPolicyWithEntry tests the checkPolicyWithEntry helper method
// This verifies that tag-based conditions are properly evaluated when
// the object entry is available (Phase 2 of policy evaluation)
func TestCheckPolicyWithEntry(t *testing.T) {
	// Create a minimal S3ApiServer with policy engine
	s3a := &S3ApiServer{
		policyEngine: NewBucketPolicyEngine(),
	}

	bucket := "test-bucket"

	// Set up a policy that allows access only to objects with status=public tag
	policyJSON := `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Effect": "Allow",
				"Principal": "*",
				"Action": "s3:GetObject",
				"Resource": "arn:aws:s3:::test-bucket/*",
				"Condition": {
					"StringEquals": {
						"s3:ExistingObjectTag/status": ["public"]
					}
				}
			}
		]
	}`

	err := s3a.policyEngine.engine.SetBucketPolicy(bucket, policyJSON)
	require.NoError(t, err)

	tests := []struct {
		name        string
		objectEntry map[string][]byte
		wantErrCode s3err.ErrorCode
		wantChecked bool
		description string
	}{
		{
			name: "object with public tag - allow",
			objectEntry: map[string][]byte{
				s3_constants.AmzObjectTaggingPrefix + "status": []byte("public"),
			},
			wantErrCode: s3err.ErrNone,
			wantChecked: true,
			description: "Object with status=public tag should be allowed",
		},
		{
			name: "object with private tag - indeterminate (no matching statement)",
			objectEntry: map[string][]byte{
				s3_constants.AmzObjectTaggingPrefix + "status": []byte("private"),
			},
			wantErrCode: s3err.ErrNone,
			wantChecked: false, // Indeterminate = no policy matched
			description: "Object with status=private should return indeterminate (falls back to IAM)",
		},
		{
			name:        "object with no tags - indeterminate (no matching statement)",
			objectEntry: map[string][]byte{},
			wantErrCode: s3err.ErrNone,
			wantChecked: false, // Indeterminate = no policy matched
			description: "Object without tags should return indeterminate (falls back to IAM)",
		},
		{
			name:        "nil entry - indeterminate (condition cannot be evaluated)",
			objectEntry: nil,
			wantErrCode: s3err.ErrNone,
			wantChecked: false, // Indeterminate = no policy matched
			description: "Nil entry should return indeterminate (falls back to IAM)",
		},
		{
			name: "object with multiple tags including public - allow",
			objectEntry: map[string][]byte{
				s3_constants.AmzObjectTaggingPrefix + "status":   []byte("public"),
				s3_constants.AmzObjectTaggingPrefix + "category": []byte("documents"),
			},
			wantErrCode: s3err.ErrNone,
			wantChecked: true,
			description: "Object with status=public among other tags should be allowed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/test-bucket/test-object.txt", nil)
			object := "/test-object.txt"
			principal := "*"
			action := string(s3_constants.ACTION_READ)

			errCode, checked := s3a.checkPolicyWithEntry(req, bucket, object, action, principal, tt.objectEntry)

			assert.Equal(t, tt.wantErrCode, errCode, tt.description)
			assert.Equal(t, tt.wantChecked, checked, "Policy should be evaluated")
		})
	}
}

// TestCheckPolicyWithEntryNoPolicyForBucket tests that checkPolicyWithEntry
// returns early when there's no policy for the bucket
func TestCheckPolicyWithEntryNoPolicyForBucket(t *testing.T) {
	s3a := &S3ApiServer{
		policyEngine: NewBucketPolicyEngine(),
	}

	bucket := "bucket-without-policy"
	req := httptest.NewRequest(http.MethodGet, "/bucket-without-policy/test.txt", nil)

	objectEntry := map[string][]byte{
		s3_constants.AmzObjectTaggingPrefix + "status": []byte("private"),
	}

	errCode, checked := s3a.checkPolicyWithEntry(req, bucket, "/test.txt", string(s3_constants.ACTION_READ), "*", objectEntry)

	assert.Equal(t, s3err.ErrNone, errCode, "No policy should mean no denial")
	assert.False(t, checked, "Policy should not be evaluated when bucket has no policy")
}

// TestCheckPolicyWithEntryNilPolicyEngine tests that checkPolicyWithEntry
// handles nil policy engine gracefully
func TestCheckPolicyWithEntryNilPolicyEngine(t *testing.T) {
	s3a := &S3ApiServer{
		policyEngine: nil,
	}

	req := httptest.NewRequest(http.MethodGet, "/test-bucket/test.txt", nil)

	errCode, checked := s3a.checkPolicyWithEntry(req, "test-bucket", "/test.txt", string(s3_constants.ACTION_READ), "*", nil)

	assert.Equal(t, s3err.ErrNone, errCode, "Nil policy engine should allow access")
	assert.False(t, checked, "Policy should not be evaluated when engine is nil")
}

// TestCheckPolicyWithEntryDenyPolicy tests deny policies with tag conditions
func TestCheckPolicyWithEntryDenyPolicy(t *testing.T) {
	s3a := &S3ApiServer{
		policyEngine: NewBucketPolicyEngine(),
	}

	bucket := "secure-bucket"

	// Policy that allows all access but denies access to confidential objects
	policyJSON := `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Effect": "Allow",
				"Principal": "*",
				"Action": "s3:GetObject",
				"Resource": "arn:aws:s3:::secure-bucket/*"
			},
			{
				"Effect": "Deny",
				"Principal": "*",
				"Action": "s3:GetObject",
				"Resource": "arn:aws:s3:::secure-bucket/*",
				"Condition": {
					"StringEquals": {
						"s3:ExistingObjectTag/classification": ["confidential"]
					}
				}
			}
		]
	}`

	err := s3a.policyEngine.engine.SetBucketPolicy(bucket, policyJSON)
	require.NoError(t, err)

	tests := []struct {
		name        string
		objectEntry map[string][]byte
		wantErrCode s3err.ErrorCode
		description string
	}{
		{
			name: "public object - allow",
			objectEntry: map[string][]byte{
				s3_constants.AmzObjectTaggingPrefix + "classification": []byte("public"),
			},
			wantErrCode: s3err.ErrNone,
			description: "Object with classification=public should be allowed",
		},
		{
			name: "confidential object - deny",
			objectEntry: map[string][]byte{
				s3_constants.AmzObjectTaggingPrefix + "classification": []byte("confidential"),
			},
			wantErrCode: s3err.ErrAccessDenied,
			description: "Object with classification=confidential should be denied by explicit deny",
		},
		{
			name:        "no classification tag - allow",
			objectEntry: map[string][]byte{},
			wantErrCode: s3err.ErrNone,
			description: "Object without classification tag should be allowed (deny condition not met)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/secure-bucket/test.txt", nil)

			errCode, checked := s3a.checkPolicyWithEntry(req, bucket, "/test.txt", string(s3_constants.ACTION_READ), "*", tt.objectEntry)

			assert.Equal(t, tt.wantErrCode, errCode, tt.description)
			assert.True(t, checked, "Policy should be evaluated")
		})
	}
}

// TestHasPolicyForBucket tests the HasPolicyForBucket method
func TestHasPolicyForBucket(t *testing.T) {
	engine := policy_engine.NewPolicyEngine()

	// Initially no policy
	assert.False(t, engine.HasPolicyForBucket("test-bucket"))

	// Set a policy
	policyJSON := `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Effect": "Allow",
				"Principal": "*",
				"Action": "s3:GetObject",
				"Resource": "arn:aws:s3:::test-bucket/*"
			}
		]
	}`
	err := engine.SetBucketPolicy("test-bucket", policyJSON)
	require.NoError(t, err)

	// Now has policy
	assert.True(t, engine.HasPolicyForBucket("test-bucket"))

	// Other bucket still has no policy
	assert.False(t, engine.HasPolicyForBucket("other-bucket"))

	// Delete the policy
	err = engine.DeleteBucketPolicy("test-bucket")
	require.NoError(t, err)

	// No longer has policy
	assert.False(t, engine.HasPolicyForBucket("test-bucket"))
}

// TestRecheckCopySourcePolicy verifies that a tag-conditioned Deny on
// s3:GetObject also blocks CopyObject-style reads of the source object. The
// destination request keeps its PUT method while the policy is evaluated
// against a synthesized GET on the source key.
func TestRecheckCopySourcePolicy(t *testing.T) {
	s3a := &S3ApiServer{
		policyEngine: NewBucketPolicyEngine(),
	}

	policyJSON := `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Effect": "Allow",
				"Principal": "*",
				"Action": "s3:*",
				"Resource": ["arn:aws:s3:::src-bucket", "arn:aws:s3:::src-bucket/*", "arn:aws:s3:::dst-bucket", "arn:aws:s3:::dst-bucket/*"]
			},
			{
				"Effect": "Deny",
				"Principal": "*",
				"Action": "s3:GetObject",
				"Resource": "arn:aws:s3:::src-bucket/*",
				"Condition": {
					"StringEquals": {
						"s3:ExistingObjectTag/status": ["private"]
					}
				}
			}
		]
	}`
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("src-bucket", policyJSON))

	identity := &Identity{Name: "denied-user", PrincipalArn: "arn:aws:iam::123456789012:user/denied"}

	req := httptest.NewRequest(http.MethodPut, "/dst-bucket/dst-key", nil)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), identity))

	privateEntry := map[string][]byte{
		s3_constants.AmzObjectTaggingPrefix + "status": []byte("private"),
	}
	assert.Equal(t, s3err.ErrAccessDenied,
		s3a.recheckCopySourcePolicy(req, "src-bucket", "src-key", "", privateEntry, "test"))

	publicEntry := map[string][]byte{
		s3_constants.AmzObjectTaggingPrefix + "status": []byte("public"),
	}
	assert.Equal(t, s3err.ErrNone,
		s3a.recheckCopySourcePolicy(req, "src-bucket", "src-key", "", publicEntry, "test"))
}

// A source read whose only grant is conditioned on s3:ExistingObjectTag denies
// in the tagless first phase; the deferred lookup recheck must still grant it
// when the resolved entry's tags satisfy the Allow, and keep denying when they
// do not. The same recheck with a synthesized DELETE is what a rename applies
// to the source removal.
func TestRecheckPolicyForKeyWithLookup(t *testing.T) {
	filerImpl := &ambiguousPutFiler{
		entries: map[string]*filer_pb.Entry{
			"/buckets/src-bucket/src-key": {
				Name: "src-key",
				Extended: map[string][]byte{
					s3_constants.AmzObjectTaggingPrefix + "status": []byte("public"),
				},
			},
		},
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("src-bucket", &BucketConfig{Name: "src-bucket"})

	policyJSON := `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Effect": "Allow",
				"Principal": "*",
				"Action": "s3:GetObject",
				"Resource": "arn:aws:s3:::src-bucket/*",
				"Condition": {
					"StringEquals": {
						"s3:ExistingObjectTag/status": ["public"]
					}
				}
			}
		]
	}`
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("src-bucket", policyJSON))

	identity := &Identity{Name: "tagged-user", PrincipalArn: "arn:aws:iam::123456789012:user/tagged"}
	req := httptest.NewRequest(http.MethodPut, "/dst-bucket/dst-key", nil)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), identity))

	assert.Equal(t, s3err.ErrNone,
		s3a.recheckPolicyForKeyWithLookup(req, http.MethodGet, "src-bucket", "src-key", "", string(s3_constants.ACTION_READ), "test"),
		"a tag-conditioned Allow on the resolved entry must still grant the read")

	filerImpl.entries["/buckets/src-bucket/src-key"].Extended[s3_constants.AmzObjectTaggingPrefix+"status"] = []byte("private")
	assert.Equal(t, s3err.ErrAccessDenied,
		s3a.recheckPolicyForKeyWithLookup(req, http.MethodGet, "src-bucket", "src-key", "", string(s3_constants.ACTION_READ), "test"),
		"non-matching tags must keep the first-phase deny")

	// Without a policy on the bucket the recheck must not widen anything.
	require.NoError(t, s3a.policyEngine.engine.DeleteBucketPolicy("src-bucket"))
	assert.Equal(t, s3err.ErrAccessDenied,
		s3a.recheckPolicyForKeyWithLookup(req, http.MethodGet, "src-bucket", "src-key", "", string(s3_constants.ACTION_READ), "test"))
}

// A Deny on s3:DeleteObject / s3:DeleteObjectVersion conditioned on
// s3:ExistingObjectTag only matches once the entry's tags are known; the
// delete path's deferred lookup recheck must enforce it on the resolved
// object. The batch-delete variant evaluates a synthesized DELETE request so
// a key carrying a versionId resolves to s3:DeleteObjectVersion.
func TestRecheckTagConditionedPolicyWithLookupDelete(t *testing.T) {
	filerImpl := &ambiguousPutFiler{
		entries: map[string]*filer_pb.Entry{
			"/buckets/b/secret.txt": {
				Name: "secret.txt",
				Extended: map[string][]byte{
					s3_constants.AmzObjectTaggingPrefix + "classification": []byte("secret"),
				},
			},
		},
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b"})

	policyJSON := `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Effect": "Allow",
				"Principal": "*",
				"Action": "s3:*",
				"Resource": ["arn:aws:s3:::b", "arn:aws:s3:::b/*"]
			},
			{
				"Effect": "Deny",
				"Principal": "*",
				"Action": ["s3:DeleteObject", "s3:DeleteObjectVersion"],
				"Resource": "arn:aws:s3:::b/*",
				"Condition": {
					"StringEquals": {
						"s3:ExistingObjectTag/classification": ["secret"]
					}
				}
			}
		]
	}`
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", policyJSON))

	identity := &Identity{Name: "writer", PrincipalArn: "arn:aws:iam::123456789012:user/writer"}

	req := httptest.NewRequest(http.MethodDelete, "/b/secret.txt", nil)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), identity))

	assert.Equal(t, s3err.ErrAccessDenied,
		s3a.recheckTagConditionedPolicyWithLookup(req, "b", "secret.txt", "", string(s3_constants.ACTION_WRITE), "test"),
		"a tag-conditioned Deny on s3:DeleteObject must block deleting the tagged object")

	postReq := httptest.NewRequest(http.MethodPost, "/bv?delete", nil)
	postReq = postReq.WithContext(s3_constants.SetIdentityInContext(postReq.Context(), identity))

	filerImpl.entries["/buckets/bv/secret.txt"] = &filer_pb.Entry{
		Name: "secret.txt",
		Extended: map[string][]byte{
			s3_constants.AmzObjectTaggingPrefix + "classification": []byte("public"),
		},
	}
	filerImpl.entries["/buckets/bv/secret.txt.versions/v_v1"] = &filer_pb.Entry{
		Name: "v_v1",
		Extended: map[string][]byte{
			s3_constants.AmzObjectTaggingPrefix + "classification": []byte("secret"),
		},
	}
	filerImpl.entries["/buckets/bv/secret.txt.versions/v_v2"] = &filer_pb.Entry{
		Name: "v_v2",
		Extended: map[string][]byte{
			s3_constants.AmzObjectTaggingPrefix + "classification": []byte("public"),
		},
	}
	s3a.bucketConfigCache.Set("bv", &BucketConfig{Name: "bv", Versioning: s3_constants.VersioningEnabled})
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("bv", `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Effect": "Allow",
				"Principal": "*",
				"Action": "s3:*",
				"Resource": ["arn:aws:s3:::bv", "arn:aws:s3:::bv/*"]
			},
			{
				"Effect": "Deny",
				"Principal": "*",
				"Action": "s3:DeleteObjectVersion",
				"Resource": "arn:aws:s3:::bv/*",
				"Condition": {
					"StringEquals": {
						"s3:ExistingObjectTag/classification": ["secret"]
					}
				}
			}
		]
	}`))

	keyReq := objectKeyPolicyRequest(postReq, http.MethodDelete, "bv", "secret.txt", "v1")
	assert.Equal(t, s3err.ErrAccessDenied,
		s3a.recheckTagConditionedPolicyWithLookup(keyReq, "bv", "secret.txt", "v1", string(s3_constants.ACTION_WRITE), "test"),
		"a versioned batch-delete key must be denied by the s3:DeleteObjectVersion statement")

	keyReq = objectKeyPolicyRequest(postReq, http.MethodDelete, "bv", "secret.txt", "v2")
	assert.Equal(t, s3err.ErrNone,
		s3a.recheckTagConditionedPolicyWithLookup(keyReq, "bv", "secret.txt", "v2", string(s3_constants.ACTION_WRITE), "test"),
		"a publicly tagged version of the same object stays deletable")

	filerImpl.entries["/buckets/ba/key"] = &filer_pb.Entry{
		Name: "key",
		Extended: map[string][]byte{
			s3_constants.AmzObjectTaggingPrefix + "classification": []byte("secret"),
		},
	}
	s3a.bucketConfigCache.Set("ba", &BucketConfig{Name: "ba"})
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("ba", `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Effect": "Allow",
				"Principal": "*",
				"Action": "s3:DeleteObject",
				"Resource": "arn:aws:s3:::ba/*",
				"Condition": {
					"StringEquals": {
						"s3:ExistingObjectTag/classification": ["secret"]
					}
				}
			}
		]
	}`))
	assert.Equal(t, s3err.ErrNone,
		s3a.recheckPolicyForKeyWithLookup(postReq, http.MethodDelete, "ba", "key", "", string(s3_constants.ACTION_WRITE), "test"),
		"a tag-conditioned Allow on s3:DeleteObject must grant the resolved tagged key")

	filerImpl.entries["/buckets/ba/key"].Extended[s3_constants.AmzObjectTaggingPrefix+"classification"] = []byte("public")
	assert.Equal(t, s3err.ErrAccessDenied,
		s3a.recheckPolicyForKeyWithLookup(postReq, http.MethodDelete, "ba", "key", "", string(s3_constants.ACTION_WRITE), "test"),
		"a non-matching tag keeps the first-phase deny")

	filerImpl.entries["/buckets/b/secret.txt"].Extended[s3_constants.AmzObjectTaggingPrefix+"classification"] = []byte("public")
	assert.Equal(t, s3err.ErrNone,
		s3a.recheckTagConditionedPolicyWithLookup(req, "b", "secret.txt", "", string(s3_constants.ACTION_WRITE), "test"),
		"a non-matching tag leaves the delete allowed")

	// A missing object reports no entry; the handler answers its own NoSuchKey.
	delete(filerImpl.entries, "/buckets/b/secret.txt")
	assert.Equal(t, s3err.ErrNone,
		s3a.recheckTagConditionedPolicyWithLookup(req, "b", "secret.txt", "", string(s3_constants.ACTION_WRITE), "test"))
}

// Tag-conditioned Deny on the ACL subresources is enforced once the object
// entry is in hand, the same way it is on a plain read.
func TestRecheckObjectAclTagConditionedPolicy(t *testing.T) {
	s3a := &S3ApiServer{
		policyEngine: NewBucketPolicyEngine(),
	}

	policyJSON := `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Effect": "Allow",
				"Principal": "*",
				"Action": "s3:*",
				"Resource": ["arn:aws:s3:::b", "arn:aws:s3:::b/*"]
			},
			{
				"Effect": "Deny",
				"Principal": "*",
				"Action": ["s3:GetObjectAcl", "s3:PutObjectAcl"],
				"Resource": "arn:aws:s3:::b/*",
				"Condition": {
					"StringEquals": {
						"s3:ExistingObjectTag/classification": ["secret"]
					}
				}
			}
		]
	}`
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", policyJSON))

	identity := &Identity{Name: "writer", PrincipalArn: "arn:aws:iam::123456789012:user/writer"}

	getReq := httptest.NewRequest(http.MethodGet, "/b/secret.txt?acl", nil)
	getReq = getReq.WithContext(s3_constants.SetIdentityInContext(getReq.Context(), identity))
	putReq := httptest.NewRequest(http.MethodPut, "/b/secret.txt?acl", nil)
	putReq = putReq.WithContext(s3_constants.SetIdentityInContext(putReq.Context(), identity))

	secretEntry := map[string][]byte{
		s3_constants.AmzObjectTaggingPrefix + "classification": []byte("secret"),
	}
	publicEntry := map[string][]byte{
		s3_constants.AmzObjectTaggingPrefix + "classification": []byte("public"),
	}

	assert.Equal(t, s3err.ErrAccessDenied,
		s3a.recheckPolicyWithObjectEntry(getReq, "b", "secret.txt", s3_constants.S3_ACTION_GET_OBJECT_ACL, secretEntry, "test"))
	assert.Equal(t, s3err.ErrAccessDenied,
		s3a.recheckPolicyWithObjectEntry(putReq, "b", "secret.txt", s3_constants.S3_ACTION_PUT_OBJECT_ACL, secretEntry, "test"))
	assert.Equal(t, s3err.ErrNone,
		s3a.recheckPolicyWithObjectEntry(getReq, "b", "secret.txt", s3_constants.S3_ACTION_GET_OBJECT_ACL, publicEntry, "test"))
	assert.Equal(t, s3err.ErrNone,
		s3a.recheckPolicyWithObjectEntry(putReq, "b", "secret.txt", s3_constants.S3_ACTION_PUT_OBJECT_ACL, publicEntry, "test"))
}

// A versioned GetObjectAttributes request is authorized against the version
// read grant, not the attributes action the original request resolves to: an
// explicit bucket-policy Deny on s3:GetObjectVersion blocks it, while a legacy
// identity holding only the coarse Read grant is still accepted.
func TestCheckVersionReadGrant(t *testing.T) {
	s3a := &S3ApiServer{
		policyEngine: NewBucketPolicyEngine(),
		iam:          &IdentityAccessManagement{},
	}

	denyPolicyJSON := `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Effect": "Allow",
				"Principal": "*",
				"Action": "s3:*",
				"Resource": ["arn:aws:s3:::deny-bucket", "arn:aws:s3:::deny-bucket/*"]
			},
			{
				"Effect": "Deny",
				"Principal": "*",
				"Action": "s3:GetObjectVersion",
				"Resource": "arn:aws:s3:::deny-bucket/key"
			}
		]
	}`
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("deny-bucket", denyPolicyJSON))

	allowPolicyJSON := `{
		"Version": "2012-10-17",
		"Statement": [
			{
				"Effect": "Allow",
				"Principal": "*",
				"Action": "s3:*",
				"Resource": ["arn:aws:s3:::allow-bucket", "arn:aws:s3:::allow-bucket/*"]
			}
		]
	}`
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("allow-bucket", allowPolicyJSON))

	identity := &Identity{
		Name:         "reader",
		Actions:      []Action{s3_constants.ACTION_READ},
		PrincipalArn: "arn:aws:iam::000000000000:user/reader",
	}

	attrsReq := func(bucket string) *http.Request {
		req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/key?attributes&versionId=v1", nil)
		return req.WithContext(s3_constants.SetIdentityInContext(req.Context(), identity))
	}

	assert.Equal(t, s3err.ErrAccessDenied,
		s3a.checkVersionReadGrant(attrsReq("deny-bucket"), "deny-bucket", "key", "v1", nil))
	assert.Equal(t, s3err.ErrNone,
		s3a.checkVersionReadGrant(attrsReq("allow-bucket"), "allow-bucket", "key", "v1", nil))
	assert.Equal(t, s3err.ErrNone,
		s3a.checkVersionReadGrant(attrsReq("no-policy-bucket"), "no-policy-bucket", "key", "v1", nil))
}

// A bucket policy alone can allow the actions a request needs besides the one of its
// route, for everyone and for a signed caller, but not against the caller's own policies.
func TestFurtherGrantsAllowedByBucketPolicy(t *testing.T) {
	s3a := &S3ApiServer{policyEngine: NewBucketPolicyEngine(), iam: &IdentityAccessManagement{}}
	for bucket, statements := range map[string]string{
		"both": `{"Effect":"Allow","Principal":"*","Action":["s3:GetObjectVersion","s3:GetIncompleteUpload"],"Resource":"arn:aws:s3:::both/*"}`,
		"none": `{"Effect":"Allow","Principal":"*","Action":["s3:GetObject","s3:GetObjectVersionAttributes"],"Resource":"arn:aws:s3:::none/*"}`,
		"deny": `{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::deny/*"},
			{"Effect":"Deny","Principal":"*","Action":["s3:GetObjectVersion","s3:GetIncompleteUpload"],"Resource":"arn:aws:s3:::deny/*"}`,
		"tags": `{"Effect":"Allow","Principal":"*","Action":["s3:GetObjectVersion"],"Resource":"arn:aws:s3:::tags/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/public":"yes"}}}`,
	} {
		require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy(bucket, `{"Version":"2012-10-17","Statement":[`+statements+`]}`))
	}
	bob := &Identity{Name: "bob", Account: &AccountAdmin, PrincipalArn: "arn:aws:iam::000000000000:user/bob"}
	bounded := &Identity{Name: "bob", Account: &AccountAdmin, PrincipalArn: bob.PrincipalArn, permissionBoundary: []Action{"Write"}}
	public := map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "public": []byte("yes")}

	for _, tc := range []struct {
		name, bucket        string
		identity            *Identity
		entry               map[string][]byte
		version, incomplete s3err.ErrorCode
	}{
		{"everyone", "both", everyone, nil, s3err.ErrNone, s3err.ErrNone},
		{"signed", "both", bob, nil, s3err.ErrNone, s3err.ErrNone},
		{"outside the permission boundary", "both", bounded, nil, s3err.ErrAccessDenied, s3err.ErrAccessDenied},
		{"only the action of the route", "none", everyone, nil, s3err.ErrAccessDenied, s3err.ErrAccessDenied},
		{"denied", "deny", everyone, nil, s3err.ErrAccessDenied, s3err.ErrAccessDenied},
		{"no policy", "other", everyone, nil, s3err.ErrAccessDenied, s3err.ErrAccessDenied},
		{"the tag of the object", "tags", everyone, public, s3err.ErrNone, s3err.ErrAccessDenied},
		{"another tag", "tags", everyone, nil, s3err.ErrAccessDenied, s3err.ErrAccessDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/"+tc.bucket+"/key?attributes&versionId=v1", nil)
			req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), tc.identity))
			assert.Equal(t, tc.version, s3a.checkVersionReadGrant(req, tc.bucket, "key", "v1", tc.entry))
			assert.Equal(t, tc.incomplete, s3a.checkIncompleteUploadGrant(req, tc.bucket, "key", tc.entry))
		})
	}
}

// Presigned-URL credentials ride along on the synthesized version-read
// request, so an s3:authType=REST-QUERY-STRING policy condition decides the
// recheck the same way it decided the real request.
func TestCheckVersionReadGrantPreservesQueryAuth(t *testing.T) {
	s3a := &S3ApiServer{
		policyEngine: NewBucketPolicyEngine(),
		iam:          &IdentityAccessManagement{},
	}

	policyJSON := `{
		"Version": "2012-10-17",
		"Statement": [{
			"Effect": "Allow",
			"Principal": "*",
			"Action": "s3:*",
			"Resource": ["arn:aws:s3:::qs-bucket", "arn:aws:s3:::qs-bucket/*"],
			"Condition": {"StringEquals": {"s3:authType": "REST-QUERY-STRING"}}
		}]
	}`
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("qs-bucket", policyJSON))

	presigned := httptest.NewRequest(http.MethodGet,
		"/qs-bucket/key?attributes&versionId=v1&AWSAccessKeyId=AK&Signature=sig&Expires=9999999999", nil)
	assert.Equal(t, s3err.ErrNone,
		s3a.checkVersionReadGrant(presigned, "qs-bucket", "key", "v1", nil))

	keyReq := objectKeyPolicyRequest(presigned, http.MethodGet, "qs-bucket", "key", "v1")
	q := keyReq.URL.Query()
	assert.Equal(t, "AK", q.Get("AWSAccessKeyId"))
	assert.Equal(t, "v1", q.Get("versionId"))
	assert.False(t, q.Has("attributes"))
}

// Repeated auth parameters do not crowd the version out of the synthesized query.
func TestObjectKeyPolicyRequestKeepsVersionId(t *testing.T) {
	r := httptest.NewRequest(http.MethodPut, "/dst/key?Expires=1"+strings.Repeat("&Expires", 9999), nil)
	require.Len(t, r.URL.Query()["Expires"], 10000)
	keyReq := objectKeyPolicyRequest(r, http.MethodGet, "src", "key", "v1")
	assert.Equal(t, "1", keyReq.URL.Query().Get("Expires"))
	assert.Equal(t, s3_constants.S3_ACTION_GET_OBJECT_VERSION,
		ResolveS3Action(keyReq, s3_constants.ACTION_READ, "src", "key"))
}

// A Deny with a negated condition on the object's existing tag is decided on
// the tags the object has, not on the missing entry the auth layer starts with.
func TestNegatedExistingObjectTagDenyDecidedOnObjectTags(t *testing.T) {
	const (
		bucket    = "scan-bucket"
		accessKey = "LOCALSCANKEY00000001"
		secretKey = "local-scan-secret-for-loopback-only"
	)
	tagged := func(value string) map[string][]byte {
		return map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "ScanStatus": []byte(value)}
	}
	objects := map[string]map[string][]byte{
		"scanned/clean.txt":    tagged("CLEAN"),
		"scanned/infected.txt": tagged("INFECTED"),
		"scanned/untagged.txt": nil,
		"other/plain.txt":      nil,
	}
	conditions := []struct {
		name, condition string
		infected        s3err.ErrorCode
	}{
		{"StringNotEquals", `{"StringNotEquals":{"s3:ExistingObjectTag/ScanStatus":"CLEAN"}}`, s3err.ErrAccessDenied},
		{"StringNotLike", `{"StringNotLike":{"s3:ExistingObjectTag/ScanStatus":"CLEAN"}}`, s3err.ErrAccessDenied},
		{"StringNotEqualsIgnoreCase", `{"StringNotEqualsIgnoreCase":{"s3:ExistingObjectTag/ScanStatus":"clean"}}`, s3err.ErrAccessDenied},
		{"Null", `{"Null":{"s3:ExistingObjectTag/ScanStatus":"true"}}`, s3err.ErrNone},
	}

	for _, tc := range conditions {
		condition := tc.condition
		want := map[string]s3err.ErrorCode{
			"scanned/clean.txt":    s3err.ErrNone,
			"scanned/infected.txt": tc.infected,
			"scanned/untagged.txt": s3err.ErrAccessDenied,
			"scanned/missing.txt":  s3err.ErrAccessDenied,
			"other/plain.txt":      s3err.ErrNone,
		}
		t.Run(tc.name, func(t *testing.T) {
			iam := &IdentityAccessManagement{
				hashes:       make(map[string]*sync.Pool),
				hashCounters: make(map[string]*int32),
			}
			require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
				Identities: []*iam_pb.Identity{{
					Name:        "app",
					Actions:     []string{"Read", "Write", "List", "Tagging"},
					Credentials: []*iam_pb.Credential{{AccessKey: accessKey, SecretKey: secretKey}},
				}},
			}))
			iam.policyEngine = NewBucketPolicyEngine()
			require.NoError(t, iam.policyEngine.engine.SetBucketPolicy(bucket, `{"Version":"2012-10-17","Statement":[{
				"Effect":"Deny","Principal":"*","Action":["s3:GetObject","s3:GetObjectVersion"],
				"Resource":"arn:aws:s3:::`+bucket+`/scanned/*","Condition":`+condition+`}]}`))
			iam.objectEntryForPolicy = func(r *http.Request, b, object string) (map[string][]byte, bool) {
				extended, found := objects[strings.TrimPrefix(object, "/")]
				return extended, found && b == bucket
			}

			for key, code := range want {
				for _, method := range []string{http.MethodGet, http.MethodHead} {
					req := mustNewRequest(method, "http://127.0.0.1:9000/"+bucket+"/"+key, 0, nil, t)
					require.NoError(t, signRequestV4(req, accessKey, secretKey))
					req = mux.SetURLVars(req, map[string]string{"bucket": bucket, "object": key})
					_, got := iam.authRequest(req, s3_constants.ACTION_READ)
					assert.Equal(t, code, got, "%s %s", method, key)
				}
			}
		})
	}
}

// An Allow conditioned on the object's existing tag is all this user has, so
// the tags the object has decide alone.
func TestExistingObjectTagAllowDecidedOnObjectTags(t *testing.T) {
	const (
		bucket    = "tag-bucket"
		accessKey = "LOCALTAGKEY000000001"
		secretKey = "local-tag-secret-for-loopback-only"
	)
	objects := map[string]map[string][]byte{
		"public.txt":   {s3_constants.AmzObjectTaggingPrefix + "class": []byte("public")},
		"secret.txt":   {s3_constants.AmzObjectTaggingPrefix + "class": []byte("secret")},
		"untagged.txt": nil,
	}
	for condition, want := range map[string]map[string]s3err.ErrorCode{
		`{"StringEquals":{"s3:ExistingObjectTag/class":"public"}}`: {
			"public.txt": s3err.ErrNone, "secret.txt": s3err.ErrAccessDenied, "untagged.txt": s3err.ErrAccessDenied,
			"missing.txt": s3err.ErrAccessDenied, "unreadable.txt": s3err.ErrAccessDenied,
		},
		`{"StringNotEquals":{"s3:ExistingObjectTag/class":"secret"}}`: {
			"public.txt": s3err.ErrNone, "secret.txt": s3err.ErrAccessDenied, "untagged.txt": s3err.ErrNone,
			"missing.txt": s3err.ErrNone, "unreadable.txt": s3err.ErrAccessDenied,
		},
		`{"Null":{"s3:ExistingObjectTag/class":"true"}}`: {
			"public.txt": s3err.ErrAccessDenied, "secret.txt": s3err.ErrAccessDenied, "untagged.txt": s3err.ErrNone,
			"missing.txt": s3err.ErrNone, "unreadable.txt": s3err.ErrAccessDenied,
		},
	} {
		t.Run(condition, func(t *testing.T) {
			iam := &IdentityAccessManagement{hashes: make(map[string]*sync.Pool), hashCounters: make(map[string]*int32)}
			require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
				Identities: []*iam_pb.Identity{{Name: "reader", Credentials: []*iam_pb.Credential{{AccessKey: accessKey, SecretKey: secretKey}}}},
			}))
			iam.policyEngine = NewBucketPolicyEngine()
			require.NoError(t, iam.policyEngine.engine.SetBucketPolicy(bucket, `{"Version":"2012-10-17","Statement":[{
				"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+bucket+`/*","Condition":`+condition+`}]}`))
			iam.objectEntryForPolicy = func(r *http.Request, b, object string) (map[string][]byte, bool) {
				key := strings.TrimPrefix(object, "/")
				return objects[key], b == bucket && key != "unreadable.txt"
			}
			identity, _, found := iam.lookupByAccessKey(accessKey)
			require.True(t, found)
			for key, code := range want {
				req := mustNewRequest(http.MethodGet, "http://127.0.0.1:9000/"+bucket+"/"+key, 0, nil, t)
				require.NoError(t, signRequestV4(req, accessKey, secretKey))
				req = mux.SetURLVars(req, map[string]string{"bucket": bucket, "object": key})
				_, got := iam.authRequest(req, s3_constants.ACTION_READ)
				assert.Equal(t, code, got, key)
				assert.Equal(t, code, iam.AuthorizeCopySource(req, identity, bucket, key, ""), "copy source %s", key)
			}
		})
	}
}

// The tags of an object do not grant replacing it, but they can keep a caller
// from that: an Allow on them has to hold with the tags and without them.
func TestExistingObjectTagsDoNotGrantPutObject(t *testing.T) {
	const (
		bucket    = "tag-bucket"
		accessKey = "LOCALTAGKEY000000001"
		secretKey = "local-tag-secret-for-loopback-only"
	)
	for _, tt := range []struct {
		condition, class string
		want             s3err.ErrorCode
	}{
		{`{"StringEquals":{"s3:ExistingObjectTag/class":"public"}}`, "public", s3err.ErrAccessDenied},
		{`{"StringNotEquals":{"s3:ExistingObjectTag/class":"secret"}}`, "public", s3err.ErrNone},
		{`{"StringNotEquals":{"s3:ExistingObjectTag/class":"secret"}}`, "secret", s3err.ErrAccessDenied},
	} {
		iam := &IdentityAccessManagement{hashes: make(map[string]*sync.Pool), hashCounters: make(map[string]*int32)}
		require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
			Identities: []*iam_pb.Identity{{Name: "writer", Credentials: []*iam_pb.Credential{{AccessKey: accessKey, SecretKey: secretKey}}}},
		}))
		iam.policyEngine = NewBucketPolicyEngine()
		require.NoError(t, iam.policyEngine.engine.SetBucketPolicy(bucket, `{"Version":"2012-10-17","Statement":[{
			"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::`+bucket+`/*","Condition":`+tt.condition+`}]}`))
		tags := func(class string) map[string][]byte {
			return map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "class": []byte(class)}
		}
		iam.objectEntryForPolicy = func(*http.Request, string, string) (map[string][]byte, bool) { return tags(tt.class), true }
		s3a := &S3ApiServer{policyEngine: iam.policyEngine, iam: iam}
		req := mustNewRequest(http.MethodPut, "http://127.0.0.1:9000/"+bucket+"/a.txt", 0, nil, t)
		require.NoError(t, signRequestV4(req, accessKey, secretKey))
		req = mux.SetURLVars(req, map[string]string{"bucket": bucket, "object": "a.txt"})
		identity, got := iam.authRequest(req, s3_constants.ACTION_WRITE)
		assert.Equal(t, tt.want, got, "%s on %s", tt.condition, tt.class)
		if got == s3err.ErrNone {
			req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), identity))
			for class, want := range map[string]s3err.ErrorCode{"public": s3err.ErrNone, "secret": s3err.ErrAccessDenied} {
				assert.Equal(t, want, s3a.recheckPolicyWithObjectEntry(req, bucket, "a.txt", string(s3_constants.ACTION_WRITE), tags(class), "test"), "recheck %s on %s", tt.condition, class)
			}
		}
	}
}

// Deletes and the object lock settings can be granted by the tags of the
// object, like reads.
func TestExistingObjectTagAllowForDeletesAndObjectLock(t *testing.T) {
	const (
		bucket    = "tag-bucket"
		accessKey = "LOCALTAGKEY000000001"
		secretKey = "local-tag-secret-for-loopback-only"
	)
	iam := &IdentityAccessManagement{hashes: make(map[string]*sync.Pool), hashCounters: make(map[string]*int32)}
	require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "keeper", Credentials: []*iam_pb.Credential{{AccessKey: accessKey, SecretKey: secretKey}}}},
	}))
	iam.policyEngine = NewBucketPolicyEngine()
	require.NoError(t, iam.policyEngine.engine.SetBucketPolicy(bucket, `{"Version":"2012-10-17","Statement":[{
		"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::`+bucket+`/*",
		"Condition":{"StringEquals":{"s3:ExistingObjectTag/status":"deletable"}}}]}`))
	iam.objectEntryForPolicy = func(r *http.Request, b, object string) (map[string][]byte, bool) {
		if strings.TrimPrefix(object, "/") == "kept.txt" {
			return statusTags("kept"), true
		}
		return statusTags("deletable"), true
	}
	s3a := &S3ApiServer{policyEngine: iam.policyEngine, iam: iam}
	for _, tt := range []struct {
		method, query string
		action        Action
		granted       s3err.ErrorCode
	}{
		{http.MethodDelete, "", s3_constants.ACTION_WRITE, s3err.ErrNone},
		{http.MethodDelete, "?versionId=v1", s3_constants.ACTION_WRITE, s3err.ErrNone},
		{http.MethodGet, "?retention", s3_constants.ACTION_GET_OBJECT_RETENTION, s3err.ErrNone},
		{http.MethodPut, "?retention", s3_constants.ACTION_PUT_OBJECT_RETENTION, s3err.ErrNone},
		{http.MethodGet, "?legal-hold", s3_constants.ACTION_GET_OBJECT_LEGAL_HOLD, s3err.ErrNone},
		{http.MethodPut, "?legal-hold", s3_constants.ACTION_PUT_OBJECT_LEGAL_HOLD, s3err.ErrNone},
		{http.MethodPut, "", s3_constants.ACTION_WRITE, s3err.ErrAccessDenied},
	} {
		for key, want := range map[string]s3err.ErrorCode{"old.txt": tt.granted, "kept.txt": s3err.ErrAccessDenied} {
			req := mustNewRequest(tt.method, "http://127.0.0.1:9000/"+bucket+"/"+key+tt.query, 0, nil, t)
			require.NoError(t, signRequestV4(req, accessKey, secretKey))
			req = mux.SetURLVars(req, map[string]string{"bucket": bucket, "object": key})
			identity, got := iam.authRequest(req, tt.action)
			assert.Equal(t, want, got, "%s %s%s", tt.method, key, tt.query)
			if got != s3err.ErrNone {
				continue
			}
			req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), identity))
			assert.Equal(t, s3err.ErrNone, s3a.recheckPolicyWithObjectEntry(req, bucket, key, string(tt.action), statusTags("deletable"), "test"), "recheck %s %s", tt.method, tt.query)
			assert.Equal(t, s3err.ErrAccessDenied, s3a.recheckPolicyWithObjectEntry(req, bucket, key, string(tt.action), statusTags("kept"), "test"), "recheck after the tag changed %s %s", tt.method, tt.query)
		}
	}
}

// An Allow without a condition on the tags does not wait for them.
func TestAllowBesidesExistingObjectTagAllowSkipsEntryLookup(t *testing.T) {
	const bucket = "tag-bucket"
	iam := &IdentityAccessManagement{policyEngine: NewBucketPolicyEngine()}
	require.NoError(t, iam.policyEngine.engine.SetBucketPolicy(bucket, `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+bucket+`/open/*"},
		{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+bucket+`/*",
		 "Condition":{"StringNotEquals":{"s3:ExistingObjectTag/class":"secret"}}}]}`))
	lookups := 0
	iam.objectEntryForPolicy = func(*http.Request, string, string) (map[string][]byte, bool) {
		lookups++
		return nil, false
	}
	evaluate := func(key string) (allowed, evaluated bool) {
		_, allowed, evaluated, err := iam.evaluateBucketPolicy(bucket, "/"+key, string(s3_constants.ACTION_READ), "*", httptest.NewRequest(http.MethodGet, "/"+bucket+"/"+key, nil), nil)
		require.NoError(t, err)
		return allowed, evaluated
	}
	allowed, _ := evaluate("open/a.txt")
	assert.True(t, allowed)
	assert.Zero(t, lookups)

	_, evaluated := evaluate("other/a.txt")
	assert.False(t, evaluated, "without the tags the policy leaves it to the identity")
	assert.Equal(t, 1, lookups)
}

// The object can change between the check at the door and the read. If the
// Allow on its tags does not hold for what was read, only what the identity
// may do by itself still counts.
func TestRecheckAfterExistingObjectTagAllow(t *testing.T) {
	const bucket = "tag-bucket"
	s3a := &S3ApiServer{policyEngine: NewBucketPolicyEngine(), iam: &IdentityAccessManagement{}}
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy(bucket, `{"Version":"2012-10-17","Statement":[{
		"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::`+bucket+`/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/class":"public"}}}]}`))
	tagged := func(class string) map[string][]byte {
		return map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "class": []byte(class)}
	}
	actions := []struct {
		method, query, action string
		needs                 Action
	}{
		{http.MethodGet, "", s3_constants.ACTION_READ, s3_constants.ACTION_READ},
		{http.MethodGet, "?tagging", s3_constants.S3_ACTION_GET_OBJECT_TAGGING, s3_constants.ACTION_READ},
		{http.MethodPut, "?tagging", s3_constants.S3_ACTION_PUT_OBJECT_TAGGING, s3_constants.ACTION_TAGGING},
		{http.MethodGet, "?acl", s3_constants.S3_ACTION_GET_OBJECT_ACL, s3_constants.ACTION_READ_ACP},
		{http.MethodPut, "?acl", s3_constants.S3_ACTION_PUT_OBJECT_ACL, s3_constants.ACTION_WRITE_ACP},
	}
	for _, tt := range actions {
		for _, granted := range []bool{false, true} {
			identity := &Identity{Name: "reader", Account: &AccountAdmin}
			if granted {
				identity.Actions = []Action{tt.needs}
			}
			r := httptest.NewRequest(tt.method, "/"+bucket+"/a.txt"+tt.query, nil)
			r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), identity))
			recheck := func(entry map[string][]byte) s3err.ErrorCode {
				return s3a.recheckPolicyWithObjectEntry(r, bucket, "a.txt", tt.action, entry, "test")
			}
			changed := s3err.ErrAccessDenied
			if granted {
				changed = s3err.ErrNone
			}
			name := fmt.Sprintf("%s %s granted=%v", tt.method, tt.action, granted)
			assert.Equal(t, s3err.ErrNone, recheck(tagged("public")), name)
			assert.Equal(t, changed, recheck(tagged("secret")), name)
			assert.Equal(t, changed, recheck(nil), "%s, no tags", name)
		}
	}

	// What the identity may do by itself can depend on the tags too.
	s3a.iam.iamIntegration = &MockIAMIntegration{authorizeFunc: func(_ context.Context, _ *IAMIdentity, _ Action, _, _ string, r *http.Request) s3err.ErrorCode {
		if slices.Equal(policy_engine.RequestConditionValues(r)["s3:ExistingObjectTag/class"], []string{"internal"}) {
			return s3err.ErrNone
		}
		return s3err.ErrAccessDenied
	}}
	r := httptest.NewRequest(http.MethodGet, "/"+bucket+"/a.txt", nil)
	r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), &Identity{Name: "reader", Account: &AccountAdmin, PrincipalArn: "arn:aws:iam::123456789012:user/reader"}))
	for class, code := range map[string]s3err.ErrorCode{"internal": s3err.ErrNone, "secret": s3err.ErrAccessDenied} {
		assert.Equal(t, code, s3a.recheckPolicyWithObjectEntry(r, bucket, "a.txt", s3_constants.ACTION_READ, tagged(class), "test"), class)
	}
}

// Only a Deny that reads the object's tags costs an entry lookup.
func TestDenyWithoutExistingObjectTagSkipsEntryLookup(t *testing.T) {
	const bucket = "ip-bucket"
	engine := NewBucketPolicyEngine()
	require.NoError(t, engine.engine.SetBucketPolicy(bucket, `{"Version":"2012-10-17","Statement":[
		{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+bucket+`/*",
		 "Condition":{"StringNotEquals":{"aws:UserAgent":"scanner"}}},
		{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+bucket+`/*",
		 "Condition":{"StringEquals":{"s3:ExistingObjectTag/public":"yes"}}}]}`))
	assert.False(t, engine.HasExistingObjectTagCondition(bucket, policy_engine.PolicyEffectDeny))

	lookups := 0
	iam := &IdentityAccessManagement{policyEngine: engine}
	iam.objectEntryForPolicy = func(*http.Request, string, string) (map[string][]byte, bool) {
		lookups++
		return nil, true
	}
	req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/a.txt", nil)
	_, _, evaluated, err := iam.evaluateBucketPolicy(bucket, "/a.txt", string(s3_constants.ACTION_READ), "*", req, nil)
	require.NoError(t, err)
	assert.True(t, evaluated)
	assert.Zero(t, lookups)
}

// The identity checks that follow evaluate the mirrored bucket policy again,
// so the request they get carries the tags the Deny was decided on.
func TestEvaluateBucketPolicyHandsOnObjectTags(t *testing.T) {
	const bucket = "scan-bucket"
	engine := NewBucketPolicyEngine()
	require.NoError(t, engine.engine.SetBucketPolicy(bucket, `{"Version":"2012-10-17","Statement":[{
		"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+bucket+`/*",
		"Condition":{"StringNotEquals":{"s3:ExistingObjectTag/ScanStatus":"CLEAN"}}}]}`))
	iam := &IdentityAccessManagement{policyEngine: engine}
	iam.objectEntryForPolicy = func(*http.Request, string, string) (map[string][]byte, bool) {
		return map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "ScanStatus": []byte("CLEAN")}, true
	}

	req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/a.txt", nil)
	policyReq, _, evaluated, err := iam.evaluateBucketPolicy(bucket, "/a.txt", string(s3_constants.ACTION_READ), "*", req, nil)
	require.NoError(t, err)
	assert.False(t, evaluated, "no statement matches an object tagged CLEAN")
	assert.Equal(t, []string{"CLEAN"}, policy_engine.RequestConditionValues(policyReq)["s3:ExistingObjectTag/ScanStatus"])
}

// A tracked request is checked again on the version it is serving, not on
// the one that became current while it ran.
func TestEvaluateBucketPolicyRechecksTheServedVersion(t *testing.T) {
	const bucket = "scan-bucket"
	engine := NewBucketPolicyEngine()
	require.NoError(t, engine.engine.SetBucketPolicy(bucket, `{"Version":"2012-10-17","Statement":[{
		"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+bucket+`/*",
		"Condition":{"StringNotEquals":{"s3:ExistingObjectTag/ScanStatus":"CLEAN"}}}]}`))
	iam := &IdentityAccessManagement{policyEngine: engine}
	iam.objectEntryForPolicy = func(*http.Request, string, string) (map[string][]byte, bool) {
		return map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "ScanStatus": []byte("CLEAN")}, true
	}

	req := httptest.NewRequest(http.MethodGet, "/"+bucket+"/a.txt", nil)
	req = req.WithContext(context.WithValue(req.Context(), servedObjectEntriesKey{}, &sync.Map{}))
	recordServedObjectEntry(req, bucket, "/a.txt", map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "ScanStatus": []byte("INFECTED")})

	_, allowed, evaluated, err := iam.evaluateBucketPolicy(bucket, "/a.txt", string(s3_constants.ACTION_READ), "*", req, nil)
	require.NoError(t, err)
	assert.True(t, evaluated && !allowed, "the served version is not tagged CLEAN")
}

// The first request on a bucket whose policy is not loaded yet is decided
// like any later one.
func TestColdBucketDecidesExistingObjectTagDenyOnObjectTags(t *testing.T) {
	const (
		bucket    = "scan-bucket"
		accessKey = "LOCALSCANKEY00000001"
		secretKey = "local-scan-secret-for-loopback-only"
	)
	objects := map[string]string{"scanned/clean.txt": "CLEAN", "scanned/infected.txt": "INFECTED"}
	want := map[string]s3err.ErrorCode{"scanned/clean.txt": s3err.ErrNone, "scanned/infected.txt": s3err.ErrAccessDenied}

	for key, code := range want {
		iam := &IdentityAccessManagement{
			hashes:       make(map[string]*sync.Pool),
			hashCounters: make(map[string]*int32),
		}
		require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
			Identities: []*iam_pb.Identity{{
				Name:        "app",
				Actions:     []string{"Read"},
				Credentials: []*iam_pb.Credential{{AccessKey: accessKey, SecretKey: secretKey}},
			}},
		}))
		iam.policyEngine = NewBucketPolicyEngine()
		iam.primeBucketForIAM = func(b string) s3err.ErrorCode {
			require.NoError(t, iam.policyEngine.engine.SetBucketPolicy(b, `{"Version":"2012-10-17","Statement":[{
				"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+b+`/scanned/*",
				"Condition":{"StringNotEquals":{"s3:ExistingObjectTag/ScanStatus":"CLEAN"}}}]}`))
			return s3err.ErrNone
		}
		iam.objectEntryForPolicy = func(r *http.Request, b, object string) (map[string][]byte, bool) {
			value, found := objects[strings.TrimPrefix(object, "/")]
			return map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "ScanStatus": []byte(value)}, found
		}

		req := mustNewRequest(http.MethodGet, "http://127.0.0.1:9000/"+bucket+"/"+key, 0, nil, t)
		require.NoError(t, signRequestV4(req, accessKey, secretKey))
		req = mux.SetURLVars(req, map[string]string{"bucket": bucket, "object": key})
		_, got := iam.authRequest(req, s3_constants.ACTION_READ)
		assert.Equal(t, code, got, key)
	}
}

// A handler changing the entry it served after the check leaves the recorded
// tags as they were authorized.
func TestServedObjectEntryKeepsTheTagsAuthorized(t *testing.T) {
	req := httptest.NewRequest(http.MethodPut, "/scan-bucket/a.txt?tagging", nil)
	req = req.WithContext(context.WithValue(req.Context(), servedObjectEntriesKey{}, &sync.Map{}))
	extended := map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "ScanStatus": []byte("CLEAN")}
	recordServedObjectEntry(req, "scan-bucket", "/a.txt", extended)

	delete(extended, s3_constants.AmzObjectTaggingPrefix+"ScanStatus")
	extended[s3_constants.AmzObjectTaggingPrefix+"ScanStatus"] = []byte("INFECTED")

	served, found := servedObjectEntry(req, "scan-bucket", "/a.txt")
	require.True(t, found)
	assert.Equal(t, "CLEAN", string(served[s3_constants.AmzObjectTaggingPrefix+"ScanStatus"]))

	// They say nothing about another version, which DeleteObjects can name too.
	_, found = servedObjectEntry(objectKeyPolicyRequest(req, http.MethodDelete, "scan-bucket", "a.txt", "v2"), "scan-bucket", "/a.txt")
	assert.False(t, found)
}

// An object read without any extended attributes has no tags, so an IfExists
// Deny on one of its tags covers it.
func TestListMetadataIfExistsDenyOnObjectWithoutAttributes(t *testing.T) {
	s3a := newPutTestServer(t, startFakeFiler(t, &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{}}))
	s3a.policyEngine = NewBucketPolicyEngine()
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{
		"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*",
		"Condition":{"StringEqualsIfExists":{"s3:ExistingObjectTag/status":"private"}}}]}`))
	req := httptest.NewRequest(http.MethodGet, "/b?list-type=2", nil)
	metadataOf := s3a.listMetadataFor(req, "b")

	assert.Nil(t, metadataOf("bare.txt", &filer_pb.Entry{Name: "bare.txt"}))
	assert.Nil(t, metadataOf("private.txt", &filer_pb.Entry{Name: "private.txt",
		Extended: map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "status": []byte("private")}}))
	assert.NotNil(t, metadataOf("public.txt", &filer_pb.Entry{Name: "public.txt",
		Extended: map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "status": []byte("public")}}))
}

func TestRecheckPolicyForKeyWithLookupIfExistsOnObjectWithoutAttributes(t *testing.T) {
	filerImpl := &ambiguousPutFiler{
		entries: map[string]*filer_pb.Entry{
			"/buckets/src-bucket/src-key": {Name: "src-key"},
		},
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("src-bucket", &BucketConfig{Name: "src-bucket"})
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("src-bucket", `{"Version":"2012-10-17","Statement":[{
		"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::src-bucket/*",
		"Condition":{"StringEqualsIfExists":{"s3:ExistingObjectTag/status":"public"}}}]}`))

	identity := &Identity{Name: "tagged-user", PrincipalArn: "arn:aws:iam::123456789012:user/tagged"}
	req := httptest.NewRequest(http.MethodPut, "/dst-bucket/dst-key", nil)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), identity))
	assert.Equal(t, s3err.ErrNone,
		s3a.recheckPolicyForKeyWithLookup(req, http.MethodGet, "src-bucket", "src-key", "", string(s3_constants.ACTION_READ), "test"),
		"an object without tags matches an IfExists Allow on one")

	filerImpl.entries["/buckets/src-bucket/src-key"].Extended = map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "status": []byte("private")}
	assert.Equal(t, s3err.ErrAccessDenied,
		s3a.recheckPolicyForKeyWithLookup(req, http.MethodGet, "src-bucket", "src-key", "", string(s3_constants.ACTION_READ), "test"))
}
