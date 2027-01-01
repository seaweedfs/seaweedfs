package s3api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// conditionKeyChecks returns, by the place that builds the condition values, what tells
// whether a statement with the condition applies to a request.
func conditionKeyChecks(t *testing.T, condition map[string]map[string]any) map[string]func(r *http.Request, action Action, object string) bool {
	const bucket, principal = "bucket", "arn:aws:iam::" + defaultAccountID + ":user/alice"
	document := func(effect string, withPrincipal bool) string {
		statement := map[string]any{"Effect": effect, "Action": "s3:*", "Resource": []string{"arn:aws:s3:::bucket", "arn:aws:s3:::bucket/*"}, "Condition": condition}
		if withPrincipal {
			statement["Principal"] = "*"
		}
		return mustPolicy(t, map[string]any{"Version": "2012-10-17", "Statement": []any{statement}})
	}
	bucketPolicy := NewBucketPolicyEngine()
	require.NoError(t, bucketPolicy.engine.SetBucketPolicy(bucket, document("Allow", true)))

	manager := newTestSTSIntegrationManager(t)
	for _, effect := range []string{"Allow", "Deny"} {
		require.NoError(t, manager.CreatePolicy(t.Context(), "", effect, &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{
			Effect: effect, Action: []string{"s3:*"}, Resource: []string{"arn:aws:s3:::bucket", "arn:aws:s3:::bucket/*"}, Condition: condition,
		}}}))
	}
	s3iam := NewS3IAMIntegration(manager, "")
	iam := &IdentityAccessManagement{iamIntegration: s3iam}
	require.NoError(t, iam.PutPolicy("attached", document("Allow", false)))

	return map[string]func(*http.Request, Action, string) bool{
		"bucket policy": func(r *http.Request, action Action, object string) bool {
			allowed, evaluated, err := bucketPolicy.EvaluatePolicy(bucket, object, string(action), principal, r, nil, nil)
			require.NoError(t, err)
			return allowed && evaluated
		},
		"attached policy": func(r *http.Request, action Action, object string) bool {
			return iam.evaluateIAMPolicies(r, &Identity{Name: "alice", Account: &AccountAdmin, PolicyNames: []string{"attached"}}, action, bucket, object)
		},
		"IAM integration": func(r *http.Request, action Action, object string) bool {
			identity := &IAMIdentity{Name: "alice", Principal: principal, PolicyNames: []string{"Allow"}}
			return s3iam.AuthorizeAction(t.Context(), identity, action, bucket, object, r) == s3err.ErrNone
		},
		"explicit denial": func(r *http.Request, action Action, object string) bool {
			identity := &Identity{Name: "alice", Account: &AccountAdmin, PolicyNames: []string{"Deny"}}
			return iam.isActionExplicitlyDeniedByApplicablePolicies(r, identity, action, bucket, object)
		},
	}
}

// prefix, delimiter and max-keys are parameters of listings. On other requests they give
// s3:prefix, s3:delimiter and s3:max-keys no value.
func TestListingConditionKeysAreForListings(t *testing.T) {
	for key, value := range map[string]string{"prefix": "home/", "delimiter": "/", "max-keys": "5"} {
		has := conditionKeyChecks(t, map[string]map[string]any{"StringEquals": {"s3:" + key: value}})
		hasNot := conditionKeyChecks(t, map[string]map[string]any{"Null": {"s3:" + key: "true"}})
		ifExists := conditionKeyChecks(t, map[string]map[string]any{"StringEqualsIfExists": {"s3:" + key: "another"}})
		negated := conditionKeyChecks(t, map[string]map[string]any{"StringNotEquals": {"s3:" + key: value}})
		for _, tc := range []struct {
			method, object, query string
			action                Action
			want                  bool
		}{
			{http.MethodGet, "", "", s3_constants.ACTION_LIST, true},
			{http.MethodGet, "", "list-type=2&", s3_constants.ACTION_LIST, true},
			{http.MethodGet, "", "versions&", s3_constants.ACTION_LIST, true},
			{http.MethodGet, "", "uploads&", s3_constants.ACTION_READ, key != "max-keys"},
			{http.MethodHead, "", "", s3_constants.ACTION_READ, false},
			{http.MethodGet, "", "policy&", s3_constants.ACTION_READ, false},
			{http.MethodGet, "", "website&", s3_constants.ACTION_READ, false}, // needs s3:ListBucket
			{http.MethodPut, "", "policy&", s3_constants.ACTION_PUT_BUCKET_POLICY, false},
			{http.MethodPut, "", "", s3_constants.ACTION_ADMIN, false},
			{http.MethodDelete, "", "", s3_constants.ACTION_DELETE_BUCKET, false},
			{http.MethodGet, "key", "", s3_constants.ACTION_READ, false},
			{http.MethodGet, "key", "list-type=2&", s3_constants.ACTION_READ, false},
			{http.MethodHead, "key", "", s3_constants.ACTION_READ, false},
			{http.MethodPut, "key", "", s3_constants.ACTION_WRITE, false},
			{http.MethodPost, "key", "uploads&", s3_constants.ACTION_WRITE, false},
			{http.MethodDelete, "key", "", s3_constants.ACTION_WRITE, false},
		} {
			r := httptest.NewRequest(tc.method, "/bucket/"+tc.object+"?"+tc.query+key+"="+value, nil)
			r = mux.SetURLVars(r, map[string]string{"bucket": "bucket", "object": tc.object})
			for place := range has {
				require.Equal(t, tc.want, has[place](r, tc.action, tc.object), "%s: value of %s %s", place, r.Method, r.RequestURI)
				require.Equal(t, !tc.want, hasNot[place](r, tc.action, tc.object), "%s: no value of %s %s", place, r.Method, r.RequestURI)
				require.Equal(t, !tc.want, negated[place](r, tc.action, tc.object), "%s: not the value of %s %s", place, r.Method, r.RequestURI)
				require.Equal(t, !tc.want, ifExists[place](r, tc.action, tc.object), "%s: another value, if any, of %s %s", place, r.Method, r.RequestURI)
			}
		}
	}
}

// Headers about a new object give their keys a value where an object is uploaded.
func TestUploadConditionKeysAreForUploads(t *testing.T) {
	has := conditionKeyChecks(t, map[string]map[string]any{"StringEquals": {"s3:x-amz-server-side-encryption": "AES256"}})
	for _, tc := range []struct {
		method, object, query string
		action                Action
		want                  bool
	}{
		{http.MethodPut, "key", "", s3_constants.ACTION_WRITE, true},
		{http.MethodPost, "key", "?uploads", s3_constants.ACTION_WRITE, true},
		{http.MethodPut, "key", "?partNumber=1&uploadId=u", s3_constants.ACTION_WRITE, false},
		{http.MethodGet, "key", "", s3_constants.ACTION_READ, false},
		{http.MethodDelete, "key", "", s3_constants.ACTION_WRITE, false},
		{http.MethodPut, "", "?policy", s3_constants.ACTION_PUT_BUCKET_POLICY, false},
		{http.MethodGet, "", "", s3_constants.ACTION_LIST, false},
	} {
		r := httptest.NewRequest(tc.method, "/bucket/"+tc.object+tc.query, nil)
		r = mux.SetURLVars(r, map[string]string{"bucket": "bucket", "object": tc.object})
		r.Header.Set(s3_constants.AmzServerSideEncryption, "AES256")
		for place := range has {
			require.Equal(t, tc.want, has[place](r, tc.action, tc.object), "%s: %s %s", place, r.Method, r.RequestURI)
		}
	}
}

// The parameters of ListBuckets select buckets. Whether one of them can be listed is asked
// for a listing without parameters.
func TestListBucketsParametersAreNoListingConditions(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/?prefix=home/&delimiter=/&max-keys=5", nil)
	for prefix, want := range map[string]bool{"home/": false, "": true} {
		for place, applies := range conditionKeyChecks(t, map[string]map[string]any{"StringEquals": {"s3:prefix": prefix}}) {
			require.Equal(t, want, applies(r, s3_constants.ACTION_LIST, ""), "%s: prefix %q", place, prefix)
		}
	}
	for place, applies := range conditionKeyChecks(t, map[string]map[string]any{"Null": {"s3:delimiter": "true", "s3:max-keys": "true"}}) {
		require.True(t, applies(r, s3_constants.ACTION_LIST, ""), place)
	}
}

// An upload can create its bucket, which then does not get the ACL and the ownership in the
// headers of the upload.
func TestBucketOfAnUploadIsNotCreatedWithItsHeaders(t *testing.T) {
	for header, value := range map[string]string{s3_constants.AmzCannedAcl: "private", s3_constants.AmzObjectOwnership: "BucketOwnerEnforced"} {
		iam := &IdentityAccessManagement{isAuthEnabled: true}
		require.NoError(t, iam.PutPolicy("create", mustPolicy(t, map[string]any{"Version": "2012-10-17", "Statement": []any{map[string]any{
			"Effect": "Allow", "Action": "s3:CreateBucket", "Resource": "*", "Condition": map[string]any{"StringEquals": map[string]any{"s3:" + header: value}},
		}}})))
		alice := &Identity{Name: "alice", Account: &AccountAdmin, PolicyNames: []string{"create"}}
		s3a := &S3ApiServer{iam: iam}

		upload := mux.SetURLVars(httptest.NewRequest(http.MethodPut, "/bucket/key", nil), map[string]string{"bucket": "bucket", "object": "key"})
		upload.Header.Set(header, value)
		require.False(t, s3a.verifyBucketAdmin(upload, alice, "bucket", ""), header)
		require.Equal(t, value, upload.Header.Get(header))

		create := mux.SetURLVars(httptest.NewRequest(http.MethodPut, "/bucket", nil), map[string]string{"bucket": "bucket"})
		create.Header.Set(header, value)
		require.Equal(t, s3err.ErrNone, iam.authorizeRequest(create, alice, s3_constants.ACTION_ADMIN), header)
	}
}
