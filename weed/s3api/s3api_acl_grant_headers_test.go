package s3api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// describeGrants has one line per grant, "grantee permission".
func describeGrants(grants []*s3.Grant) (lines []string) {
	for _, grant := range grants {
		grantee := aws.StringValue(grant.Grantee.ID)
		if uri := aws.StringValue(grant.Grantee.URI); uri != "" {
			grantee = uri[strings.LastIndex(uri, "/")+1:]
		}
		lines = append(lines, grantee+" "+aws.StringValue(grant.Permission))
	}
	return lines
}

// PutObjectAcl and PutBucketAcl take the grants from the x-amz-grant-* headers, in every
// way to write them, and from the signed query of a presigned URL. They replace the ACL as
// one in the body does, so the owner is only in it if named.
func TestExtractAclFromGrantHeaders(t *testing.T) {
	everyone := s3_constants.GranteeGroupAllUsers
	for _, tt := range []struct {
		name   string
		header http.Header
		query  string
		want   []string
		code   s3err.ErrorCode
	}{
		{name: "quoted", header: http.Header{s3_constants.AmzAclRead: {`uri="` + everyone + `"`}}, want: []string{"AllUsers READ"}},
		{name: "as in the examples of the AWS CLI", header: http.Header{s3_constants.AmzAclFullControl: {`id=owner-id,emailaddress=alice@example.com`}, s3_constants.AmzAclRead: {`uri=` + everyone}},
			want: []string{"owner-id FULL_CONTROL", "alice FULL_CONTROL", "AllUsers READ"}},
		{name: "other case and spaces", header: http.Header{s3_constants.AmzAclReadAcp: {`URI = ` + everyone + ` , ID = "alice"`}}, want: []string{"AllUsers READ_ACP", "alice READ_ACP"}},
		{name: "several lines", header: http.Header{s3_constants.AmzAclWriteAcp: {`id=alice`, `id="owner-id"`}}, want: []string{"alice WRITE_ACP", "owner-id WRITE_ACP"}},
		{name: "signed query", query: "&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=k&x-amz-grant-read=" + url.QueryEscape("uri="+everyone), want: []string{"AllUsers READ"}},
		{name: "canned ACL in the signed query", query: "&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=k&x-amz-acl=public-read", want: []string{"owner-id FULL_CONTROL", "AllUsers READ"}},
		{name: "query and header differ", header: http.Header{s3_constants.AmzCannedAcl: {"private"}}, query: "&x-amz-acl=public-read", code: s3err.ErrInvalidRequest},
		{name: "two canned ACLs", header: http.Header{s3_constants.AmzCannedAcl: {"public-read", "private"}}, code: s3err.ErrInvalidRequest},
		{name: "canned ACL and grants", header: http.Header{s3_constants.AmzCannedAcl: {"private"}, s3_constants.AmzAclRead: {"id=alice"}}, code: s3err.ErrCannedAclWithGrants},
		{name: "unknown account", header: http.Header{s3_constants.AmzAclRead: {"id=bob"}}, code: s3err.ErrInvalidRequest},
		{name: "unknown type", header: http.Header{s3_constants.AmzAclRead: {"name=alice"}}, code: s3err.ErrInvalidRequest},
		{name: "no value", header: http.Header{s3_constants.AmzAclRead: {"id="}}, code: s3err.ErrInvalidRequest},
		{name: "no type", header: http.Header{s3_constants.AmzAclRead: {"alice"}}, code: s3err.ErrInvalidRequest},
		{name: "missing comma", header: http.Header{s3_constants.AmzAclRead: {`id="alice" id="owner-id"`}}, code: s3err.ErrInvalidRequest},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPut, "/bucket/object?acl"+tt.query, http.NoBody)
			for header, values := range tt.header {
				for _, value := range values {
					r.Header.Add(header, value)
				}
			}
			grants, code := ExtractAcl(r, grantPermissionAccounts{}, "", "owner-id", "owner-id", "owner-id")
			require.Equal(t, tt.code, code)
			require.Equal(t, tt.want, describeGrants(grants))
		})
	}
}

// Policies decide on the ACL in the headers, so a body cannot set another one.
func TestExtractAclRefusesHeaderWithBody(t *testing.T) {
	for _, header := range []string{s3_constants.AmzCannedAcl, s3_constants.AmzAclRead} {
		r := httptest.NewRequest(http.MethodPut, "/bucket/object?acl", strings.NewReader(aclRequestBody("<Permission>READ</Permission>")))
		r.Header.Set(header, map[string]string{s3_constants.AmzCannedAcl: "private", s3_constants.AmzAclRead: "id=alice"}[header])
		grants, code := ExtractAcl(r, grantPermissionAccounts{}, "", "owner-id", "owner-id", "owner-id")
		require.Equal(t, s3err.ErrUnexpectedContent, code, header)
		require.Empty(t, grants, header)
	}
}

// An empty ACL header sets no ACL, so a policy that asks for one does not see it.
func TestPoliciesDoNotSeeEmptyACLHeaders(t *testing.T) {
	for _, header := range []string{s3_constants.AmzCannedAcl, s3_constants.AmzAclFullControl, s3_constants.AmzAclRead, s3_constants.AmzAclReadAcp, s3_constants.AmzAclWrite, s3_constants.AmzAclWriteAcp} {
		value := `id="alice"`
		if header == s3_constants.AmzCannedAcl {
			value = "private"
		}
		for operator, expected := range map[string]string{"Null": "true", "StringNotEquals": value} {
			condition, err := json.Marshal(map[string]map[string]string{operator: {"s3:" + strings.ToLower(header): expected}})
			require.NoError(t, err)
			document := func(principal string) string {
				return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` + principal + `"Action":"s3:*","Resource":"arn:aws:s3:::bucket"},
					{"Effect":"Deny",` + principal + `"Action":"s3:PutBucketAcl","Resource":"arn:aws:s3:::bucket","Condition":` + string(condition) + `}]}`
			}
			for _, policyOf := range []string{"bucket", "user"} {
				iam := &IdentityAccessManagement{isAuthEnabled: true, policyEngine: NewBucketPolicyEngine()}
				alice := &Identity{Name: "alice", Account: &AccountAdmin}
				if policyOf == "bucket" {
					require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("bucket", document(`"Principal":"*",`)))
				} else {
					require.NoError(t, iam.PutPolicy("p", document("")))
					alice.PolicyNames = []string{"p"}
				}
				for _, tt := range []struct {
					values []string
					want   s3err.ErrorCode
				}{
					{nil, s3err.ErrAccessDenied},
					{[]string{""}, s3err.ErrAccessDenied},
					{[]string{value}, s3err.ErrNone},
				} {
					r := mux.SetURLVars(httptest.NewRequest(http.MethodPut, "/bucket?acl", nil), map[string]string{"bucket": "bucket"})
					if tt.values != nil {
						r.Header[header] = tt.values
					}
					require.Equal(t, tt.want, iam.authorizeRequest(r, alice, s3_constants.ACTION_WRITE_ACP), "%s %q, %s in the policy of the %s", header, tt.values, operator, policyOf)
				}
			}
		}
	}
}

// A Deny also looks at the grants as they were sent, where an empty header is missing, too.
func TestDenyDoesNotSeeEmptyGrantHeaders(t *testing.T) {
	document := func(principal string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` + principal + `"Action":"s3:*","Resource":"arn:aws:s3:::bucket"},
			{"Effect":"Deny",` + principal + `"Action":"s3:PutBucketAcl","Resource":"arn:aws:s3:::bucket",
			"Condition":{"Null":{"s3:x-amz-grant-full-control":"true"},"StringLike":{"s3:x-amz-grant-read":"*"}}}]}`
	}
	for _, policyOf := range []string{"bucket", "user"} {
		iam := &IdentityAccessManagement{isAuthEnabled: true, policyEngine: NewBucketPolicyEngine()}
		alice := &Identity{Name: "alice", Account: &AccountAdmin}
		if policyOf == "bucket" {
			require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("bucket", document(`"Principal":"*",`)))
		} else {
			require.NoError(t, iam.PutPolicy("p", document("")))
			alice.PolicyNames = []string{"p"}
		}
		for _, tt := range []struct {
			name   string
			header http.Header
			want   s3err.ErrorCode
		}{
			{"none", http.Header{}, s3err.ErrNone},
			{"empty", http.Header{s3_constants.AmzAclFullControl: {""}, s3_constants.AmzAclRead: {""}}, s3err.ErrNone},
			{"read", http.Header{s3_constants.AmzAclFullControl: {""}, s3_constants.AmzAclRead: {"id=alice"}}, s3err.ErrAccessDenied},
		} {
			r := mux.SetURLVars(httptest.NewRequest(http.MethodPut, "/bucket?acl", nil), map[string]string{"bucket": "bucket"})
			r.Header = tt.header
			require.Equal(t, tt.want, iam.authorizeRequest(r, alice, s3_constants.ACTION_WRITE_ACP), "%s, policy of the %s", tt.name, policyOf)
		}
	}
}

// Whoever is granted what in the headers is for policies to decide, whatever the operation
// and however the request and the policy write the grantee.
func TestPoliciesSeeGrantsHoweverWritten(t *testing.T) {
	everyone := s3_constants.GranteeGroupAllUsers
	same := []string{"uri=" + everyone, `uri="` + everyone + `"`, ` URI = "` + everyone + `"`}
	others := []string{"", "id=alice", "uri=" + s3_constants.GranteeGroupAuthenticatedUsers, "id=alice,uri=" + everyone}
	engine := policy.NewPolicyEngine()
	require.NoError(t, engine.Initialize(&policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"}))
	s3iam := &S3IAMIntegration{}

	for _, request := range []struct {
		name, method, path, object string
		action                     Action
	}{
		{"PutObject", http.MethodPut, "/bucket/key", "key", s3_constants.ACTION_WRITE},
		{"ACL of PutObject", http.MethodPut, "/bucket/key", "key", s3_constants.ACTION_WRITE_ACP},
		{"CreateMultipartUpload", http.MethodPost, "/bucket/key?uploads", "key", s3_constants.ACTION_WRITE},
		{"PutObjectAcl", http.MethodPut, "/bucket/key?acl", "key", s3_constants.ACTION_WRITE_ACP},
		{"PutObjectAcl of a version", http.MethodPut, "/bucket/key?acl&versionId=v", "key", s3_constants.ACTION_WRITE_ACP},
		{"PutBucketAcl", http.MethodPut, "/bucket?acl", "", s3_constants.ACTION_WRITE_ACP},
		{"CreateBucket", http.MethodPut, "/bucket", "", s3_constants.ACTION_ADMIN},
	} {
		// denied reports whether a Deny with the condition holds, in a bucket policy and in one of the IAM.
		denied := func(operator, value, header string) (bool, bool) {
			r := httptest.NewRequest(request.method, request.path, nil)
			r = mux.SetURLVars(r, map[string]string{"bucket": "bucket", "object": request.object})
			if header != "" {
				r.Header.Set(s3_constants.AmzAclRead, header)
			}
			r, code := putObjectACLPolicyRequest(r, request.action, "bucket", request.object)
			require.Equal(t, s3err.ErrNone, code)

			document := policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{{Effect: "Deny", Action: []string{"s3:*"}, Resource: []string{"*"},
				Condition: map[string]map[string]interface{}{operator: {"s3:x-amz-grant-read": value}}}}}
			result, err := engine.EvaluatePolicyDocument(t.Context(), &policy.EvaluationContext{Principal: "alice", Action: "s3:PutObject", Resource: "arn:aws:s3:::bucket/key",
				RequestContext: s3iam.extractRequestContext(r), OriginalGrants: policy_engine.OriginalGrantConditionsFromRequest(r)}, "p", &document, policy.EffectAllow)
			require.NoError(t, err)

			buckets := policy_engine.NewPolicyEngine()
			statement, err := json.Marshal(map[string]interface{}{"Version": "2012-10-17", "Statement": []interface{}{map[string]interface{}{"Effect": "Deny", "Principal": "*", "Action": "s3:*", "Resource": "arn:aws:s3:::bucket/*",
				"Condition": map[string]interface{}{operator: map[string]string{"s3:x-amz-grant-read": value}}}}})
			require.NoError(t, err)
			require.NoError(t, buckets.SetBucketPolicy("bucket", string(statement)))
			decision := buckets.EvaluatePolicy("bucket", &policy_engine.PolicyEvaluationArgs{Action: "s3:PutObject", Resource: "arn:aws:s3:::bucket/key", Principal: "alice",
				Conditions: policy_engine.RequestConditionValues(r), OriginalGrantConditions: policy_engine.OriginalGrantConditionsFromRequest(r)})
			return decision == policy_engine.PolicyResultDeny, result.Effect == policy.EffectDeny
		}
		check := func(operator, value, header string, want bool) {
			inBucket, inIAM := denied(operator, value, header)
			require.Equal(t, want, inBucket, "%s with %q, bucket policy with %s %q", request.name, header, operator, value)
			require.Equal(t, want, inIAM, "%s with %q, IAM policy with %s %q", request.name, header, operator, value)
		}
		for _, value := range same {
			for _, header := range same {
				check("StringEquals", value, header, true)
				check("StringNotEquals", value, header, false)
				check("StringLike", strings.Replace(value, "AllUsers", "*", 1), header, true)
			}
			for _, header := range others {
				check("StringEquals", value, header, false)
				check("StringNotEquals", value, header, true)
			}
		}
		check("StringLike", "*AllUsers*", "id=alice,uri="+everyone, true)
		// A pattern that is no list of grantees holds for the header as it was sent.
		check("StringLike", `URI = "http://acs.amazonaws.com/groups/*`, `URI = "`+everyone+`"`, true)
		check("StringLikeIfExists", `*=http*AllUsers`, "uri="+everyone, true)
		check("Null", "true", "uri="+everyone, false)
		check("Null", "true", "", true)
	}
}

// A bucket policy that allows a request does not get it past a Deny of the IAM, which
// holds for the grants as sent there, too.
func TestExplicitDenyCheckSeesGrantsAsSent(t *testing.T) {
	manager := newTestSTSIntegrationManager(t)
	require.NoError(t, manager.CreatePolicy(t.Context(), "", "NoPublicGrants", &policy.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy.Statement{{Effect: "Deny", Action: []string{"s3:PutBucketAcl"}, Resource: []string{"*"},
			Condition: map[string]map[string]interface{}{"StringLike": {"s3:x-amz-grant-read": `uri = "http://acs.amazonaws.com/groups/global/*`}}}},
	}))
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
	identity := &Identity{Name: "alice", PolicyNames: []string{"NoPublicGrants"}}
	for header, want := range map[string]bool{`uri = "` + s3_constants.GranteeGroupAllUsers + `"`: true, "id=alice": false} {
		r := httptest.NewRequest(http.MethodPut, "/bucket?acl", nil)
		r.Header.Set(s3_constants.AmzAclRead, header)
		require.Equal(t, want, iam.isActionExplicitlyDeniedByIAM(r, identity, "arn:aws:iam::"+defaultAccountID+":user/alice", "s3:PutBucketAcl", "arn:aws:s3:::bucket", false), header)
	}
}
