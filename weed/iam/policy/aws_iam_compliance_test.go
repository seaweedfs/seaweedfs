package policy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAWSIAMMatch(t *testing.T) {
	evalCtx := &EvaluationContext{
		RequestContext: map[string]interface{}{
			"aws:username":      "testuser",
			"saml:username":     "john.doe",
			"oidc:sub":          "user123",
			"aws:userid":        "AIDACKCEVSQ6C2EXAMPLE",
			"aws:principaltype": "User",
		},
	}

	tests := []struct {
		name     string
		pattern  string
		value    string
		evalCtx  *EvaluationContext
		expected bool
	}{
		// Case insensitivity tests
		{
			name:     "case insensitive exact match",
			pattern:  "S3:GetObject",
			value:    "s3:getobject",
			evalCtx:  evalCtx,
			expected: true,
		},
		{
			name:     "case insensitive wildcard match",
			pattern:  "S3:Get*",
			value:    "s3:getobject",
			evalCtx:  evalCtx,
			expected: true,
		},
		// Policy variable expansion tests
		{
			name:     "AWS username variable expansion",
			pattern:  "arn:aws:s3:::mybucket/${aws:username}/*",
			value:    "arn:aws:s3:::mybucket/testuser/document.pdf",
			evalCtx:  evalCtx,
			expected: true,
		},
		{
			name:     "SAML username variable expansion",
			pattern:  "home/${saml:username}/*",
			value:    "home/john.doe/private.txt",
			evalCtx:  evalCtx,
			expected: true,
		},
		{
			name:     "OIDC subject variable expansion",
			pattern:  "users/${oidc:sub}/data",
			value:    "users/user123/data",
			evalCtx:  evalCtx,
			expected: true,
		},
		// Mixed case and variable tests
		{
			name:     "case insensitive with variable",
			pattern:  "S3:GetObject/${aws:username}/*",
			value:    "s3:getobject/testuser/file.txt",
			evalCtx:  evalCtx,
			expected: true,
		},
		// Universal wildcard
		{
			name:     "universal wildcard",
			pattern:  "*",
			value:    "anything",
			evalCtx:  evalCtx,
			expected: true,
		},
		// Question mark wildcard
		{
			name:     "question mark wildcard",
			pattern:  "file?.txt",
			value:    "file1.txt",
			evalCtx:  evalCtx,
			expected: true,
		},
		// No match cases
		{
			name:     "no match different pattern",
			pattern:  "s3:PutObject",
			value:    "s3:GetObject",
			evalCtx:  evalCtx,
			expected: false,
		},
		{
			name:     "variable not expanded due to missing context",
			pattern:  "users/${aws:username}/data",
			value:    "users/${aws:username}/data",
			evalCtx:  nil,
			expected: false, // as in AWS, a variable without a value matches nothing
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := awsIAMMatch(tt.pattern, tt.value, tt.evalCtx)
			assert.Equal(t, tt.expected, result, "AWS IAM match result should match expected")
		})
	}
}

func TestMatchesActionsMultipartExpansion(t *testing.T) {
	engine := &PolicyEngine{initialized: true}
	evalCtx := &EvaluationContext{}

	tests := []struct {
		name            string
		actions         []string
		requestedAction string
		expected        bool
	}{
		{
			name:            "PutObject directly matches PutObject",
			actions:         []string{"s3:PutObject"},
			requestedAction: "s3:PutObject",
			expected:        true,
		},
		{
			name:            "PutObject implicitly allows CreateMultipartUpload",
			actions:         []string{"s3:PutObject"},
			requestedAction: "s3:CreateMultipartUpload",
			expected:        true,
		},
		{
			name:            "PutObject implicitly allows UploadPart",
			actions:         []string{"s3:PutObject"},
			requestedAction: "s3:UploadPart",
			expected:        true,
		},
		{
			name:            "PutObject implicitly allows CompleteMultipartUpload",
			actions:         []string{"s3:PutObject"},
			requestedAction: "s3:CompleteMultipartUpload",
			expected:        true,
		},
		{
			name:            "PutObject implicitly allows AbortMultipartUpload",
			actions:         []string{"s3:PutObject"},
			requestedAction: "s3:AbortMultipartUpload",
			expected:        true,
		},
		{
			name:            "PutObject implicitly allows ListMultipartUploadParts",
			actions:         []string{"s3:PutObject"},
			requestedAction: "s3:ListMultipartUploadParts",
			expected:        true,
		},
		{
			name:            "PutObject implicitly allows ListBucketMultipartUploads",
			actions:         []string{"s3:PutObject"},
			requestedAction: "s3:ListBucketMultipartUploads",
			expected:        true,
		},
		{
			name:            "PutObject does not allow GetObject",
			actions:         []string{"s3:PutObject"},
			requestedAction: "s3:GetObject",
			expected:        false,
		},
		{
			name:            "GetObject does not allow CreateMultipartUpload",
			actions:         []string{"s3:GetObject"},
			requestedAction: "s3:CreateMultipartUpload",
			expected:        false,
		},
		{
			name:            "wildcard s3:Put* implicitly allows multipart via PutObject match",
			actions:         []string{"s3:Put*"},
			requestedAction: "s3:CreateMultipartUpload",
			expected:        true,
		},
		{
			name:            "case-insensitive multipart action lookup",
			actions:         []string{"s3:PutObject"},
			requestedAction: "S3:CREATEMULTIPARTUPLOAD",
			expected:        true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := engine.matchesActions(tt.actions, tt.requestedAction, evalCtx)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestExpandPolicyVariables(t *testing.T) {
	evalCtx := &EvaluationContext{
		RequestContext: map[string]interface{}{
			"aws:username":  "alice",
			"saml:username": "alice.smith",
			"oidc:sub":      "sub123",
		},
	}

	tests := []struct {
		name     string
		pattern  string
		evalCtx  *EvaluationContext
		expected string
	}{
		{
			name:     "expand aws username",
			pattern:  "home/${aws:username}/documents/*",
			evalCtx:  evalCtx,
			expected: "home/alice/documents/*",
		},
		{
			name:     "expand multiple variables",
			pattern:  "${aws:username}/${oidc:sub}/data",
			evalCtx:  evalCtx,
			expected: "alice/sub123/data",
		},
		{
			name:     "escaped characters",
			pattern:  "${*}/${?}/${$}{aws:username}",
			evalCtx:  evalCtx,
			expected: "*/?/${aws:username}",
		},
		{
			name:     "no variables to expand",
			pattern:  "static/path/file.txt",
			evalCtx:  evalCtx,
			expected: "static/path/file.txt",
		},
		{
			name:     "nil context",
			pattern:  "home/${aws:username}/file",
			evalCtx:  nil,
			expected: "home/${aws:username}/file",
		},
		{
			name:     "escaped characters, nil request context",
			pattern:  "${*}/${aws:username}",
			evalCtx:  &EvaluationContext{},
			expected: "*/${aws:username}",
		},
		{
			name:     "missing variable in context",
			pattern:  "home/${aws:nonexistent}/file",
			evalCtx:  evalCtx,
			expected: "home/${aws:nonexistent}/file", // Should remain unchanged
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := expandPolicyVariables(tt.pattern, tt.evalCtx)
			assert.Equal(t, tt.expected, result, "Policy variable expansion should match expected")
		})
	}
}

func TestAWSWildcardMatch(t *testing.T) {
	tests := []struct {
		name     string
		pattern  string
		value    string
		expected bool
	}{
		{
			name:     "case insensitive asterisk",
			pattern:  "S3:Get*",
			value:    "s3:getobject",
			expected: true,
		},
		{
			name:     "case insensitive question mark",
			pattern:  "file?.TXT",
			value:    "file1.txt",
			expected: true,
		},
		{
			name:     "mixed wildcards",
			pattern:  "S3:*Object?",
			value:    "s3:getobjects",
			expected: true,
		},
		{
			name:     "no match",
			pattern:  "s3:Put*",
			value:    "s3:GetObject",
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := wildcard.MatchesWildcard(strings.ToLower(tt.pattern), strings.ToLower(tt.value))
			assert.Equal(t, tt.expected, result, "AWS wildcard match should match expected")
		})
	}
}

func TestResourceMatchingIsCaseSensitive(t *testing.T) {
	engine := NewPolicyEngine()
	require.NoError(t, engine.Initialize(&PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"}))
	ctx := context.Background()

	require.NoError(t, engine.AddPolicy("", "object-policy", &PolicyDocument{
		Version: "2012-10-17",
		Statement: []Statement{
			{
				Effect:   "Allow",
				Action:   []string{"S3:GetObject"},
				Resource: []string{"arn:aws:s3:::bucket/report.txt", "arn:aws:s3:::bucket/docs/*"},
			},
		},
	}))

	tests := []struct {
		resource string
		expected Effect
	}{
		{"arn:aws:s3:::bucket/report.txt", EffectAllow},
		{"arn:aws:s3:::bucket/REPORT.txt", EffectDeny},
		{"arn:aws:s3:::BUCKET/report.txt", EffectDeny},
		{"arn:aws:s3:::bucket/docs/a.txt", EffectAllow},
		{"arn:aws:s3:::bucket/DOCS/a.txt", EffectDeny},
	}
	for _, tt := range tests {
		t.Run(tt.resource, func(t *testing.T) {
			result, err := engine.Evaluate(ctx, "", &EvaluationContext{
				Principal: "user",
				Action:    "s3:getobject",
				Resource:  tt.resource,
			}, []string{"object-policy"}, nil)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, result.Effect)
		})
	}
}

func TestArnConditionsInDenyStatements(t *testing.T) {
	const dan, eve = "arn:aws:iam::000000000000:user/dan", "arn:aws:iam::000000000000:user/eve"
	type null struct{}
	tests := []struct {
		operator, pattern string
		value             interface{}
		expected          Effect
	}{
		{"ArnEquals", dan, dan, EffectDeny},
		{"ArnEquals", "arn:aws:iam::*:user/dan", dan, EffectDeny},
		{"ArnLike", "arn:aws:iam::*:user/d?n", dan, EffectDeny},
		{"ArnLike", "arn:aws:iam::*:user/eve", dan, EffectAllow},
		{"ArnLike", "arn:aws:iam::*:user/dan", "arn:aws:iam::000000000000:role/r:user/dan", EffectAllow},
		{"ArnLike", "arn:aws:iam::*:user/eve", nil, EffectAllow},
		{"ArnLike", "arn:aws:iam::*:user/eve", []string{dan, eve}, EffectDeny},
		{"ForAllValues:ArnLike", "arn:aws:iam::*:user/eve", []string{dan, eve}, EffectAllow},
		{"ForAllValues:ArnLike", "arn:aws:iam::*:user/*", []interface{}{dan, eve}, EffectDeny},
		{"ForAllValues:ArnLike", "arn:aws:iam::*:user/eve", nil, EffectDeny},
		{"ForAnyValue:ArnLike", "arn:aws:iam::*:user/eve", nil, EffectAllow},
		{"ArnNotEquals", "arn:aws:iam::*:user/dan", dan, EffectAllow},
		{"ArnNotLike", "arn:aws:iam::*:user/eve", dan, EffectDeny},
		{"ArnNotLike", "arn:aws:iam::*:user/eve", nil, EffectDeny},
		{"ArnNotLike", "arn:aws:iam::*:user/eve", []string{dan, eve}, EffectAllow},
		{"ForAllValues:ArnNotLike", "arn:aws:iam::*:user/eve", []string{dan, eve}, EffectAllow},
		{"ForAnyValue:ArnNotLike", "arn:aws:iam::*:user/eve", []string{dan, eve}, EffectDeny},
		{"ForAnyValue:ArnNotLike", "arn:aws:iam::*:user/eve", []string{}, EffectAllow},
		{"ForAnyValue:ArnNotLike", "arn:aws:iam::*:user/eve", nil, EffectAllow},
		{"ForAnyValue:ArnNotLike", "arn:aws:iam::*:user/eve", null{}, EffectAllow},
		{"ForAnyValue:ArnNotLike", "arn:aws:iam::*:user/eve", []interface{}{eve, map[string]interface{}{"ignored": true}}, EffectAllow},
		{"Null", "true", null{}, EffectDeny},
		{"Null", "false", null{}, EffectAllow},
		{"Null", "false", dan, EffectDeny},
		{"Null", "true", nil, EffectDeny},
		{"Null", "false", nil, EffectAllow},
		{"Null", "true", []interface{}{}, EffectDeny},
		{"Null", "false", []interface{}{}, EffectAllow},
		{"Null", "false", []interface{}{map[string]interface{}{}}, EffectAllow},
		{"Null", "true", []interface{}{map[string]interface{}{}}, EffectDeny},
		{"Null", "true", "arn:aws:iam::000000000000:role/r", EffectAllow},
		{"Null", "false", "arn:aws:iam::000000000000:role/r", EffectDeny},
		{"Null", "false", []interface{}{7.0}, EffectDeny},
		{"ForAnyValue:ArnNotEquals", "arn:aws:iam::*:user/eve", nil, EffectAllow},
		{"ArnLike", "arn:aws:s3:*:*:trusted/*", "arn:aws:s3:${foo:bar}:bad:trusted/x", EffectAllow},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s %s %v", tt.operator, tt.pattern, tt.value), func(t *testing.T) {
			engine := NewPolicyEngine()
			require.NoError(t, engine.Initialize(&PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"}))
			require.NoError(t, engine.AddPolicy("", "p", &PolicyDocument{Version: "2012-10-17", Statement: []Statement{
				{Effect: "Allow", Action: []string{"s3:*"}, Resource: []string{"*"}},
				{Effect: "Deny", Action: []string{"s3:GetObject"}, Resource: []string{"*"},
					Condition: map[string]map[string]interface{}{tt.operator: {"aws:PrincipalArn": tt.pattern}}},
			}}))
			requestContext := map[string]interface{}{"aws:PrincipalArn": tt.value}
			switch tt.value.(type) {
			case nil:
				delete(requestContext, "aws:PrincipalArn")
			case null: // a claim the token has as null
				requestContext["aws:PrincipalArn"] = nil
			}
			result, err := engine.Evaluate(context.Background(), "", &EvaluationContext{
				Principal: dan, Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k", RequestContext: requestContext,
			}, []string{"p"}, nil)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, result.Effect)
		})
	}
}

func TestIfExistsConditions(t *testing.T) {
	tests := []struct {
		operator string
		key      string
		value    interface{}
		context  map[string]interface{}
		expected Effect
	}{
		{"BoolIfExists", "aws:SecureTransport", "false", nil, EffectDeny},
		{"BoolIfExists", "aws:SecureTransport", "false", map[string]interface{}{"aws:SecureTransport": "false"}, EffectDeny},
		{"BoolIfExists", "aws:SecureTransport", "false", map[string]interface{}{"aws:SecureTransport": "true"}, EffectAllow},
		{"Bool", "aws:SecureTransport", "false", nil, EffectAllow},
		{"ForAnyValue:StringEqualsIfExists", "aws:SecureTransport", []string{"false"}, nil, EffectDeny},
		// Not operators: the Deny holds without them.
		{"NullIfExists", "aws:SecureTransport", "true", nil, EffectDeny},
		{"StringLikeIgnoreCaseIfExists", "aws:SecureTransport", "false", nil, EffectDeny},
		{"ArnLikeIfExists", "aws:PrincipalArn", "arn:aws:iam::*:user/eve", nil, EffectDeny},
		{"ArnLikeIfExists", "aws:PrincipalArn", "arn:aws:iam::*:user/eve", map[string]interface{}{"aws:PrincipalArn": "arn:aws:iam::000000000000:user/dan"}, EffectAllow},
		{"ArnNotEqualsIfExists", "aws:PrincipalArn", "arn:aws:iam::*:user/eve", map[string]interface{}{"aws:PrincipalArn": "arn:aws:iam::000000000000:user/dan"}, EffectDeny},
		// The tags of an object that was not read are unknown, not missing.
		{"StringEqualsIfExists", "s3:ExistingObjectTag/team", "a", nil, EffectAllow},
		{"StringNotEqualsIfExists", "s3:existingobjecttag/team", "a", nil, EffectDeny},
		{"StringEqualsIfExists", "s3:ExistingObjectTag/team", "a", tagsOf(t, nil), EffectDeny},
		{"StringEqualsIfExists", "s3:ExistingObjectTag/team", "a", tagsOf(t, map[string][]byte{"X-Amz-Tagging-team": []byte("b")}), EffectAllow},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s %s %v", tt.operator, tt.key, tt.context), func(t *testing.T) {
			engine := NewPolicyEngine()
			require.NoError(t, engine.Initialize(&PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"}))
			require.NoError(t, engine.AddPolicy("", "p", &PolicyDocument{Version: "2012-10-17", Statement: []Statement{
				{Effect: "Allow", Action: []string{"s3:*"}, Resource: []string{"*"}},
				{Effect: "Deny", Action: []string{"s3:GetObject"}, Resource: []string{"*"},
					Condition: map[string]map[string]interface{}{tt.operator: {tt.key: tt.value}}},
			}}))
			result, err := engine.Evaluate(context.Background(), "", &EvaluationContext{
				Principal: "arn:aws:iam::000000000000:user/dan", Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k", RequestContext: tt.context,
			}, []string{"p"}, nil)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, result.Effect)
		})
	}
}

// tagsOf returns the request context once the object with these extended
// attributes was read.
func tagsOf(t *testing.T, extended map[string][]byte) map[string]interface{} {
	t.Helper()
	requestContext := map[string]interface{}{}
	r := httptest.NewRequest(http.MethodGet, "/bucket/key", nil)
	for key, values := range policy_engine.RequestConditionValues(r.WithContext(policy_engine.WithExistingObjectTags(r.Context(), extended))) {
		if strings.HasPrefix(key, policy_engine.ExistingObjectTagPrefix) {
			requestContext[key] = values
		}
	}
	return requestContext
}

// A policy can have the values of a condition in a list, also the one of Null. That did not
// count there, and "true" became its opposite.
func TestNullConditionValues(t *testing.T) {
	for _, tc := range []struct {
		values              string
		missing, notMissing Effect // of a request without the key, and of one with it
	}{
		{`"true"`, EffectDeny, EffectAllow},
		{`"True"`, EffectDeny, EffectAllow},
		{`true`, EffectDeny, EffectAllow},
		{`["true"]`, EffectDeny, EffectAllow},
		{`[true]`, EffectDeny, EffectAllow},
		{`"false"`, EffectAllow, EffectDeny},
		{`["false"]`, EffectAllow, EffectDeny},
		{`["true","false"]`, EffectDeny, EffectDeny},
	} {
		var document PolicyDocument
		require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":"s3:PutObject","Resource":"*"},
			{"Effect":"Deny","Action":"s3:PutObject","Resource":"*","Condition":{"Null":{"s3:x-amz-server-side-encryption":`+tc.values+`}}}]}`), &document))
		engine := NewPolicyEngine()
		require.NoError(t, engine.Initialize(&PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"}))
		require.NoError(t, engine.AddPolicy("", "p", &document))
		for _, request := range []struct {
			context map[string]interface{}
			want    Effect
		}{
			{map[string]interface{}{}, tc.missing},
			{map[string]interface{}{"s3:x-amz-server-side-encryption": []string{"AES256"}}, tc.notMissing},
		} {
			result, err := engine.Evaluate(context.Background(), "", &EvaluationContext{Action: "s3:PutObject", Resource: "arn:aws:s3:::b/k", RequestContext: request.context}, []string{"p"}, nil)
			require.NoError(t, err)
			assert.Equal(t, request.want, result.Effect, "Null %s, request with %v", tc.values, request.context)
		}
	}
}
