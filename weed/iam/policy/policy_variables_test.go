package policy

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
)

// A policy variable without a value is equal to nothing, not even to its own text. In a
// condition, as in AWS, only a negated operator matches then, and that not for an Allow.
func TestPolicyVariablesInBothEngines(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	s3Engine := policy_engine.NewPolicyEngine()

	resource := func(pattern string) string { return `"Resource":"arn:aws:s3:::b/` + pattern + `"` }
	condition := func(operator, key, values string) string {
		return `"Resource":"*","Condition":{"` + operator + `":{"` + key + `":` + values + `}}`
	}
	for _, tt := range []struct {
		name, statement, key string
		allow, deny          bool
	}{
		{"no value", resource("${aws:username}/*"), "${aws:username}/x", false, false},
		{"no value, other key", resource("${aws:username}/*"), "a/x", false, false},
		{"no value, wildcards around it", resource("*${aws:username}*"), "a/${aws:username}", false, false},
		{"a value", resource("${aws:PrincipalTag/team}/*"), "red/x", true, true},
		{"a value, not the text", resource("${aws:PrincipalTag/team}/*"), "${aws:PrincipalTag/team}/x", false, false},
		{"default", resource("${aws:username, 'nobody'}/*"), "nobody/x", true, true},
		{"default, not the text", resource("${aws:username, 'nobody'}/*"), "${aws:username, 'nobody'}/x", false, false},
		{"default is not a pattern", resource("${aws:username, '*'}/x"), "a/x", false, false},
		{"default of a variable with a value", resource("${aws:PrincipalTag/team, 'blue'}/*"), "red/x", true, true},
		{"default of a variable with a value, asked for", resource("${aws:PrincipalTag/team, 'blue'}/*"), "blue/x", false, false},
		{"default without quotes", resource("${aws:username, nobody}/*"), "nobody/x", false, false},
		{"characters", resource("${*}${?}${$}/*"), "*?$/x", true, true},
		{"characters are not patterns", resource("${*}${?}/*"), "ab/x", false, false},
		{"NotResource", `"NotResource":"arn:aws:s3:::b/${aws:username}/*"`, "a/x", false, true},
		{"NotResource with a default", `"NotResource":"arn:aws:s3:::b/${aws:username, 'nobody'}/*"`, "nobody/x", false, false},

		{"equals", condition("StringEquals", "aws:PrincipalTag/name", `"${aws:username}"`), "x", false, false},
		{"equals, one of two", condition("StringEquals", "aws:PrincipalTag/name", `["${aws:username}","red"]`), "x", false, false},
		{"equals, another one", condition("StringEquals", "aws:PrincipalTag/team", `["${aws:username}","red"]`), "x", true, true},
		{"equals a default", condition("StringEquals", "aws:PrincipalTag/team", `"${aws:username, 'red'}"`), "x", true, true},
		{"equals without case", condition("StringEqualsIgnoreCase", "aws:PrincipalTag/name", `"${aws:username}"`), "x", false, false},
		{"like", condition("StringLike", "aws:PrincipalTag/name", `"*${aws:username}"`), "x", false, false},
		{"not equals", condition("StringNotEquals", "aws:PrincipalTag/name", `"${aws:username}"`), "x", false, true},
		{"not equals, one of two", condition("StringNotEquals", "aws:PrincipalTag/team", `["${aws:username}","red"]`), "x", false, false},
		{"not like", condition("StringNotLike", "aws:PrincipalTag/name", `"${aws:username}"`), "x", false, true},
		{"not like, if exists", condition("StringNotLikeIfExists", "aws:referer", `"${aws:username}"`), "x", false, true},
		{"ARN", condition("ArnLike", "aws:PrincipalTag/arn", `"arn:aws:iam::1:user/${aws:username}"`), "x", false, false},
		{"not ARN", condition("ArnNotLike", "aws:PrincipalTag/arn", `"arn:aws:iam::1:user/${aws:username}"`), "x", false, true},
		{"copy source", condition("StringEquals", "s3:x-amz-copy-source", `"b/${aws:username}"`), "x", false, false},
		{"not copy source", condition("StringNotEquals", "s3:x-amz-copy-source", `"b/${aws:username}"`), "x", false, true},
		{"not copy source, default", condition("StringNotEquals", "s3:x-amz-copy-source", `"b/${aws:username, 'k'}"`), "x", true, true},
	} {
		for effect, want := range map[string]bool{"Allow": tt.allow, "Deny": tt.deny} {
			text := `{"Version":"2012-10-17","Statement":[{"Effect":"` + effect + `","Principal":"*","Action":"s3:PutObject",` + tt.statement + `}]}`
			request := map[string]string{
				"aws:PrincipalTag/team": "red",
				"aws:PrincipalTag/name": "${aws:username}",
				"aws:PrincipalTag/arn":  "arn:aws:iam::1:user/${aws:username}",
				"s3:x-amz-copy-source":  "b/${aws:username}",
			}
			values, claims := map[string][]string{}, map[string]interface{}{}
			for key, value := range request {
				values[key], claims[key] = []string{value}, value
			}

			var submitted SubmittedPolicy
			require.NoError(t, json.Unmarshal([]byte(text), &submitted))
			result, err := engine.EvaluatePolicyDocument(context.Background(), &EvaluationContext{
				Action: "s3:PutObject", Resource: "arn:aws:s3:::b/" + tt.key, RequestContext: claims,
			}, "p", &submitted.PolicyDocument, EffectDeny)
			require.NoError(t, err)
			assert.Equal(t, want, len(result.MatchingStatements) > 0, "IAM engine, %s: %s", tt.name, text)

			require.NoError(t, s3Engine.SetBucketPolicy("b", text))
			got := s3Engine.EvaluatePolicy("b", &policy_engine.PolicyEvaluationArgs{Action: "s3:PutObject", Resource: "arn:aws:s3:::b/" + tt.key, Principal: "arn:aws:iam::1:user/a", Conditions: values})
			assert.Equal(t, want, got != policy_engine.PolicyResultIndeterminate, "S3 engine, %s: %s", tt.name, text)
		}
	}
}
