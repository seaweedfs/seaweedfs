package policy_engine

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckResource(t *testing.T) {
	for _, resource := range []string{
		"*", "*/finance/*", "a*", "arn:*", "arn:aws:*", "arn:aws:s3:::*", "arn:aws:s3:::b", "arn:aws:s3:::b/a:b", "arn:aws:iam::*",
		"arn:aws:iam::000000000000:user/a", "arn:aws:iam::role/a", "arn:aws:filer::path/a/*", "arn:aws:s3*", "arn:aws:s3tables:*:*:bucket/b/*", "arn:*:s3:::b/*", "arn:a?s:s3:::b/*",
		"arn:aws:s3:::b/${aws:username}/*", "arn:aws:s3:::${aws:PrincipalTag/team}", "arn:aws:iam::${aws:PrincipalAccount}:user/a",
		"arn:aws:s3::*", "arn:aws:s3:*:*:b/*", "arn:aws:s3::0000*:accesspoint/a", "arn:aws:s3::${aws:PrincipalAccount}:accesspoint/a", "arn:aws:s3tables::admin*",
	} {
		assert.NoError(t, CheckResource(resource), resource)
	}
	for _, resource := range []string{
		"", "b", "b/*", "/b/*", "b/${aws:username}/*", "s3://b/*", "s3:::b/*", "ARN:aws:s3:::b/*", "arn", "arn:aws:s3", "arn:aws:iam", "arn:aws:iam:", "arn:aws:iam:user/b", "arn:aws:iam:user/b*", "arn:aws:b/*", "arn:aws:s3tables::bucket/b",
		"arn:s3:::b/*", "arn:aws:s3::b/*", "arn:aws:s3::b", "arn:aws:s3:b/*", "arn:aws:s3::b/a:b", "arn:aws-cn:s3:::b/*",
		"arn:aws:s3::b*", "arn:aws:s3::b?c/*", "arn:aws:s3::b-${aws:username}/*",
	} {
		assert.Error(t, CheckResource(resource), resource)
	}
}

// A Deny that is stored with a resource that is no ARN applies to what it names, and an
// Allow does not apply.
func TestStoredResourceWithoutARN(t *testing.T) {
	args := func(key string) *PolicyEvaluationArgs {
		return &PolicyEvaluationArgs{Action: "s3:GetObject", Resource: "arn:aws:s3:::shared/" + key, Principal: "*",
			Conditions: map[string][]string{"aws:username": {"a"}}}
	}
	for _, resource := range []string{
		"shared/finance/*", "/shared/finance/*", "s3://shared/finance/*", "s3:::shared/finance/*", "arn:aws:s3::shared/finance/*",
		"arn:aws-cn:s3:::shared/finance/*", "sh${aws:username}red/finance/*", "shared/finance/?4.txt",
		"arn:aws:s3::share*/finance/*", "arn:aws:s3::sh${aws:username}red/finance/*",
	} {
		for _, element := range []string{"Resource", "NotResource"} {
			for _, effect := range []PolicyEffect{PolicyEffectAllow, PolicyEffectDeny} {
				policy := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":%q,"Principal":"*","Action":"s3:GetObject",%q:%q}]}`, effect, element, resource)
				engine := NewPolicyEngine()
				require.NoError(t, engine.SetBucketPolicy("shared", policy))
				want := PolicyResultIndeterminate
				if effect == PolicyEffectDeny {
					want = PolicyResultDeny
				}
				assert.Equal(t, want, engine.EvaluatePolicy("shared", args("finance/q4.txt")), policy)
				if element == "Resource" {
					want = PolicyResultIndeterminate
				}
				assert.Equal(t, want, engine.EvaluatePolicy("shared", args("hr/q4.txt")), policy)

				var submitted SubmittedPolicy
				assert.ErrorContains(t, json.Unmarshal([]byte(policy), &submitted), "must be an ARN", policy)
			}
		}
	}
}
