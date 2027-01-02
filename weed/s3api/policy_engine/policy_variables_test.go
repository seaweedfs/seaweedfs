package policy_engine

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNotPrincipalVariableWithoutValue(t *testing.T) {
	for _, tt := range []struct {
		effect string
		values map[string][]string
		want   PolicyEvaluationResult
	}{
		{"Allow", nil, PolicyResultIndeterminate},
		{"Allow", map[string][]string{"aws:username": {"b"}}, PolicyResultAllow},
		{"Allow", map[string][]string{"aws:username": {"a"}}, PolicyResultIndeterminate},
		{"Deny", nil, PolicyResultDeny},
		{"Deny", map[string][]string{"aws:username": {"a"}}, PolicyResultIndeterminate},
	} {
		engine := NewPolicyEngine()
		require.NoError(t, engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{"Effect":"`+tt.effect+`","NotPrincipal":{"AWS":"arn:aws:iam::1:user/${aws:username}"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}`))
		got := engine.EvaluatePolicy("b", &PolicyEvaluationArgs{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k", Principal: "arn:aws:iam::1:user/a", Conditions: tt.values})
		assert.Equal(t, tt.want, got, "%s with %v", tt.effect, tt.values)
	}
}

func TestPolicyVariablesAreWhatTheRegexFinds(t *testing.T) {
	parts := []string{"$", "{", "}", "a", "\n", "\xff"}
	var check func(pattern string, more int)
	check = func(pattern string, more int) {
		if got, want := policyVariables(pattern), PolicyVariableRegex.FindAllString(pattern, -1); !slices.Equal(got, want) {
			t.Errorf("%q: got %q, want %q", pattern, got, want)
		}
		if more > 0 {
			for _, part := range parts {
				check(pattern+part, more-1)
			}
		}
	}
	check("", 7)
}
