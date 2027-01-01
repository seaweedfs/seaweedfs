package policy_engine

import (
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
