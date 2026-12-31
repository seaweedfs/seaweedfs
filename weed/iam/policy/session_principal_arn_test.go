package policy

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// A condition on aws:PrincipalArn that names a user is for the sessions of the user, too.
func TestConditionsOnPrincipalArnOfASession(t *testing.T) {
	const session = "arn:aws:sts::000000000000:assumed-role/dan/s1"
	for _, tt := range []struct {
		condition string
		matches   bool
	}{
		// Named by the user that the session is of, by the session itself, and by another user.
		{`{"ArnEquals":{"aws:PrincipalArn":"arn:aws:iam::*:user/dan"}}`, true},
		{`{"StringEquals":{"aws:principalarn":"arn:aws:iam::000000000000:user/dan"}}`, true},
		{`{"StringEqualsIfExists":{"aws:PrincipalArn":"arn:aws:iam::000000000000:user/dan"}}`, true},
		{`{"ForAllValues:StringEquals":{"aws:PrincipalArn":"arn:aws:iam::000000000000:user/dan"}}`, true},
		{`{"ArnLike":{"aws:PrincipalArn":"arn:aws:sts::*:assumed-role/dan/*"}}`, true},
		{`{"ForAllValues:ArnLike":{"aws:PrincipalArn":"arn:aws:sts::*:assumed-role/dan/*"}}`, true},
		{`{"ArnLike":{"aws:PrincipalArn":"arn:aws:iam::*:user/eve"}}`, false},
		{`{"ArnNotEquals":{"aws:PrincipalArn":"arn:aws:iam::*:user/dan"}}`, false},
		{`{"StringNotEquals":{"aws:PrincipalArn":"arn:aws:iam::000000000000:user/dan"}}`, false},
		{`{"ForAnyValue:StringNotEquals":{"aws:PrincipalArn":"arn:aws:iam::000000000000:user/dan"}}`, false},
		{`{"ArnNotLike":{"aws:PrincipalArn":"arn:aws:sts::*:assumed-role/dan/*"}}`, false},
		{`{"ArnNotLike":{"aws:PrincipalArn":"arn:aws:iam::*:user/eve"}}`, true},
		{`{"Null":{"aws:PrincipalArn":"true"}}`, false},
		{`{"Null":{"aws:PrincipalArn":"false"}}`, true},
		{`{"StringEquals":{"aws:PrincipalArn":"arn:aws:iam::000000000000:user/dan","aws:SecureTransport":"no"}}`, false},
	} {
		t.Run(tt.condition, func(t *testing.T) {
			var condition map[string]map[string]interface{}
			require.NoError(t, json.Unmarshal([]byte(tt.condition), &condition))
			evalCtx := &EvaluationContext{
				Principal:      session,
				RequestContext: map[string]interface{}{"principal": session, "aws:PrincipalArn": session},
				SessionOwners:  []string{"arn:aws:iam::000000000000:user/dan"},
			}
			for operator, block := range condition {
				require.Equal(t, tt.matches, NewPolicyEngine().evaluateConditionBlock(operator, block, evalCtx))
			}
			require.Equal(t, session, evalCtx.RequestContext["aws:PrincipalArn"])
		})
	}
}
