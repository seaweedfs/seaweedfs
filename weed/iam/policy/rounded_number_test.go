package policy

import "testing"

// Only a claim is a number that an unquoted one in a policy can stand for.
func TestUnquotedNumberStandsForAClaimOnly(t *testing.T) {
	for key, want := range map[string]bool{
		"jwt:account": true, "oidc:account": true, "aws:PrincipalTag/account": true,
		"s3:prefix": false, "S3:Prefix": false, "aws:username": false,
	} {
		conditions := map[string]map[string]interface{}{"StringEquals": {key: float64(9007199254740992)}}
		evalCtx := &EvaluationContext{RequestContext: map[string]interface{}{key: "9007199254740993"}}
		if got := NewPolicyEngine().matchesConditions(conditions, evalCtx, "Allow"); got != want {
			t.Errorf("%s: %v, want %v", key, got, want)
		}
	}
}
