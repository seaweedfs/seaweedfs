package policy

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
)

// Only a claim is a number that an unquoted one in a policy can stand for.
func TestUnquotedNumberStandsForAClaimOnly(t *testing.T) {
	for key, want := range map[string]bool{
		"jwt:account": true, "oidc:account": true, "aws:PrincipalTag/account": true,
		"localhost:8080:account": true, "sts:RoleSessionName": false, "s3tables:namespace": false,
		"sub": false, "oidc:sub": false, "jwt:sub": false, "localhost:8080:sub": false,
		"jwt:custom:sub": true, "oidc:custom:sub": true, "localhost:8080:custom:sub": true,
		"s3:prefix": false, "S3:Prefix": false, "aws:username": false,
	} {
		conditions := map[string]map[string]interface{}{"StringEquals": {key: float64(9007199254740992)}}
		evalCtx := &EvaluationContext{RequestContext: map[string]interface{}{policy_engine.CanonicalConditionKey(key): "9007199254740993"}}
		if got := NewPolicyEngine().matchesConditions(conditions, evalCtx, "Allow"); got != want {
			t.Errorf("%s: %v, want %v", key, got, want)
		}
	}
}
