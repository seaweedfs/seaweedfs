package policy_engine

import (
	"fmt"
	"testing"
)

// A request without credentials has the principal "*", and the IAM API and the policy
// editor show the anonymous identity as a user. Its name there keeps it out, as that of
// another user does, but does not let it in.
func TestBucketPolicyNamesTheAnonymousIdentity(t *testing.T) {
	const (
		byName    = `"Principal":{"AWS":["arn:aws:iam::000000000000:user/bob","arn:aws:iam::000000000000:user/anonymous"]}`
		byPattern = `"Principal":{"AWS":"arn:aws:iam::000000000000:user/*"}`
		forBob    = `"Principal":{"AWS":"arn:aws:iam::000000000000:user/bob"}`
		everyone  = `"Principal":{"AWS":"*"}`
		butName   = `"NotPrincipal":{"AWS":"arn:aws:iam::000000000000:user/anonymous"}`
		butUsers  = `"NotPrincipal":{"AWS":"arn:aws:iam::000000000000:user/*"}`
		butBob    = `"NotPrincipal":{"AWS":"arn:aws:iam::000000000000:user/bob"}`
	)
	for _, tt := range []struct {
		effect, principal, condition string
		want                         bool
	}{
		{"Deny", byName, ``, true},
		{"Deny", byPattern, ``, true},
		{"Deny", forBob, ``, false},
		{"Deny", everyone, ``, true},
		{"Allow", byName, ``, false},
		{"Allow", byPattern, ``, false},
		{"Allow", everyone, ``, true},
		{"Allow", butName, ``, false},
		{"Allow", butUsers, ``, false},
		{"Allow", butBob, ``, true},
		{"Deny", butName, ``, true},
		{"Deny", butUsers, ``, true},

		{"Deny", everyone, `"StringEquals":{"aws:username":"anonymous"}`, true},
		{"Deny", everyone, `"StringEquals":{"aws:userid":"anonymous"}`, true},
		{"Deny", everyone, `"StringEquals":{"aws:PrincipalType":"Anonymous"}`, true},
		{"Deny", everyone, `"ArnEquals":{"aws:PrincipalArn":"arn:aws:iam::000000000000:user/anonymous"}`, true},
		{"Deny", everyone, `"ForAnyValue:StringLike":{"aws:username":["bob","anon*"]}`, true},
		{"Deny", everyone, `"StringEquals":{"aws:username":"bob"}`, false},
		{"Deny", everyone, `"StringEquals":{"aws:PrincipalType":"IAMUser"}`, false},
		{"Deny", everyone, `"StringEqualsIfExists":{"aws:username":"bob"}`, true},
		{"Deny", everyone, `"StringNotEquals":{"aws:username":"anonymous"}`, true},
		{"Deny", everyone, `"StringNotEquals":{"aws:username":"bob"}`, true},
		{"Deny", everyone, `"StringEquals":{"aws:username":"anonymous"},"Bool":{"aws:SecureTransport":"true"}`, false},
		{"Allow", everyone, `"StringNotEquals":{"aws:username":"anonymous"}`, false},
		{"Allow", everyone, `"StringNotEqualsIfExists":{"aws:username":"anonymous"}`, false},
		{"Allow", everyone, `"ArnNotLike":{"aws:PrincipalArn":"arn:aws:iam::*:user/anonymous"}`, false},
		{"Allow", everyone, `"StringNotEquals":{"aws:username":"bob"}`, true},
		{"Allow", everyone, `"StringEqualsIfExists":{"aws:username":"bob"}`, true},
		{"Allow", everyone, `"StringEquals":{"aws:username":"anonymous"}`, false},

		// The key is missing for a request without credentials.
		{"Allow", everyone, `"Null":{"aws:username":"true"}`, true},
		{"Deny", everyone, `"Null":{"aws:username":"true"}`, true},
		{"Deny", everyone, `"Null":{"aws:username":"false"}`, false},
		{"Deny", everyone, `"Null":{"aws:PrincipalArn":"false"}`, false},
	} {
		document := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"%s",%s,"Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*","Condition":{%s}}]}`,
			tt.effect, tt.principal, tt.condition)
		engine := NewPolicyEngine()
		if err := engine.SetBucketPolicy("b", document); err != nil {
			t.Fatal(err)
		}
		args := &PolicyEvaluationArgs{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k", Principal: "*",
			Conditions: map[string][]string{"aws:SecureTransport": {"false"}}}
		want := PolicyResultIndeterminate
		if tt.want {
			want = PolicyResultAllow
			if tt.effect == "Deny" {
				want = PolicyResultDeny
			}
		}
		if got := engine.EvaluatePolicy("b", args); got != want {
			t.Errorf("%s with %s and condition %s: %v, want %v", tt.effect, tt.principal, tt.condition, got, want)
		}
		if tt.condition != "" {
			continue
		}
		compiled := engine.contexts["b"].policy.Statements[0]
		if got := compiled.EvaluateStatement(args); got != tt.want {
			t.Errorf("%s with %s applies: %v, want %v", tt.effect, tt.principal, got, tt.want)
		}
	}
}
