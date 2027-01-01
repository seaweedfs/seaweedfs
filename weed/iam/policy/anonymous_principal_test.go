package policy

import (
	"context"
	"encoding/json"
	"testing"
)

// The policies of an anonymous identity, and the policy of a bucket next to them, know it
// by the names that the IAM API has for it, where these keep it out.
func TestStatementsNameTheAnonymousIdentity(t *testing.T) {
	const anonymous = `"arn:aws:iam::000000000000:user/anonymous"`
	for statement, want := range map[string]Effect{
		`"Effect":"Deny","Principal":{"AWS":[` + anonymous + `]}`:                                                     EffectDeny,
		`"Effect":"Deny","Principal":` + anonymous:                                                                    EffectDeny,
		`"Effect":"Deny","Principal":{"AWS":"arn:aws:iam::000000000000:user/bob"}`:                                    "",
		`"Effect":"Deny","Condition":{"StringEquals":{"aws:username":"anonymous"}}`:                                   EffectDeny,
		`"Effect":"Deny","Condition":{"StringEquals":{"AWS:UserName":"bob"}}`:                                         "",
		`"Effect":"Deny","Condition":{"StringEquals":{"aws:username":"anonymous"},"Null":{"aws:username":"false"}}`:   "",
		`"Effect":"Deny","Condition":{"ArnLike":{"aws:PrincipalArn":` + anonymous + `}}`:                              EffectDeny,
		`"Effect":"Deny","Condition":{"StringEquals":{"aws:PrincipalType":"Anonymous","aws:RequestedRegion":"none"}}`: "",
		`"Effect":"Allow","Principal":{"AWS":` + anonymous + `}`:                                                      "",
		`"Effect":"Allow","Principal":"*"`:                                                                            EffectAllow,
		`"Effect":"Allow","NotPrincipal":{"AWS":` + anonymous + `}`:                                                   "",
		`"Effect":"Allow","NotPrincipal":{"AWS":"arn:aws:iam::000000000000:user/bob"}`:                                EffectAllow,
		`"Effect":"Deny","NotPrincipal":{"AWS":` + anonymous + `}`:                                                    EffectDeny,
		`"Effect":"Allow","Condition":{"StringNotEquals":{"aws:username":"anonymous"}}`:                               "",
		`"Effect":"Allow","Condition":{"StringNotEquals":{"aws:username":"bob"}}`:                                     EffectAllow,
		`"Effect":"Allow","Condition":{"ArnLike":{"aws:PrincipalArn":"*"}}`:                                           EffectAllow,
		`"Effect":"Allow","Condition":{"Null":{"aws:username":"true"}}`:                                               EffectAllow,
	} {
		engine := NewPolicyEngine()
		if err := engine.Initialize(&PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"}); err != nil {
			t.Fatal(err)
		}
		var document PolicyDocument
		if err := json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":{`+statement+`,"Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}}`), &document); err != nil {
			t.Fatal(err)
		}
		if err := engine.AddPolicy("", "p", &document); err != nil {
			t.Fatal(err)
		}
		result, err := engine.Evaluate(context.Background(), "", &EvaluationContext{
			Principal: "*", Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k",
			RequestContext: map[string]interface{}{"principal": "*", "aws:PrincipalArn": "*"},
		}, []string{"p"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		var got Effect
		if len(result.MatchingStatements) > 0 {
			got = Effect(result.MatchingStatements[0].Effect)
		}
		if got != want {
			t.Errorf("{%s}: applies as %q, want %q", statement, got, want)
		}
	}
}
