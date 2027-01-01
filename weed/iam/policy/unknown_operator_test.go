package policy

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// A condition with an operator that the engine does not have neither makes an
// Allow grant nor takes a Deny out of force.
func TestStatementWithUnknownOperator(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	for _, tc := range []struct {
		conditions string
		deny       Effect
	}{
		{`{"StringLik":{"aws:username":"d*"}}`, EffectDeny},
		{`{"ArnLikeIgnoreCase":{"aws:username":"d*"}}`, EffectDeny},
		{`{"ForAnyValue:StringEqual":{"aws:username":"dan"}}`, EffectDeny},
		{`{"BoolIfExist":{"aws:SecureTransport":"false"}}`, EffectDeny},
		{`{"StringLik":{"aws:username":"d*"},"StringEquals":{"aws:username":"dan"}}`, EffectDeny},
		// the conditions that the engine has still limit the Deny
		{`{"StringLik":{"aws:username":"d*"},"StringEquals":{"aws:username":"eve"}}`, EffectAllow},
		{`{"StringLikeIgnoreCase":{"aws:username":"D*"}}`, EffectDeny},
		{`{"StringLikeIgnoreCase":{"aws:username":"E*"}}`, EffectAllow},
		{`{"StringNotLikeIgnoreCase":{"aws:username":"D*"}}`, EffectAllow},
	} {
		t.Run(tc.conditions, func(t *testing.T) {
			identity := &EvaluationContext{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k",
				RequestContext: map[string]interface{}{"aws:username": "dan"}}
			trust := &EvaluationContext{Action: "sts:AssumeRole", Resource: "arn:aws:iam:::role/r", RequestContext: identity.RequestContext}

			document := parsePolicy(t, `{"Effect":"Allow","Action":"*","Resource":"*","Principal":"*"},
				{"Effect":"Deny","Action":"*","Resource":"*","Principal":"*","Condition":`+tc.conditions+`}`)
			require.NoError(t, engine.AddPolicy("", "p", document))
			result, err := engine.Evaluate(context.Background(), "", identity, []string{"p"}, nil)
			require.NoError(t, err)
			require.Equal(t, tc.deny, result.Effect, "attached policy")
			result, err = engine.EvaluatePolicyDocument(context.Background(), identity, "session", document, EffectDeny)
			require.NoError(t, err)
			require.Equal(t, tc.deny, result.Effect, "session policy")
			result, err = engine.EvaluateTrustPolicy(context.Background(), document, trust)
			require.NoError(t, err)
			require.Equal(t, tc.deny, result.Effect, "trust policy")
		})
	}

	allow := parsePolicy(t, `{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"StringLik":{"aws:username":"d*"}}}`)
	result, err := engine.EvaluatePolicyDocument(context.Background(), &EvaluationContext{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k",
		RequestContext: map[string]interface{}{"aws:username": "dan"}}, "p", allow, EffectDeny)
	require.NoError(t, err)
	require.Equal(t, EffectDeny, result.Effect)
}

// Trust and session policies are refused for an operator that the engine does
// not have. One that is stored already is read, for its other statements.
func TestSubmittedPolicyWithUnknownOperator(t *testing.T) {
	for operator, accepted := range map[string]bool{
		"StringEquals": true, "ForAnyValue:ArnNotLikeIfExists": true, "StringLikeIgnoreCase": true, "ForAllValues:StringNotLikeIgnoreCase": true,
		"StringEqual": false, "stringequals": false, "NullIfExists": false, "StringLikeIgnoreCaseIfExists": false, "": false,
	} {
		text := []byte(fmt.Sprintf(`{"Version":"2012-10-17","Statement":{"Effect":"Deny","Action":"*","Resource":"*","Condition":{%q:{"aws:username":"dan"}}}}`, operator))
		var submitted SubmittedPolicy
		if err := json.Unmarshal(text, &submitted); accepted {
			require.NoError(t, err, operator)
		} else {
			require.ErrorContains(t, err, fmt.Sprintf("statement 0: unsupported condition operator %q", operator))
		}
		var stored PolicyDocument
		require.NoError(t, json.Unmarshal(text, &stored), operator)
	}
}

func parsePolicy(t *testing.T, statements string) *PolicyDocument {
	t.Helper()
	var document PolicyDocument
	require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[`+statements+`]}`), &document))
	return &document
}
