package policy

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A condition operator is accepted in a submitted policy exactly if the engine
// applies it.
func TestSubmittedOperatorsAreApplied(t *testing.T) {
	const yes, plain, never = "with and without IfExists", "without IfExists", "never"
	const arn = "arn:aws:iam::000000000000:user/dan"
	engine := newMemoryPolicyEngine(t)
	for _, tc := range []struct{ operator, accepted, value, sent string }{
		// sent is a value with which the condition holds
		{"StringEquals", yes, "dan", "dan"},
		{"StringNotEquals", yes, "eve", "dan"},
		{"StringEqualsIgnoreCase", yes, "DAN", "dan"},
		{"StringNotEqualsIgnoreCase", yes, "EVE", "dan"},
		{"StringLike", yes, "d*", "dan"},
		{"StringNotLike", yes, "e*", "dan"},
		{"StringLikeIgnoreCase", plain, "D*", "dan"},
		{"StringNotLikeIgnoreCase", plain, "E*", "dan"},
		{"ArnEquals", yes, arn, arn},
		{"ArnNotEquals", yes, "arn:aws:iam::000000000000:user/eve", arn},
		{"ArnLike", yes, "arn:aws:iam::*:user/d*", arn},
		{"ArnNotLike", yes, "arn:aws:iam::*:user/e*", arn},
		{"NumericEquals", yes, "5", "5"},
		{"NumericNotEquals", yes, "5", "6"},
		{"NumericLessThan", yes, "5", "4"},
		{"NumericLessThanEquals", yes, "5", "5"},
		{"NumericGreaterThan", yes, "5", "6"},
		{"NumericGreaterThanEquals", yes, "5", "5"},
		{"DateEquals", yes, "2026-01-02T00:00:00Z", "2026-01-02T00:00:00Z"},
		{"DateNotEquals", yes, "2026-01-02T00:00:00Z", "2026-01-03T00:00:00Z"},
		{"DateLessThan", yes, "2026-01-02T00:00:00Z", "2026-01-01T00:00:00Z"},
		{"DateLessThanEquals", yes, "2026-01-02T00:00:00Z", "2026-01-02T00:00:00Z"},
		{"DateGreaterThan", yes, "2026-01-02T00:00:00Z", "2026-01-03T00:00:00Z"},
		{"DateGreaterThanEquals", yes, "2026-01-02T00:00:00Z", "2026-01-02T00:00:00Z"},
		{"Bool", yes, "true", "true"},
		{"IpAddress", yes, "10.0.0.0/8", "10.1.2.3"},
		{"NotIpAddress", yes, "10.0.0.0/8", "192.168.1.1"},
		{"Null", plain, "false", "dan"},

		{"stringequals", never, "dan", "dan"},
		{"StringEqual", never, "dan", "dan"},
		{"ArnLikeIgnoreCase", never, arn, arn},
		{"BoolIgnoreCase", never, "true", "true"},
		{"BinaryEquals", never, "ZGFu", "ZGFu"},
	} {
		for _, prefix := range []string{"", "ForAllValues:", "ForAnyValue:", "ForAllValues:ForAnyValue:", "ForAnyValue:ForAllValues:"} {
			for _, suffix := range []string{"", "IfExists"} {
				operator := prefix + tc.operator + suffix
				t.Run(operator, func(t *testing.T) {
					var submitted policy_engine.SubmittedPolicy
					text := fmt.Sprintf(`{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:*","Resource":"*","Condition":{%q:{"aws:test":%q}}}}`, operator, tc.value)
					accepted := json.Unmarshal([]byte(text), &submitted) == nil
					single := len(prefix) <= len("ForAllValues:")
					assert.Equal(t, single && (tc.accepted == yes || tc.accepted == plain && suffix == ""), accepted, "accepted")

					var stored PolicyDocument
					require.NoError(t, json.Unmarshal([]byte(text), &stored))
					result, err := engine.EvaluatePolicyDocument(context.Background(), &EvaluationContext{
						Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k", RequestContext: map[string]interface{}{"aws:test": []string{tc.sent}},
					}, "p", &stored, EffectDeny)
					require.NoError(t, err)
					assert.Equal(t, accepted, result.Effect == EffectAllow, "applied")
				})
			}
		}
	}
}
