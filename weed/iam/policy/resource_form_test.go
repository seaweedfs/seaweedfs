package policy

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A Deny that is stored with a resource that is no ARN applies to what it names, and an
// Allow does not apply.
func TestStoredResourceWithoutARN(t *testing.T) {
	engine := NewPolicyEngine()
	require.NoError(t, engine.Initialize(&PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"}))
	for _, tt := range []struct{ resource, action, named, other string }{
		{"shared/finance/*", "s3:GetObject", "arn:aws:s3:::shared/finance/q4", "arn:aws:s3:::shared/hr/q4"},
		{"arn:aws:s3::sh${aws:username}red/finance/*", "s3:GetObject", "arn:aws:s3:::shared/finance/q4", "arn:aws:s3:::shared/hr/q4"},
		{"user/b", "iam:GetUser", "arn:aws:iam:::user/b", "arn:aws:iam:::user/c"},
		{"bucket/b/*", "s3tables:GetTable", "arn:aws:s3tables:us-east-1:000000000000:bucket/b/table/t", "arn:aws:s3tables:us-east-1:000000000000:bucket/c/table/t"},
	} {
		for _, element := range []string{"Resource", "NotResource"} {
			for _, effect := range []string{"Allow", "Deny"} {
				text := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":%q,"Action":%q,%q:%q}]}`, effect, tt.action, element, tt.resource)
				var stored PolicyDocument
				require.NoError(t, json.Unmarshal([]byte(text), &stored))
				matches := func(resource string) bool {
					result, err := engine.EvaluatePolicyDocument(context.Background(), &EvaluationContext{Principal: "arn:aws:iam:::user/a", Action: tt.action,
						Resource: resource, RequestContext: map[string]interface{}{"aws:username": "a"}}, "", &stored, EffectDeny)
					require.NoError(t, err)
					return len(result.MatchingStatements) > 0
				}
				assert.Equal(t, effect == "Deny", matches(tt.named), text)
				assert.Equal(t, effect == "Deny" && element == "NotResource", matches(tt.other), text)

				var submitted SubmittedPolicy
				require.NoError(t, json.Unmarshal([]byte(text), &submitted))
				assert.ErrorContains(t, submitted.CheckResources(), "must be an ARN", text)
			}
		}
	}

	var trust SubmittedPolicy
	require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"sts:AssumeRole","Resource":[""]}]}`), &trust))
}
