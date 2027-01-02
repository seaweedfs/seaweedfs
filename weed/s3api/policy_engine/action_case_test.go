package policy_engine

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// As in AWS, the service and the name of an action match in any case. A Deny that does not
// match would be silently without effect.
func TestActionsMatchInAnyCase(t *testing.T) {
	const upload = "s3:CreateMultipartUpload" // goes with s3:PutObject
	for _, tt := range []struct {
		written, requested string
		matches            bool
	}{
		{"s3:GetObject", "s3:GetObject", true},
		{"s3:getobject", "s3:GetObject", true},
		{"S3:GETOBJECT", "s3:GetObject", true},
		{"s3:get*", "s3:GetObject", true},
		{"S3:*", "s3:DeleteObject", true},
		{"s3:putobject", upload, true},
		{"s3:put*", upload, true},
		{"s3:getobjec?", "s3:GetObject", true},
		{"s3:${aws:username}Object", "s3:GetObject", true}, // the user is "get"
		{"s3:getobject", "s3:GetObjectAcl", false},
		{"s3:get*", "s3:PutObject", false},
		{"s3:getobject", upload, false},
	} {
		for _, effect := range []PolicyEffect{PolicyEffectAllow, PolicyEffectDeny} {
			name := fmt.Sprintf("%s %s for %s", effect, tt.written, tt.requested)
			policy := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":%q,"Principal":"*","Action":%q,"Resource":"arn:aws:s3:::b/*"}]}`, effect, tt.written)
			engine := NewPolicyEngine()
			require.NoError(t, engine.SetBucketPolicy("b", policy), name)
			args := &PolicyEvaluationArgs{Action: tt.requested, Resource: "arn:aws:s3:::b/Key", Principal: "*", Conditions: map[string][]string{"aws:username": {"get"}}}
			want := PolicyResultIndeterminate
			if tt.matches && effect == PolicyEffectAllow {
				want = PolicyResultAllow
			} else if tt.matches {
				want = PolicyResultDeny
			}
			assert.Equal(t, want, engine.EvaluatePolicy("b", args), name)

			document, err := ParsePolicy(policy)
			require.NoError(t, err, name)
			assert.NoError(t, ValidateBucketPolicy(document, "b"), name)
			if len(PolicyVariableRegex.FindString(tt.written)) == 0 {
				compiled, err := CompilePolicy(document)
				require.NoError(t, err, name)
				assert.Equal(t, tt.matches, compiled.Statements[0].MatchesAction(tt.requested), name)
			}
		}
	}

	// The case of a key does matter.
	engine := NewPolicyEngine()
	require.NoError(t, engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:getobject","Resource":"arn:aws:s3:::b/Key"}]}`))
	assert.Equal(t, PolicyResultIndeterminate, engine.EvaluatePolicy("b", &PolicyEvaluationArgs{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/key", Principal: "*"}))
}
