package policy

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTrustPolicyActions(t *testing.T) {
	for _, tc := range []struct {
		effect, actions string
		valid           bool
	}{
		{"Allow", `"sts:AssumeRole"`, true},
		{"Allow", `["sts:AssumeRoleWithWebIdentity", "sts:AssumeRoleWithCredentials"]`, true},
		{"Allow", `["sts:AssumeRole", "sts:TagSession"]`, true}, // EKS Pod Identity, GitHub Actions
		{"Allow", `["sts:AssumeRole", "sts:TagSession", "sts:SetSourceIdentity"]`, true},
		{"Allow", `"sts:TagSession"`, true},
		{"Allow", `["sts:assumerole", "STS:TagSession"]`, true}, // names of actions ignore the case
		{"Deny", `"sts:AssumeRole"`, true},

		// nothing would come of it
		{"Deny", `"sts:TagSession"`, false},
		{"Deny", `["sts:AssumeRole", "sts:SetSourceIdentity"]`, false},

		{"Allow", `["sts:AssumeRole", "s3:GetObject"]`, false},
		{"Allow", `"sts:GetCallerIdentity"`, false},
		{"Allow", `"sts:AssumeRoleWithSAML"`, false},
	} {
		var document PolicyDocument
		require.NoError(t, json.Unmarshal([]byte(`{"Version": "2012-10-17", "Statement": [{"Effect": "`+tc.effect+`",
			"Principal": {"AWS": "*"}, "Action": `+tc.actions+`}]}`), &document))
		err := ValidateTrustPolicyDocument(&document)
		require.Equal(t, tc.valid, err == nil, "%s %s: %v", tc.effect, tc.actions, err)
	}
}

// The actions that come along do not get in the way of sts:AssumeRole, and do not
// stand for it.
func TestTrustPolicyWithTagSession(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	for actions, want := range map[string]Effect{
		`["sts:AssumeRole", "sts:TagSession"]`:        EffectAllow,
		`["sts:TagSession", "sts:SetSourceIdentity"]`: EffectDeny,
	} {
		var document PolicyDocument
		require.NoError(t, json.Unmarshal([]byte(`{"Version": "2012-10-17", "Statement": [{"Effect": "Allow",
			"Principal": {"AWS": "*"}, "Action": `+actions+`}]}`), &document))
		result, err := engine.EvaluateTrustPolicy(context.Background(), &document, &EvaluationContext{
			Principal: "arn:aws:iam::000000000000:user/dev", Action: "sts:AssumeRole", Resource: "arn:aws:iam:::role/app",
			RequestContext: map[string]interface{}{"aws:PrincipalArn": "arn:aws:iam::000000000000:user/dev"},
		})
		require.NoError(t, err)
		require.Equal(t, want, result.Effect, actions)
	}
}

func TestTrustPolicyNamesAPrincipal(t *testing.T) {
	for principal, valid := range map[string]bool{
		`"*"`:          true,
		`{"AWS": "*"}`: true,
		`{"AWS": ["arn:aws:iam::000000000000:user/dev"], "Service": "ec2.amazonaws.com"}`: true,

		`""`:                                     false,
		`{}`:                                     false,
		`{"AWS": ""}`:                            false,
		`{"AWS": []}`:                            false,
		`{"AWS": [""]}`:                          false,
		`{"AWS": null}`:                          false,
		`{"AWS": 1}`:                             false,
		`{"AWS": "*", "Federated": []}`:          false,
		`["arn:aws:iam::000000000000:user/dev"]`: false,
		`{"AWS": {"Federated": "*"}}`:            false,
		`{"AWS": [["*"]]}`:                       false,
	} {
		var document PolicyDocument
		require.NoError(t, json.Unmarshal([]byte(`{"Version": "2012-10-17", "Statement": [{"Effect": "Allow",
			"Principal": `+principal+`, "Action": "sts:AssumeRole"}]}`), &document))
		err := ValidateTrustPolicyDocument(&document)
		require.Equal(t, valid, err == nil, "%s: %v", principal, err)
	}
}
