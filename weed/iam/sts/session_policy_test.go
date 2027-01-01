package sts

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A session policy takes rights away. Without its misspelt Condition it would
// leave the session more of them than the caller wants to hand out.
func TestSessionPolicyWithAMisspeltConditionIsRefused(t *testing.T) {
	with := func(element string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::b/*"],"` + element + `":{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}}]}`
	}
	normalized, err := NormalizeSessionPolicy(with("Condition"))
	require.NoError(t, err)
	require.JSONEq(t, with("Condition"), normalized)

	_, err = NormalizeSessionPolicy(with("Conditions"))
	require.ErrorContains(t, err, "Conditions")
}

func TestSessionPolicyResourceWithoutARN(t *testing.T) {
	for _, principal := range []string{``, `"Principal":"*",`, `"NotPrincipal":"*",`} {
		_, err := NormalizeSessionPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` + principal + `"Action":"s3:GetObject","Resource":"b/*"}]}`)
		require.ErrorContains(t, err, "must be an ARN", principal)
	}
}
