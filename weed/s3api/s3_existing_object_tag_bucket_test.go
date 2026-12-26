package s3api

import (
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// A bucket-level action has no object, so its tag keys are absent, as AWS
// evaluates them: a negated tag condition holds and its Allow counts.
func TestExistingObjectTagAllowOnBucketLevelAction(t *testing.T) {
	bpe := NewBucketPolicyEngine()
	require.NoError(t, bpe.engine.SetBucketPolicy("b", `{
		"Version": "2012-10-17",
		"Statement": [{
			"Effect": "Allow",
			"Principal": "*",
			"Action": ["s3:ListBucket", "s3:GetObject"],
			"Resource": ["arn:aws:s3:::b", "arn:aws:s3:::b/*"],
			"Condition": {"StringNotEquals": {"s3:ExistingObjectTag/class": "secret"}}
		}]
	}`))
	r := httptest.NewRequest("GET", "/b", nil)
	allowed, evaluated, err := bpe.EvaluatePolicy("b", "", "List", "*", r, nil, nil)
	require.NoError(t, err)
	require.True(t, evaluated)
	require.True(t, allowed)
}
