package integration

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A role session's inline policy bounds the roles it may assume: AssumeRole is
// granted by the target role's trust policy, and the session policy has to
// allow it too.
func TestSessionPolicyBoundsAssumeRole(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	ctx := context.Background()
	stsService := iamManager.GetSTSService()
	principal := "arn:aws:sts::000000000000:assumed-role/S3ReadOnlyRole/scoped"
	readerRole := "arn:aws:iam::000000000000:role/Reader"

	sessionWithPolicy := func(sessionPolicy string) string {
		sessionId, err := sts.GenerateSessionId()
		require.NoError(t, err)
		claims := sts.NewSTSSessionClaims(sessionId, stsService.Config.Issuer, time.Now().Add(time.Hour)).
			WithSessionName("scoped").
			WithRoleInfo("arn:aws:iam::role/S3ReadOnlyRole", principal, principal).
			WithSessionPolicy(sessionPolicy)
		token, err := stsService.GetTokenGenerator().GenerateJWTWithClaims(claims)
		require.NoError(t, err)
		return token
	}
	denied := func(token, action, resource string) bool {
		t.Helper()
		d, err := iamManager.IsPrincipalActionExplicitlyDenied(ctx, principal, action, resource, nil, token, nil)
		require.NoError(t, err)
		return d
	}

	readOnly := sessionWithPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["*"]}]}`)
	assert.True(t, denied(readOnly, "sts:AssumeRole", readerRole), "a session policy that does not allow AssumeRole must refuse it")
	assert.False(t, denied(readOnly, "s3:PutObject", "arn:aws:s3:::bucket/key"), "only an explicit Deny refuses an S3 action granted elsewhere")

	scoped := sessionWithPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["sts:AssumeRole"],"Resource":["` + readerRole + `"]}]}`)
	assert.False(t, denied(scoped, "sts:AssumeRole", readerRole))
	assert.True(t, denied(scoped, "sts:AssumeRole", "arn:aws:iam::000000000000:role/Admin"))

	unrestricted := sessionWithPolicy("")
	assert.False(t, denied(unrestricted, "sts:AssumeRole", readerRole), "a session without a session policy is not bounded by one")
}
