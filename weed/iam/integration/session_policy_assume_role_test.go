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
		d, err := iamManager.IsPrincipalActionExplicitlyDenied(ctx, principal, action, resource, nil, token, nil, nil)
		require.NoError(t, err)
		return d
	}

	readOnly := sessionWithPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["*"]}]}`)
	assert.True(t, denied(readOnly, "sts:AssumeRole", readerRole), "a session policy that does not allow AssumeRole must refuse it")
	assert.True(t, denied(readOnly, "s3:PutObject", "arn:aws:s3:::bucket/key"), "a session policy that does not allow an S3 action refuses it even when granted elsewhere")
	assert.False(t, denied(readOnly, "s3:GetObject", "arn:aws:s3:::bucket/key"))

	scoped := sessionWithPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["sts:AssumeRole"],"Resource":["` + readerRole + `"]}]}`)
	assert.False(t, denied(scoped, "sts:AssumeRole", readerRole))
	assert.True(t, denied(scoped, "sts:AssumeRole", "arn:aws:iam::000000000000:role/Admin"))

	unrestricted := sessionWithPolicy("")
	assert.False(t, denied(unrestricted, "sts:AssumeRole", readerRole), "a session without a session policy is not bounded by one")
}

// A session policy's identity conditions see the session's own user, not the
// session name the caller picked.
func TestSessionPolicyAssumeRoleIdentityConditions(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	ctx := context.Background()
	stsService := iamManager.GetSTSService()
	readerRole := "arn:aws:iam::000000000000:role/Reader"
	sessionPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["sts:AssumeRole"],"Resource":["*"],"Condition":{"StringEquals":{"aws:username":"bob"}}}]}`

	denied := func(sessionName, externalUserId string) bool {
		t.Helper()
		principal := "arn:aws:sts::000000000000:assumed-role/S3ReadOnlyRole/" + sessionName
		sessionId, err := sts.GenerateSessionId()
		require.NoError(t, err)
		claims := sts.NewSTSSessionClaims(sessionId, stsService.Config.Issuer, time.Now().Add(time.Hour)).
			WithSessionName(sessionName).
			WithRoleInfo("arn:aws:iam::role/S3ReadOnlyRole", principal, principal).
			WithIdentityProvider("test-oidc", externalUserId, "https://test-issuer.com").
			WithSessionPolicy(sessionPolicy)
		token, err := stsService.GetTokenGenerator().GenerateJWTWithClaims(claims)
		require.NoError(t, err)
		d, err := iamManager.IsPrincipalActionExplicitlyDenied(ctx, principal, "sts:AssumeRole", readerRole, nil, token, nil, nil)
		require.NoError(t, err)
		return d
	}

	assert.False(t, denied("chain", "bob"), "the session's user satisfies the condition")
	assert.True(t, denied("chain", "alice"), "another user does not")
	assert.True(t, denied("bob", "alice"), "the session name is not the user")
}

// A session policy that denies everything but one bucket keeps the session out of
// the others, although its role may read them.
func TestSessionPolicyWithNotResource(t *testing.T) {
	iamManager := setupIntegratedIAMSystem(t)
	stsService := iamManager.GetSTSService()
	principal := "arn:aws:sts::000000000000:assumed-role/S3ReadOnlyRole/scoped"
	for name, statements := range map[string]string{
		"deny":  `{"Effect":"Allow","Action":"s3:*","Resource":"*"},{"Effect":"Deny","Action":"s3:*","NotResource":["arn:aws:s3:::mine/*"]}`,
		"allow": `{"Effect":"Allow","Action":"s3:*","NotResource":["arn:aws:s3:::theirs/*"]}`,
	} {
		t.Run(name, func(t *testing.T) {
			sessionPolicy, err := sts.NormalizeSessionPolicy(`{"Version":"2012-10-17","Statement":[` + statements + `]}`)
			require.NoError(t, err)
			sessionId, err := sts.GenerateSessionId()
			require.NoError(t, err)
			token, err := stsService.GetTokenGenerator().GenerateJWTWithClaims(sts.NewSTSSessionClaims(sessionId, stsService.Config.Issuer, time.Now().Add(time.Hour)).
				WithSessionName("scoped").
				WithRoleInfo("arn:aws:iam::role/S3ReadOnlyRole", principal, principal).
				WithSessionPolicy(sessionPolicy))
			require.NoError(t, err)
			for resource, want := range map[string]bool{"arn:aws:s3:::mine/key": true, "arn:aws:s3:::theirs/key": false} {
				allowed, err := iamManager.IsActionAllowed(context.Background(), &ActionRequest{
					Principal:    principal,
					Action:       "s3:GetObject",
					Resource:     resource,
					SessionToken: token,
				})
				require.NoError(t, err)
				assert.Equal(t, want, allowed, resource)
			}
		})
	}
}
