package integration

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
)

// A request reads a refused token once, and checks an accepted one every time.
func TestRequestTokenKeepsRefusalsOnly(t *testing.T) {
	manager := newMemoryIAMManager(t)
	ctx := WithRequestToken(context.Background())
	expires := time.Now().Add(time.Second)
	claims := sts.NewSTSSessionClaims("session", "test-sts", expires).
		WithRoleInfo("arn:aws:iam::role/reader", "reader:me", "arn:aws:sts::assumed-role/reader/me")
	token, err := manager.stsService.GetTokenGenerator().GenerateJWTWithClaims(claims)
	require.NoError(t, err)

	_, err = manager.validateSessionToken(ctx, token+"x")
	require.Error(t, err)
	_, again := manager.validateSessionToken(ctx, token+"x")
	require.Same(t, err, again)

	session, err := manager.validateSessionToken(ctx, token)
	require.NoError(t, err, "another token is read on its own")
	require.Equal(t, "session", session.SessionId)
	issued, oidc := manager.tokenOrigin(ctx, token)
	require.True(t, issued)
	require.False(t, oidc)

	time.Sleep(time.Until(expires) + 1100*time.Millisecond)
	_, err = manager.validateSessionToken(ctx, token)
	require.Error(t, err, "the session expired during the request")
}
