package sts

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The fields of a session token are not among the claims that policies see.
func TestSessionFieldsAreNotClaims(t *testing.T) {
	generator := NewTokenGenerator([]byte("test-signing-key-32-characters-long"), "test-sts")
	for name, claims := range map[string]map[string]interface{}{
		"no claims":      nil,
		"a claim":        {"team": "blue"},
		"a claim's name": {"role": "auditor", "sub": "alice"},
	} {
		t.Run(name, func(t *testing.T) {
			token, err := generator.GenerateJWTWithClaims(NewSTSSessionClaims("session-id", "test-sts", time.Now().Add(time.Hour)).
				WithRoleInfo("arn:aws:iam::role/Staff", "arn:aws:sts::assumed-role/Staff/app", "arn:aws:sts::assumed-role/Staff/app").
				WithIdentityProvider("idp", "alice", "https://idp.test").
				WithRequestContext(claims))
			require.NoError(t, err)
			session, err := generator.ValidateJWTWithClaims(token)
			require.NoError(t, err)
			assert.Equal(t, "arn:aws:iam::role/Staff", session.RoleArn)
			if claims == nil {
				claims = map[string]interface{}{}
			}
			assert.Equal(t, claims, session.RequestContext)
		})
	}
}
