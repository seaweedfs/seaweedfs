package sts

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sessionTokenForTest(t testing.TB, generator *TokenGenerator, lifetime time.Duration) string {
	claims := NewSTSSessionClaims("session", generator.issuer, time.Now().Add(lifetime)).
		WithRoleInfo("arn:aws:iam::role/reader", "reader:me", "arn:aws:sts::assumed-role/reader/me").
		WithPolicies([]string{"read", "list"}).
		WithKeyExpiration(time.Now().Add(2 * time.Hour)).
		WithSessionPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`)
	claims.RequestContext = map[string]interface{}{"jwt:preferred_username": "me", "jwt:groups": []string{"readers"}}
	token, err := generator.GenerateJWTWithClaims(claims)
	require.NoError(t, err)
	return token
}

// Every request of a session has the same token. What one of them does with the claims is
// not seen by the next.
func TestClaimsOfAVerifiedToken(t *testing.T) {
	generator := NewTokenGenerator([]byte("key"), "issuer")
	token := sessionTokenForTest(t, generator, time.Hour)
	want, err := NewTokenGenerator([]byte("key"), "issuer").ValidateJWTWithClaims(token)
	require.NoError(t, err)
	for range 3 {
		claims, err := generator.ValidateJWTWithClaims(token)
		require.NoError(t, err)
		assert.Equal(t, want, claims)
		claims.Policies[0] = "admin"
		claims.RequestContext["is_admin"] = true
		claims.RequestContext["jwt:groups"].([]interface{})[0] = "admins"
		claims.issuedContext["jwt:preferred_username"] = "you"
		claims.issuedContext["jwt:groups"].([]interface{})[0] = "admins"
		claims.ExpiresAt.Time = claims.ExpiresAt.Add(time.Hour)
		claims.NotBefore.Time = claims.NotBefore.Add(-time.Hour)
		claims.IssuedAt.Time = claims.IssuedAt.Add(-time.Hour)
		claims.KeyExpiresAt.Time = claims.KeyExpiresAt.Add(time.Hour)
		claims.SessionPolicy = ""
	}
	assert.Equal(t, 1, generator.verified.Len())
}

func TestVerifiedTokenDoesNotVouchForOthers(t *testing.T) {
	generator := NewTokenGenerator([]byte("key"), "issuer")
	token := sessionTokenForTest(t, generator, time.Hour)
	_, err := generator.ValidateJWTWithClaims(token)
	require.NoError(t, err)

	signature := strings.LastIndex(token, ".") + 1
	for name, other := range map[string]string{
		"another signature": token[:signature] + strings.Repeat("A", len(token)-signature),
		"no signature":      token[:signature],
		"other claims":      sessionTokenForTest(t, NewTokenGenerator([]byte("other key"), "issuer"), time.Minute),
	} {
		for range 2 {
			_, err := generator.ValidateJWTWithClaims(other)
			assert.Error(t, err, name)
		}
	}
	_, err = NewTokenGenerator([]byte("other key"), "issuer").ValidateJWTWithClaims(token)
	assert.Error(t, err)
	assert.Equal(t, 1, generator.verified.Len())
}

func TestVerifiedTokenExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		generator := NewTokenGenerator([]byte("key"), "issuer")
		token := sessionTokenForTest(t, generator, time.Minute)
		_, err := generator.ValidateJWTWithClaims(token)
		require.NoError(t, err)
		time.Sleep(59 * time.Second)
		_, err = generator.ValidateJWTWithClaims(token)
		require.NoError(t, err)
		time.Sleep(2 * time.Second)
		_, err = generator.ValidateJWTWithClaims(token)
		assert.ErrorContains(t, err, "token is expired")
	})
}

func TestIsIssuer(t *testing.T) {
	generator := NewTokenGenerator([]byte("key"), "issuer")
	service := &STSService{Config: &STSConfig{Issuer: "issuer"}, tokenGenerator: generator}
	token := sessionTokenForTest(t, generator, time.Hour)
	assert.True(t, service.IsIssuer(token), "before the token is verified")
	_, err := generator.ValidateJWTWithClaims(token)
	require.NoError(t, err)
	assert.True(t, service.IsIssuer(token))
	other := NewTokenGenerator([]byte("key"), "other issuer")
	assert.False(t, service.IsIssuer(sessionTokenForTest(t, other, time.Hour)))
	assert.False(t, service.IsIssuer("no token"))
	assert.False(t, (*STSService)(nil).IsIssuer(token))
}

func TestParseSessionPolicy(t *testing.T) {
	const text = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}`
	for range 2 {
		document, err := ParseSessionPolicy(text)
		require.NoError(t, err)
		assert.Equal(t, "s3:GetObject", document.Statement[0].Action[0])
		_, err = ParseSessionPolicy(text[1:])
		assert.ErrorContains(t, err, "invalid session policy JSON")
		_, err = ParseSessionPolicy(strings.Replace(text, "Allow", "Maybe", 1))
		assert.ErrorContains(t, err, "invalid session policy document")
	}
}

func BenchmarkValidateJWTWithClaims(b *testing.B) {
	generator := NewTokenGenerator([]byte("key"), "issuer")
	token := sessionTokenForTest(b, generator, time.Hour)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := generator.ValidateJWTWithClaims(token); err != nil {
			b.Fatal(err)
		}
	}
}
