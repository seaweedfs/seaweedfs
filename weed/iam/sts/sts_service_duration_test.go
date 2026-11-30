package sts

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/providers"
)

func newSTSServiceWithMaxSession(t *testing.T, maxSession time.Duration) *STSService {
	t.Helper()
	s := NewSTSService()
	assert.NoError(t, s.Initialize(&STSConfig{
		Issuer:           "test-issuer",
		SigningKey:       []byte("test-signing-key-at-least-32-bytes-long"),
		TokenDuration:    FlexibleDuration{Duration: time.Hour},
		MaxSessionLength: FlexibleDuration{Duration: maxSession},
	}))
	return s
}

func secondsPtr(v int64) *int64 { return &v }

func TestValidateSessionDurationSeconds_RespectsConfiguredMaxSessionLength(t *testing.T) {
	s := newSTSServiceWithMaxSession(t, 168*time.Hour)
	assert.NoError(t, s.validateSessionDurationSeconds(secondsPtr(604800)))
}

func TestValidateSessionDurationSeconds_RejectsAboveConfiguredMaxSessionLength(t *testing.T) {
	s := newSTSServiceWithMaxSession(t, 24*time.Hour)
	err := s.validateSessionDurationSeconds(secondsPtr(90000))
	assert.Error(t, err)
}

func TestValidateSessionDurationSeconds_FallsBackToDefaultWhenUnset(t *testing.T) {
	s := &STSService{}
	assert.NoError(t, s.validateSessionDurationSeconds(secondsPtr(43200)))
	err := s.validateSessionDurationSeconds(secondsPtr(43201))
	assert.Error(t, err)
}

func TestValidateSessionDurationSeconds_EnforcesMinimum(t *testing.T) {
	s := newSTSServiceWithMaxSession(t, 168*time.Hour)
	assert.Error(t, s.validateSessionDurationSeconds(secondsPtr(899)))
}

func TestValidateSessionDurationSeconds_NilReturnsNil(t *testing.T) {
	s := newSTSServiceWithMaxSession(t, 168*time.Hour)
	assert.NoError(t, s.validateSessionDurationSeconds(nil))
}

func TestValidateSessionDurationSeconds_SubMinimumMaxSessionLengthKeepsCapping(t *testing.T) {
	s := newSTSServiceWithMaxSession(t, 5*time.Minute)
	assert.NoError(t, s.validateSessionDurationSeconds(secondsPtr(900)))
	assert.NoError(t, s.validateSessionDurationSeconds(secondsPtr(43200)))
	assert.Error(t, s.validateSessionDurationSeconds(secondsPtr(43201)))
}

// The catalog's lower floor is per request: AssumeRoleForPrincipal takes it
// from MinDurationSeconds, and every other entry point keeps 900 s.
func TestSessionFloorIsLoweredOnlyForTheRequestThatAsks(t *testing.T) {
	s := newSTSServiceWithMaxSession(t, 12*time.Hour)

	// The floor a request names is the bound, and can only lower the default.
	assert.NoError(t, s.validateSessionDurationSecondsAtLeast(secondsPtr(60), 60), "positive control: the catalog's floor")
	assert.Error(t, s.validateSessionDurationSecondsAtLeast(secondsPtr(59), 60))
	assert.Error(t, s.validateSessionDurationSecondsAtLeast(secondsPtr(60), 0), "no floor named: 900")
	assert.Error(t, s.validateSessionDurationSecondsAtLeast(secondsPtr(60), -1))
	assert.NoError(t, s.validateSessionDurationSecondsAtLeast(secondsPtr(900), 1200), "a floor above 900 does not raise it")

	// The vend path itself: with the catalog's floor named, 60 s is minted;
	// without it, the same request is refused for its duration.
	s.SetTrustPolicyValidator(allowAllTrust{})
	vend := func(minSeconds int64) (*AssumeRoleResponse, error) {
		return s.AssumeRoleForPrincipal(context.Background(), &AssumeRoleForPrincipalRequest{
			RoleArn: "arn:aws:iam::role/IcebergTableAccess", Principal: "admin",
			DurationSeconds: secondsPtr(60), MinDurationSeconds: minSeconds,
		})
	}
	resp, err := vend(60)
	require.NoError(t, err, "positive control: the catalog's floor admits 60 s")
	assert.WithinDuration(t, time.Now().Add(60*time.Second), resp.Credentials.Expiration, 5*time.Second)
	_, err = vend(0)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "DurationSeconds must be between 900 and")

	// Negative control: every other STS action refuses 60 s.
	assert.Error(t, s.validateSessionDurationSeconds(secondsPtr(60)))
	assert.Error(t, s.validateAssumeRoleWithCredentialsRequest(&AssumeRoleWithCredentialsRequest{
		RoleArn: "arn:aws:iam::role/R", Username: "u", Password: "p", RoleSessionName: "s",
		ProviderName: "iceberg-catalog", DurationSeconds: secondsPtr(60),
	}), "AssumeRoleWithCredentials, even naming the catalog's provider")
	assert.Error(t, s.validateAssumeRoleWithWebIdentityRequest(&AssumeRoleWithWebIdentityRequest{
		WebIdentityToken: "t", RoleSessionName: "s", DurationSeconds: secondsPtr(60),
	}), "AssumeRoleWithWebIdentity")
}

// allowAllTrust admits every role assumption, so a test reaches what follows
// the trust check.
type allowAllTrust struct{}

func (allowAllTrust) ValidateTrustPolicyForWebIdentity(context.Context, string, string, *int64) error {
	return nil
}

func (allowAllTrust) ValidateTrustPolicyForCredentials(context.Context, string, *providers.ExternalIdentity) error {
	return nil
}
