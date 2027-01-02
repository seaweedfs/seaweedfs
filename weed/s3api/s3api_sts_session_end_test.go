package s3api

import (
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

func sessionEndOf(t *testing.T, creds STSCredentials) time.Time {
	t.Helper()
	end, err := time.Parse(time.RFC3339, creds.Expiration)
	require.NoError(t, err)
	return end
}

func withParameter(form url.Values, name, value string) url.Values {
	form = maps.Clone(form)
	form.Set(name, value)
	return form
}

// A session ends with the key that it was requested with, whatever duration was asked
// for, and so does the next session of a session.
func TestSessionEndsWithItsKey(t *testing.T) {
	h := newUserSessionSTS(t)
	manager := h.iam.iamIntegration.(IAMManagerProvider).GetIAMManager()
	require.NoError(t, manager.CreateRole(context.Background(), "", "Reader", &integration.RoleDefinition{
		RoleName:         "Reader",
		AttachedPolicies: []string{"Read"},
		TrustPolicy: &policy.PolicyDocument{
			Version:   "2012-10-17",
			Statement: []policy.Statement{{Effect: "Allow", Principal: "*", Action: []string{"sts:AssumeRole"}}},
		},
	}))
	keyEnd := time.Now().Add(20 * time.Minute).Truncate(time.Second)
	require.NoError(t, h.iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{sessionUserDev()},
		ServiceAccounts: []*iam_pb.ServiceAccount{{
			Id: "nightly", ParentUser: "dev", Expiration: keyEnd.Unix(),
			Credential: &iam_pb.Credential{AccessKey: "nightlykey", SecretKey: "nightlysecret"},
		}},
	}))
	nightlyKey := STSCredentials{AccessKeyId: "nightlykey", SecretAccessKey: "nightlysecret"}
	assumeReader := withParameter(assumeSelf, "RoleArn", "arn:aws:iam::"+defaultAccountID+":role/Reader")

	for name, form := range map[string]url.Values{"named role": assumeReader, "the user itself": assumeSelf, "federation": federate} {
		for _, seconds := range []string{"", "7200"} {
			if seconds != "" {
				form = withParameter(form, "DurationSeconds", seconds)
			}
			session := requestSession(t, h, nightlyKey, form)
			assert.True(t, sessionEndOf(t, session).Equal(keyEnd), "%s, DurationSeconds %q: ends at %s, the key at %s", name, seconds, session.Expiration, keyEnd)
			info, err := h.stsService.ValidateSessionToken(context.Background(), session.SessionToken)
			require.NoError(t, err)
			assert.True(t, info.ExpiresAt.Equal(keyEnd), "%s: token", name)
			assert.Equal(t, s3err.ErrNone, readWithSession(t, h, session), name)
		}
		shorter := requestSession(t, h, nightlyKey, withParameter(form, "DurationSeconds", "900"))
		assert.True(t, sessionEndOf(t, shorter).Before(keyEnd), "%s: a shorter session keeps its duration", name)
	}

	for keyName, key := range map[string]STSCredentials{"a key with an end": nightlyKey, "a key without": sessionDevKey} {
		session := requestSession(t, h, key, withParameter(assumeReader, "DurationSeconds", "900"))
		for name, form := range map[string]url.Values{"named role": assumeReader, "the same role": assumeSelf} {
			next := session
			for range 2 {
				next = requestSession(t, h, next, withParameter(form, "DurationSeconds", "3600"))
				end := sessionEndOf(t, next)
				assert.Equal(t, key == nightlyKey, end.Equal(keyEnd), "%s, %s: ends at %s", keyName, name, end)
				assert.True(t, end.After(sessionEndOf(t, session)), "%s, %s: a renewed session ends later", keyName, name)
			}
		}
	}
}

func TestFederationTokenRespectsMaxSessionLength(t *testing.T) {
	iam := newUserSessionSTS(t).iam
	for _, tc := range []struct {
		configured time.Duration
		requested  string
		want       time.Duration // 0 if refused
	}{
		{0, "", 12 * time.Hour},
		{0, "129600", 36 * time.Hour},
		{time.Hour, "", time.Hour},
		{time.Hour, "900", 15 * time.Minute},
		{time.Hour, "3600", time.Hour},
		{time.Hour, "3601", 0},
		{12 * time.Hour, "43201", 0},
		{24 * time.Hour, "", 12 * time.Hour},
		{24 * time.Hour, "86400", 24 * time.Hour},
		{168 * time.Hour, "129600", 36 * time.Hour},
		{168 * time.Hour, "129601", 0},
		{5 * time.Minute, "", 5 * time.Minute},
		{5 * time.Minute, "900", 5 * time.Minute},
	} {
		service := sts.NewSTSService()
		require.NoError(t, service.Initialize(&sts.STSConfig{
			MaxSessionLength: sts.FlexibleDuration{Duration: tc.configured},
			SigningKey:       []byte("test-signing-key-at-least-32-bytes-long-for-security"),
		}))
		h := NewSTSHandlers(service, iam)
		form := federate
		if tc.requested != "" {
			form = withParameter(form, "DurationSeconds", tc.requested)
		}
		if tc.want > 0 {
			before := time.Now().Truncate(time.Second)
			end := sessionEndOf(t, requestSession(t, h, sessionDevKey, form))
			assert.False(t, end.Before(before.Add(tc.want)) || end.After(time.Now().Add(tc.want)), "%v, DurationSeconds %q: ends in %v", tc.configured, tc.requested, time.Until(end))
			continue
		}
		body := form.Encode()
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		h.HandleSTSRequest(rec, r)
		assert.Equal(t, http.StatusBadRequest, rec.Code, "%v, DurationSeconds %q", tc.configured, tc.requested)
		assert.Contains(t, rec.Body.String(), "DurationSeconds must be between 900 and", "%v, DurationSeconds %q", tc.configured, tc.requested)
	}
}

// A catalog token or an API key does not say when the key behind it ends.
func TestVendedSessionEndsWithTheStoredKey(t *testing.T) {
	s3a := vendingServer(t)
	keyEnd := time.Now().Add(20 * time.Minute).Truncate(time.Second)
	s3a.iam.nameToIdentity["shared-user"].Credentials[0].Expiration = keyEnd.Unix()
	assert.True(t, vend(t, s3a, "shared-user", sharedKeyA, sharedSecretA).Expiration.Equal(keyEnd))
	assert.True(t, vend(t, s3a, "shared-user", sharedKeyB, sharedSecretB).Expiration.After(keyEnd), "the other key has no end")

	s3a.iam.nameToIdentity["shared-user"].Credentials[0].Expiration = time.Now().Add(10 * time.Minute).Unix()
	ctx := s3_constants.SetStoredAccessKeyIdInContext(context.Background(), sharedKeyA, sharedSecretA)
	creds, err := s3a.VendTableCredentials(forTable(ctx), "shared-user", "warehouse", "ns/t", false, 0)
	require.NoError(t, err)
	assert.Nil(t, creds, "less than the shortest STS session remains")
}
