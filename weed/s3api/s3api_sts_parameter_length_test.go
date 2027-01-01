package s3api

import (
	"context"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/security"
)

func TestSTSParameterLengths(t *testing.T) {
	h := newUserSessionSTS(t)
	post := func(form url.Values) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		h.HandleSTSRequest(rec, r)
		return rec
	}
	for _, tc := range []struct {
		action, parameter string
		limit             int
	}{
		{"AssumeRoleWithWebIdentity", "WebIdentityToken", 20000},
		{"AssumeRoleWithWebIdentity", "RoleArn", 2048},
		{"AssumeRole", "RoleArn", 2048},
		{"AssumeRole", "ExternalId", 1224},
		{"AssumeRoleWithLDAPIdentity", "RoleArn", 2048},
		{"AssumeRoleWithLDAPIdentity", "LDAPUsername", 4096},
		{"AssumeRoleWithLDAPIdentity", "LDAPPassword", 4096},
	} {
		form := url.Values{"Action": {tc.action}, "RoleSessionName": {"app"}}
		form.Set(tc.parameter, strings.Repeat("a", tc.limit+1))
		rec := post(form)
		assert.Equal(t, http.StatusBadRequest, rec.Code, "%s %s", tc.action, tc.parameter)
		assert.Contains(t, rec.Body.String(), "InvalidParameterValue", "%s %s", tc.action, tc.parameter)
		assert.Contains(t, rec.Body.String(), tc.parameter+" must not be longer", tc.action)

		form.Set(tc.parameter, strings.Repeat("a", tc.limit))
		assert.NotContains(t, post(form).Body.String(), "must not be longer", "%s %s at its limit", tc.action, tc.parameter)
		form.Set(tc.parameter, strings.Repeat("\u00e9", tc.limit))
		assert.NotContains(t, post(form).Body.String(), "must not be longer", "%s %s counts characters", tc.action, tc.parameter)
	}

	// Parameters that the action does not read count as well.
	rec := post(url.Values{"Action": {"AssumeRole"}, "Other": {strings.Repeat("a", stsRequestBodyLimit)}})
	assert.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Contains(t, rec.Body.String(), "InvalidParameterValue")
}

// A token of the longest length makes a session, whose own token is longer.
func TestSessionOfTheLongestWebIdentityToken(t *testing.T) {
	issuer, sign := oidcIssuer(t)
	roleArn := "arn:aws:iam::" + defaultAccountID + ":role/Staff"
	manager := staffRole(t, issuer, roleArn, []policy.Statement{{Effect: "Allow", Action: []string{"s3:GetObject"}, Resource: []string{"*"}}})
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, ""), isAuthEnabled: true}
	h := NewSTSHandlers(manager.GetSTSService(), iam)

	groups := []string{}
	token := sign("alice")
	for next := token; len(next) <= stsParameterLimits["WebIdentityToken"]; next = sign("alice", groups...) {
		token = next
		groups = append(groups, strings.Repeat("g", 64))
	}
	require.Greater(t, len(token), 19000)

	form := url.Values{"Action": {"AssumeRoleWithWebIdentity"}, "RoleArn": {roleArn}, "RoleSessionName": {"app"}, "WebIdentityToken": {token}}
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	h.HandleSTSRequest(rec, r)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp AssumeRoleWithWebIdentityResponse
	require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
	require.Greater(t, len(resp.Result.Credentials.SessionToken), len(token))
	assert.Equal(t, s3err.ErrNone, readWithSession(t, h, resp.Result.Credentials))
}

func TestTokenLengthLimit(t *testing.T) {
	_, config := setupTestSTSService(t)
	service := sts.NewSTSService()
	require.NoError(t, service.Initialize(config))
	claims := sts.NewSTSSessionClaims("session", config.Issuer, time.Now().Add(time.Hour)).WithSessionName(strings.Repeat("n", security.MaxTokenLength))
	_, err := service.GetTokenGenerator().GenerateJWTWithClaims(claims)
	assert.ErrorContains(t, err, "can have", "a session that could not be used is not issued")
	long, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(config.SigningKey)
	require.NoError(t, err)
	_, err = service.ValidateSessionToken(context.Background(), long)
	assert.ErrorContains(t, err, "too long")

	issuer, sign := oidcIssuer(t)
	manager := staffRole(t, issuer, "arn:aws:iam::"+defaultAccountID+":role/Staff", nil)
	for token, want := range map[string]s3err.ErrorCode{
		sign("alice", "staff"): s3err.ErrNone,
		sign("alice", strings.Repeat("g", security.MaxTokenLength)): s3err.ErrAccessDenied,
	} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		_, errCode := NewS3IAMIntegration(manager, "").AuthenticateJWT(r.Context(), r)
		assert.Equal(t, want, errCode, "bearer token of %d bytes", len(token))
	}
}
