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

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

var (
	sessionDevKey  = STSCredentials{AccessKeyId: "devkey", SecretAccessKey: "devsecret"}
	sessionBossKey = STSCredentials{AccessKeyId: "bosskey", SecretAccessKey: "bosssecret"}
	federate       = url.Values{"Action": {"GetFederationToken"}, "Name": {"app"}}
	assumeSelf     = url.Values{"Action": {"AssumeRole"}, "RoleSessionName": {"self"}}
)

func sessionUserDev() *iam_pb.Identity {
	return &iam_pb.Identity{
		Name:        "dev",
		Credentials: []*iam_pb.Credential{{AccessKey: "devkey", SecretKey: "devsecret"}},
		PolicyNames: []string{"Read"},
	}
}

func sessionUserBoss() *iam_pb.Identity {
	return &iam_pb.Identity{
		Name:        "boss",
		Credentials: []*iam_pb.Credential{{AccessKey: "bosskey", SecretKey: "bosssecret"}},
		Actions:     []string{"Admin"},
	}
}

// newUserSessionSTS serves dev, whose policy lets it read and get sessions, and
// boss, who is an admin without policies.
func newUserSessionSTS(t *testing.T) *STSHandlers {
	t.Helper()
	manager := newTestSTSIntegrationManager(t)
	manager.SetUserStore(&mockUserStore{})
	for name, statement := range map[string]policy.Statement{
		"Read":    {Effect: "Allow", Action: []string{"s3:GetObject", "sts:GetFederationToken", "sts:AssumeRole"}, Resource: []string{"*"}},
		"DenyAll": {Effect: "Deny", Action: []string{"*"}, Resource: []string{"*"}},
	} {
		require.NoError(t, manager.CreatePolicy(context.Background(), "", name, &policy.PolicyDocument{
			Version: "2012-10-17", Statement: []policy.Statement{statement},
		}))
	}
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
	require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{sessionUserDev(), sessionUserBoss()},
	}))
	return NewSTSHandlers(manager.GetSTSService(), iam)
}

func requestSession(t *testing.T, h *STSHandlers, caller STSCredentials, form url.Values) STSCredentials {
	t.Helper()
	body := form.Encode()
	req, err := newTestRequest(http.MethodPost, "http://sts.seaweedfs.test/", int64(len(body)), strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if caller.SessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", caller.SessionToken)
	}
	require.NoError(t, signRequestV4(req, caller.AccessKeyId, caller.SecretAccessKey))

	rec := httptest.NewRecorder()
	h.HandleSTSRequest(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp struct {
		Federated *STSCredentials `xml:"GetFederationTokenResult>Credentials"`
		Assumed   *STSCredentials `xml:"AssumeRoleResult>Credentials"`
		LDAP      *STSCredentials `xml:"AssumeRoleWithLDAPIdentityResult>Credentials"`
	}
	require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp))
	if resp.Federated != nil {
		return *resp.Federated
	}
	if resp.LDAP != nil {
		return *resp.LDAP
	}
	require.NotNil(t, resp.Assumed)
	return *resp.Assumed
}

func readWithSession(t *testing.T, h *STSHandlers, creds STSCredentials) s3err.ErrorCode {
	t.Helper()
	r, err := newTestRequest(http.MethodGet, "http://s3.seaweedfs.test/bucket/key", 0, nil)
	require.NoError(t, err)
	r.Header.Set("X-Amz-Security-Token", creds.SessionToken)
	require.NoError(t, signRequestV4(r, creds.AccessKeyId, creds.SecretAccessKey))
	_, errCode := h.iam.authRequest(mux.SetURLVars(r, map[string]string{"bucket": "bucket", "object": "key"}), s3_constants.ACTION_READ)
	return errCode
}

// A session with a user's own rights has the policies that the user and its
// groups have at the time of the request, and ends with the user or the key.
func TestUserSessionFollowsItsUser(t *testing.T) {
	for name, form := range map[string]url.Values{"federation token": federate, "self-assumed session": assumeSelf} {
		t.Run(name, func(t *testing.T) {
			h := newUserSessionSTS(t)
			session := requestSession(t, h, sessionDevKey, form)
			require.Equal(t, s3err.ErrNone, readWithSession(t, h, session))

			for _, tt := range []struct {
				name   string
				change func(dev *iam_pb.Identity)
				want   s3err.ErrorCode
			}{
				{"policy detached", func(dev *iam_pb.Identity) { dev.PolicyNames = nil }, s3err.ErrAccessDenied},
				{"Deny attached", func(dev *iam_pb.Identity) { dev.PolicyNames = append(dev.PolicyNames, "DenyAll") }, s3err.ErrAccessDenied},
				{"user disabled", func(dev *iam_pb.Identity) { dev.Disabled = true }, s3err.ErrInvalidAccessKeyID},
				{"key inactive", func(dev *iam_pb.Identity) { dev.Credentials[0].Status = iamAccessKeyStatusInactive }, s3err.ErrInvalidAccessKeyID},
				{"key deleted", func(dev *iam_pb.Identity) { dev.Credentials[0].AccessKey = "devkey2" }, s3err.ErrInvalidAccessKeyID},
				{"another key of that id", func(dev *iam_pb.Identity) { dev.Credentials[0].SecretKey = "devsecret2" }, s3err.ErrInvalidAccessKeyID},
				{"no change", func(dev *iam_pb.Identity) {}, s3err.ErrNone},
			} {
				dev := sessionUserDev()
				tt.change(dev)
				require.NoError(t, storeAndUpsertIdentity(h.iam, dev))
				assert.Equal(t, tt.want, readWithSession(t, h, session), tt.name)
			}

			require.NoError(t, storeAndPutGroup(h.iam, &iam_pb.Group{Name: "held", Members: []string{"dev"}, PolicyNames: []string{"DenyAll"}}))
			assert.Equal(t, s3err.ErrAccessDenied, readWithSession(t, h, session), "Deny of a group")
			h.iam.RemoveGroup("held")
			require.Equal(t, s3err.ErrNone, readWithSession(t, h, session), "no group")

			h.iam.RemoveIdentity("dev")
			assert.Equal(t, s3err.ErrInvalidAccessKeyID, readWithSession(t, h, session), "user deleted")
		})
	}
}

// The session that an admin assumed for itself is one of an admin only as long
// as the user is an admin.
func TestSelfAssumedAdminSessionFollowsItsUser(t *testing.T) {
	h := newUserSessionSTS(t)
	session := requestSession(t, h, sessionBossKey, assumeSelf)
	require.Equal(t, s3err.ErrNone, readWithSession(t, h, session))

	boss := sessionUserBoss()
	boss.PolicyNames = []string{"DenyAll"}
	require.NoError(t, storeAndUpsertIdentity(h.iam, boss))
	assert.Equal(t, s3err.ErrAccessDenied, readWithSession(t, h, session), "Deny attached")

	boss = sessionUserBoss()
	boss.Actions = nil
	require.NoError(t, storeAndUpsertIdentity(h.iam, boss))
	assert.Equal(t, s3err.ErrAccessDenied, readWithSession(t, h, session), "not an admin anymore")

	h.iam.RemoveIdentity("boss")
	assert.Equal(t, s3err.ErrInvalidAccessKeyID, readWithSession(t, h, session), "user deleted")
}

// A user who becomes an admin is one in the sessions it assumed for itself
// before, within the policies of those sessions.
func TestSelfAssumedSessionOfNewAdmin(t *testing.T) {
	h := newUserSessionSTS(t)
	session := requestSession(t, h, sessionDevKey, assumeSelf)
	restricted := requestSession(t, h, sessionDevKey, url.Values{"Action": {"AssumeRole"}, "RoleSessionName": {"self"},
		"Policy": {`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"*"}]}`}})

	dev := sessionUserDev()
	dev.PolicyNames, dev.Actions = nil, []string{"Admin"}
	require.NoError(t, storeAndUpsertIdentity(h.iam, dev))
	assert.Equal(t, s3err.ErrNone, readWithSession(t, h, session))
	assert.Equal(t, s3err.ErrAccessDenied, readWithSession(t, h, restricted), "session policy")
}

// A session from before sessions named the key they were requested with still
// follows the user.
func TestUserSessionWithoutKeyFollowsItsUser(t *testing.T) {
	h := newUserSessionSTS(t)
	sessionId, err := sts.GenerateSessionId()
	require.NoError(t, err)
	expiration := time.Now().Add(time.Hour)
	token, err := h.stsService.GetTokenGenerator().GenerateJWTWithClaims(
		sts.NewSTSSessionClaims(sessionId, h.stsService.Config.Issuer, expiration).
			WithSessionName("app").
			WithRoleInfo(generatePrincipalArn("dev"), defaultAccountID+":app", "arn:aws:sts::"+defaultAccountID+":federated-user/app").
			WithPolicies([]string{"Read"}))
	require.NoError(t, err)
	creds, err := h.stsService.GetCredentialGenerator().GenerateTemporaryCredentials(sessionId, expiration)
	require.NoError(t, err)
	session := STSCredentials{AccessKeyId: creds.AccessKeyId, SecretAccessKey: creds.SecretAccessKey, SessionToken: token}
	require.Equal(t, s3err.ErrNone, readWithSession(t, h, session))

	dev := sessionUserDev()
	dev.PolicyNames = nil
	require.NoError(t, storeAndUpsertIdentity(h.iam, dev))
	assert.Equal(t, s3err.ErrAccessDenied, readWithSession(t, h, session), "policy detached")
	h.iam.RemoveIdentity("dev")
	assert.Equal(t, s3err.ErrInvalidAccessKeyID, readWithSession(t, h, session), "user deleted")
}

// The session of a role is the role's, whoever assumed it.
func TestRoleSessionIsNotBoundToTheCallersKey(t *testing.T) {
	manager, iam := newSharedRoleIAM(t)
	creds := assumeSharedRole(t, manager, iam, sessionUserAccessKey, sessionUserSecretKey, "", "bob").Credentials
	session, err := manager.GetSTSService().ValidateSessionToken(context.Background(), creds.SessionToken)
	require.NoError(t, err)
	assert.Empty(t, session.BoundAccessKeyId)
}
