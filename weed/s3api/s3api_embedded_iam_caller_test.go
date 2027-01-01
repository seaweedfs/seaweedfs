package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// What a user asks for is decided on the user as it is stored when the request is carried out,
// and not as it was when the request was authenticated or when the users were loaded.
func TestIamRequestOfAUserThatWasDisabledMeanwhile(t *testing.T) {
	ctx := context.Background()
	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	shared := &sharedStore{MemoryStore: store}
	cm := &credential.CredentialManager{Store: shared}
	h := newUserSessionSTS(t)
	h.iam.SetCredentialManagerForTest(cm)
	api := &EmbeddedIamApi{iam: h.iam, credentialManager: cm}
	accountKey := STSCredentials{AccessKeyId: "accountkey", SecretAccessKey: "accountsecret"}
	users := func() *iam_pb.S3ApiConfiguration {
		return &iam_pb.S3ApiConfiguration{
			Identities: []*iam_pb.Identity{sessionUserBoss()},
			ServiceAccounts: []*iam_pb.ServiceAccount{{Id: "sa:boss:1", ParentUser: "boss", Credential: &iam_pb.Credential{
				AccessKey: accountKey.AccessKeyId, SecretKey: accountKey.SecretAccessKey,
			}}},
		}
	}
	require.NoError(t, store.CreateServiceAccount(ctx, users().ServiceAccounts[0]))
	require.NoError(t, h.iam.loadS3ApiConfiguration(users()))
	session := requestSession(t, h, sessionBossKey, assumeSelf)

	request := func(t *testing.T, signer STSCredentials, form url.Values) *httptest.ResponseRecorder {
		t.Helper()
		req, err := newTestRequest(http.MethodPost, "http://127.0.0.1:8333/", int64(len(form.Encode())), strings.NewReader(form.Encode()))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if signer.SessionToken != "" {
			req.Header.Set("X-Amz-Security-Token", signer.SessionToken)
		}
		require.NoError(t, signRequestV4(req, signer.AccessKeyId, signer.SecretAccessKey))
		recorder := httptest.NewRecorder()
		h.iam.AuthIamManagement(api.DoActions)(recorder, req)
		return recorder
	}
	disableUser := func(ident *iam_pb.Identity) { ident.Disabled = true }
	disableKey := func(ident *iam_pb.Identity) { ident.Credentials[0].Status = iamAccessKeyStatusInactive }
	actions := []url.Values{
		{"Action": {"UpdateAccessKey"}, "AccessKeyId": {sessionBossKey.AccessKeyId}, "Status": {iamAccessKeyStatusActive}},
		{"Action": {"CreateAccessKey"}},
	}

	for _, tt := range []struct {
		what   string
		signer STSCredentials
		change func(ident *iam_pb.Identity)
	}{
		{"user", sessionBossKey, disableUser},
		{"key", sessionBossKey, disableKey},
		{"user of the service account", accountKey, disableUser},
		{"user of the session", session, disableUser},
		{"key of the session", session, disableKey},
	} {
		for _, form := range actions {
			form.Set("UserName", "boss")
			for _, when := range []string{"before the users are loaded", "after that"} {
				t.Run(form.Get("Action")+"/"+tt.what+" "+when, func(t *testing.T) {
					require.NoError(t, store.SaveConfiguration(ctx, users()))
					require.NoError(t, h.iam.loadS3ApiConfiguration(users()))
					ok := request(t, tt.signer, actions[0])
					require.Equal(t, http.StatusOK, ok.Code, ok.Body.String())
					var disabled *iam_pb.Identity
					disable := func() {
						require.NoError(t, cm.ChangeUser(ctx, "boss", func(ident *iam_pb.Identity) error {
							tt.change(ident)
							return nil
						}))
						var err error
						disabled, err = cm.GetUser(ctx, "boss")
						require.NoError(t, err)
					}
					if when == "after that" {
						shared.changeByOther = disable
					} else {
						disable()
					}

					response := request(t, tt.signer, form)
					assert.Equal(t, http.StatusForbidden, response.Code, response.Body.String())
					assert.Contains(t, response.Body.String(), "InvalidClientTokenId")
					stored, err := cm.GetUser(ctx, "boss")
					require.NoError(t, err)
					assert.Equal(t, disabled.String(), stored.String())
				})
			}
		}
	}

	// Roles are stored elsewhere, and who changes them is a user all the same.
	require.NoError(t, store.SaveConfiguration(ctx, users()))
	require.NoError(t, h.iam.loadS3ApiConfiguration(users()))
	form := url.Values{"Action": {actionCreateRole}, "RoleName": {"first"}, "AssumeRolePolicyDocument": {spiffeTrustPolicy}}
	created := request(t, sessionBossKey, form)
	require.Equal(t, http.StatusOK, created.Code, created.Body.String())
	require.NoError(t, cm.ChangeUser(ctx, "boss", func(ident *iam_pb.Identity) error {
		ident.Disabled = true
		return nil
	}))
	form.Set("RoleName", "second")
	refused := request(t, sessionBossKey, form)
	assert.Equal(t, http.StatusForbidden, refused.Code, refused.Body.String())
}

// The keys of service accounts and of the users in the configuration of the server keep working.
func TestRevokedCallerErrorOfOtherKeys(t *testing.T) {
	stored := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}, {Name: "bob", Disabled: true}},
		ServiceAccounts: []*iam_pb.ServiceAccount{
			{Id: "sa1", ParentUser: "alice", Credential: &iam_pb.Credential{AccessKey: "ACCOUNT"}},
			{Id: "sa2", ParentUser: "alice", Credential: &iam_pb.Credential{AccessKey: "DISABLED"}, Disabled: true},
			{Id: "sa3", ParentUser: "bob", Credential: &iam_pb.Credential{AccessKey: "PARENTDISABLED"}},
		},
	}
	for _, tt := range []struct {
		key     string
		caller  *Identity
		revoked bool
	}{
		{"ACCOUNT", &Identity{Name: "alice"}, false},
		{"DISABLED", &Identity{Name: "alice"}, true},
		{"PARENTDISABLED", &Identity{Name: "bob"}, true},
		{"GONE", &Identity{Name: "alice"}, true},
		{"STATIC", &Identity{Name: "admin", IsStatic: true}, false},
		{"", &Identity{Name: "session"}, false},
		{"", &Identity{Name: "session", sessionUser: &Identity{Name: "alice"}, sessionKey: "ACCOUNT"}, false},
		{"", &Identity{Name: "session", sessionUser: &Identity{Name: "alice"}, sessionKey: "GONE"}, true},
		{"", &Identity{Name: "session", sessionUser: &Identity{Name: "admin", IsStatic: true}, sessionKey: "STATIC"}, false},
	} {
		ctx := s3_constants.SetIdentityInContext(context.Background(), tt.caller)
		ctx = s3_constants.SetStoredAccessKeyIdInContext(ctx, tt.key, "secret")
		assert.Equal(t, tt.revoked, RevokedCallerError(ctx, nil, stored) != nil, tt.key)
	}
}
