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
	const keyId, secret = "AKIACALLERALICE00000", "alice-secret-for-loopback-tests-only"
	ctx := context.Background()
	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	shared := &sharedStore{MemoryStore: store}
	cm := &credential.CredentialManager{Store: shared}
	s3iam := newRevokeIAM(t, revokeIdentity("alice", keyId, secret))
	s3iam.SetCredentialManagerForTest(cm)
	api := &EmbeddedIamApi{iam: s3iam, credentialManager: cm}

	request := func(t *testing.T, form url.Values) *httptest.ResponseRecorder {
		t.Helper()
		req, err := newTestRequest(http.MethodPost, "http://127.0.0.1:8333/", int64(len(form.Encode())), strings.NewReader(form.Encode()))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		require.NoError(t, signRequestV4(req, keyId, secret))
		recorder := httptest.NewRecorder()
		s3iam.AuthIamManagement(api.DoActions)(recorder, req)
		return recorder
	}
	disable := map[string]func(ident *iam_pb.Identity){
		"user": func(ident *iam_pb.Identity) { ident.Disabled = true },
		"key":  func(ident *iam_pb.Identity) { ident.Credentials[0].Status = iamAccessKeyStatusInactive },
	}
	actions := []url.Values{
		{"Action": {"UpdateAccessKey"}, "AccessKeyId": {keyId}, "Status": {iamAccessKeyStatusActive}},
		{"Action": {"CreateAccessKey"}},
	}

	for what, change := range disable {
		for _, form := range actions {
			form.Set("UserName", "alice")
			for _, when := range []string{"before the users are loaded", "after that"} {
				t.Run(form.Get("Action")+"/"+what+" "+when, func(t *testing.T) {
					require.NoError(t, store.SaveConfiguration(ctx, &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{revokeIdentity("alice", keyId, secret)}}))
					require.Equal(t, http.StatusOK, request(t, actions[0]).Code)
					var disabled *iam_pb.Identity
					disableUser := func() {
						require.NoError(t, cm.ChangeUser(ctx, "alice", func(ident *iam_pb.Identity) error {
							change(ident)
							return nil
						}))
						var err error
						disabled, err = cm.GetUser(ctx, "alice")
						require.NoError(t, err)
					}
					if when == "after that" {
						shared.changeByOther = disableUser
					} else {
						disableUser()
					}

					response := request(t, form)
					assert.Equal(t, http.StatusForbidden, response.Code, response.Body.String())
					assert.Contains(t, response.Body.String(), "InvalidClientTokenId")
					stored, err := cm.GetUser(ctx, "alice")
					require.NoError(t, err)
					assert.Equal(t, disabled.String(), stored.String())
				})
			}
		}
	}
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
	} {
		ctx := s3_constants.SetIdentityInContext(context.Background(), tt.caller)
		ctx = s3_constants.SetStoredAccessKeyIdInContext(ctx, tt.key, "secret")
		assert.Equal(t, tt.revoked, RevokedCallerError(ctx, nil, stored) != nil, tt.key)
	}
}
