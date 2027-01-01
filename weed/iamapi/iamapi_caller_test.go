package iamapi

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// What a user asks for is decided on the user as it is stored when the request is carried out,
// and not as it was when the request was authenticated or when the users were loaded.
func TestRequestOfAUserThatWasDisabledMeanwhile(t *testing.T) {
	const keyId, secret = "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
	const accountKeyId, accountSecret = "AKIASERVICEACCOUNT00", "service-account-secret-for-tests-only"
	const reactivate = "Action=UpdateAccessKey&UserName=power_user&Status=Active&AccessKeyId=" + keyId
	ctx := context.Background()
	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	shared := &sharedStore{MemoryStore: store}
	cm := &credential.CredentialManager{Store: shared}
	iam := &s3api.IdentityAccessManagement{}
	iam.SetCredentialManagerForTest(cm)
	require.NoError(t, iam.LoadS3ApiConfigurationFromBytes([]byte(authzConfigJSON)))
	router := mux.NewRouter().SkipClean(true)
	(&IamApiServer{iam: iam, s3ApiConfig: &countingConfigSaver{cm: cm}}).registerRouter(router)
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)

	config := &iam_pb.S3ApiConfiguration{
		// The service account needs the grant.
		Identities: []*iam_pb.Identity{{
			Name: "power_user", Actions: []string{"iam:*"}, Credentials: []*iam_pb.Credential{{AccessKey: keyId, SecretKey: secret}},
		}},
		ServiceAccounts: []*iam_pb.ServiceAccount{{
			Id: "sa:power_user:1", ParentUser: "power_user", Credential: &iam_pb.Credential{AccessKey: accountKeyId, SecretKey: accountSecret},
		}},
	}
	require.NoError(t, store.CreateServiceAccount(ctx, config.ServiceAccounts[0]))
	disableUser := func() error {
		return cm.ChangeUser(ctx, "power_user", func(ident *iam_pb.Identity) error {
			ident.Disabled = true
			return nil
		})
	}
	disableKey := func() error {
		return cm.ChangeUser(ctx, "power_user", func(ident *iam_pb.Identity) error {
			ident.Credentials[0].Status = accessKeyStatusInactive
			return nil
		})
	}
	// By an earlier version, which did not refuse a user with service accounts.
	deleteUser := func() error { return store.DeleteUser(ctx, "power_user") }
	for _, tt := range []struct {
		what          string
		keyId, secret string
		change        func() error
		deleted       bool
	}{
		{"user disabled", keyId, secret, disableUser, false},
		{"key deactivated", keyId, secret, disableKey, false},
		{"user deleted", keyId, secret, deleteUser, true},
		{"user of the service account disabled", accountKeyId, accountSecret, disableUser, false},
		{"user of the service account deleted", accountKeyId, accountSecret, deleteUser, true},
	} {
		for _, body := range []string{reactivate, "Action=CreateAccessKey&UserName=power_user"} {
			for _, when := range []string{"before the users are loaded", "after that"} {
				t.Run(body[:22]+"/"+tt.what+" "+when, func(t *testing.T) {
					require.NoError(t, store.SaveConfiguration(ctx, config))
					require.NoError(t, iam.ReplaceS3ApiConfiguration(config))
					require.Equal(t, http.StatusOK, postSignedIamAction(t, server.URL, tt.keyId, tt.secret, "", reactivate).StatusCode)
					var changed *iam_pb.Identity
					run := func() {
						assert.NoError(t, tt.change())
						changed, _ = cm.GetUser(ctx, "power_user")
					}
					if when == "after that" {
						shared.changeRecords = run
					} else {
						run()
					}

					response := postSignedIamAction(t, server.URL, tt.keyId, tt.secret, "", body)
					answer, err := io.ReadAll(response.Body)
					require.NoError(t, err)
					wantStatus, wantCode := http.StatusForbidden, "InvalidClientTokenId"
					if tt.deleted && when == "after that" {
						wantStatus, wantCode = http.StatusNotFound, "NoSuchEntity"
					}
					assert.Equal(t, wantStatus, response.StatusCode, string(answer))
					assert.Contains(t, string(answer), "<Code>"+wantCode+"</Code>")
					stored, _ := cm.GetUser(ctx, "power_user")
					assert.Equal(t, changed.String(), stored.String())
				})
			}
		}
	}
}
