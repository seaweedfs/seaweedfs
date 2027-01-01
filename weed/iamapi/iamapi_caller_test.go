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

	changes := map[string]func() error{
		"user disabled": func() error {
			return cm.ChangeUser(ctx, "power_user", func(ident *iam_pb.Identity) error {
				ident.Disabled = true
				return nil
			})
		},
		"key deactivated": func() error {
			return cm.ChangeUser(ctx, "power_user", func(ident *iam_pb.Identity) error {
				ident.Credentials[0].Status = accessKeyStatusInactive
				return nil
			})
		},
		"user deleted": func() error { return cm.DeleteUser(ctx, "power_user") },
	}
	for what, change := range changes {
		for _, body := range []string{reactivate, "Action=CreateAccessKey&UserName=power_user"} {
			for _, when := range []string{"before the users are loaded", "after that"} {
				t.Run(body[:22]+"/"+what+" "+when, func(t *testing.T) {
					require.NoError(t, store.SaveConfiguration(ctx, &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{
						Name:        "power_user",
						Credentials: []*iam_pb.Credential{{AccessKey: keyId, SecretKey: secret}},
					}}}))
					require.Equal(t, http.StatusOK, postSignedIamAction(t, server.URL, keyId, secret, "", reactivate).StatusCode)
					var changed *iam_pb.Identity
					run := func() {
						assert.NoError(t, change())
						changed, _ = cm.GetUser(ctx, "power_user")
					}
					if when == "after that" {
						shared.changeRecords = run
					} else {
						run()
					}

					response := postSignedIamAction(t, server.URL, keyId, secret, "", body)
					answer, err := io.ReadAll(response.Body)
					require.NoError(t, err)
					wantStatus, wantCode := http.StatusForbidden, "InvalidClientTokenId"
					if what == "user deleted" && when == "after that" {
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
