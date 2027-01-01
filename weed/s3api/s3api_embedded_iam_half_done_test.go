package s3api

import (
	"context"
	"net/url"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
)

// contextStore refuses the writes of a request that is gone, as the filer and SQL stores do.
type contextStore struct {
	halfDeleteStore
}

func (s *contextStore) UpdateUser(ctx context.Context, username string, identity *iam_pb.Identity) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.halfDeleteStore.UpdateUser(ctx, username, identity)
}

func (s *contextStore) DeleteUser(ctx context.Context, username string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.fail("DeleteUser"); err != nil {
		return err
	}
	return s.MemoryStore.DeleteUser(ctx, username)
}

// newUserWithInlinePolicy has the user alice with the inline policy p.
func newUserWithInlinePolicy(t *testing.T) (*EmbeddedIamApiForTest, *contextStore) {
	t.Helper()
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{Name: "alice"}}})
	store := &contextStore{halfDeleteStore{MemoryStore: rec.MemoryStore}}
	api.credentialManager.Store = store
	executeAction(t, api, url.Values{
		"Action": {"PutUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"p"}, "PolicyDocument": {iamTargetedTestPolicy},
	})
	alice, err := store.GetUser(context.Background(), "alice")
	require.NoError(t, err)
	require.NotEmpty(t, alice.Actions)
	return api, store
}

// A change is completed when the client does not wait for the response.
func TestEmbeddedIamChangesOutliveTheClient(t *testing.T) {
	ctx := context.Background()
	gone, cancel := context.WithCancel(ctx)
	cancel()

	t.Run("DeleteUserPolicy", func(t *testing.T) {
		api, store := newUserWithInlinePolicy(t)
		_, iamErr := api.ExecuteAction(gone, url.Values{"Action": {"DeleteUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"p"}}, false, "")
		require.Nil(t, iamErr)
		alice, err := store.GetUser(ctx, "alice")
		require.NoError(t, err)
		require.Empty(t, alice.Actions)
		names, err := store.ListUserInlinePolicies(ctx, "alice")
		require.NoError(t, err)
		require.Empty(t, names)
	})
	t.Run("DeleteUser", func(t *testing.T) {
		api, store := newUserWithInlinePolicy(t)
		_, iamErr := api.ExecuteAction(gone, url.Values{"Action": {"DeleteUser"}, "UserName": {"alice"}}, false, "")
		require.Nil(t, iamErr)
		_, err := store.GetUser(ctx, "alice")
		require.ErrorIs(t, err, credential.ErrUserNotFound)
	})
}

// A user whose delete fails half way is not left with the actions of a policy that is gone.
func TestEmbeddedIamDeleteUserThatFailsLeavesNoActions(t *testing.T) {
	for _, write := range []string{"UpdateUser", "DeleteUserInlinePolicy", "DeleteUser"} {
		t.Run(write, func(t *testing.T) {
			ctx := context.Background()
			api, store := newUserWithInlinePolicy(t)
			store.failing = write
			del := url.Values{"Action": {"DeleteUser"}, "UserName": {"alice"}}
			_, iamErr := api.ExecuteAction(ctx, del, false, "")
			require.NotNil(t, iamErr)
			alice, err := store.GetUser(ctx, "alice")
			require.NoError(t, err)
			names, err := store.ListUserInlinePolicies(ctx, "alice")
			require.NoError(t, err)
			if len(names) == 0 {
				require.Empty(t, alice.Actions)
			}

			_, iamErr = api.ExecuteAction(ctx, del, false, "")
			require.Nil(t, iamErr)
			names, err = store.ListUserInlinePolicies(ctx, "alice")
			require.NoError(t, err)
			require.Empty(t, names)
		})
	}
}
