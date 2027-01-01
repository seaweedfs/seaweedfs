package s3api

import (
	"context"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/require"
)

// contextStore refuses the writes of a request that is gone, as the filer and SQL stores do.
type contextStore struct {
	halfDeleteStore
	putsToFailure int // of an inline policy, if not 0
}

func (s *contextStore) PutUserInlinePolicy(ctx context.Context, userName, policyName string, document policy_engine.PolicyDocument) error {
	if s.putsToFailure > 0 {
		if s.putsToFailure--; s.putsToFailure == 0 {
			s.failing = "PutUserInlinePolicy"
		}
	}
	return s.halfDeleteStore.PutUserInlinePolicy(ctx, userName, policyName, document)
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
	store := &contextStore{halfDeleteStore: halfDeleteStore{MemoryStore: rec.MemoryStore}}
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

// newUserToRename has the user alice with the inline policies p and q. The store copies the
// policies for a rename, unless atomic.
func newUserToRename(t *testing.T, atomic bool) (*EmbeddedIamApiForTest, *contextStore) {
	t.Helper()
	api, store := newUserWithInlinePolicy(t)
	executeAction(t, api, url.Values{
		"Action": {"PutUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"q"}, "PolicyDocument": {iamTargetedTestPolicy},
	})
	if !atomic {
		api.credentialManager.Store = credential.NewPropagatingCredentialStore(store, nil, nil)
	}
	return api, store
}

var renameAlice = url.Values{"Action": {"UpdateUser"}, "UserName": {"alice"}, "NewUserName": {"alicia"}}

// A rename that has copied some or all of the policies when it fails can be repeated.
func TestEmbeddedIamRenameAgainAfterAFailure(t *testing.T) {
	for name, fail := range map[string]struct {
		prepare func(*contextStore)
		copies  int
	}{
		"second copy": {func(s *contextStore) { s.putsToFailure = 2 }, 1},
		"identity":    {func(s *contextStore) { s.failing = "UpdateUser" }, 2},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			api, store := newUserToRename(t, false)
			fail.prepare(store)
			_, iamErr := api.ExecuteAction(ctx, renameAlice, false, "")
			require.NotNil(t, iamErr)
			names, err := store.ListUserInlinePolicies(ctx, "alicia")
			require.NoError(t, err)
			require.Len(t, names, fail.copies)

			executeAction(t, api, renameAlice)
			names, err = store.ListUserInlinePolicies(ctx, "alicia")
			require.NoError(t, err)
			require.ElementsMatch(t, []string{"p", "q"}, names)
			names, err = store.ListUserInlinePolicies(ctx, "alice")
			require.NoError(t, err)
			require.Empty(t, names)
			_, err = store.GetUser(ctx, "alice")
			require.ErrorIs(t, err, credential.ErrUserNotFound)
		})
	}
}

// Policies under the new name that are not the user's own are not given to it.
func TestEmbeddedIamRenameToANameWithOtherPolicies(t *testing.T) {
	other := strings.Replace(iamTargetedTestPolicy, "bench", "other", 1)
	for name, left := range map[string]map[string]string{
		"different":    {"p": iamTargetedTestPolicy, "q": other},
		"another name": {"r": iamTargetedTestPolicy},
	} {
		for _, atomic := range []bool{false, true} {
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				api, store := newUserToRename(t, atomic)
				for policyName, document := range left {
					doc, err := api.GetPolicyDocument(&document)
					require.NoError(t, err)
					require.NoError(t, store.PutUserInlinePolicy(ctx, "alicia", policyName, doc))
				}
				_, iamErr := api.ExecuteAction(ctx, renameAlice, false, "")
				require.NotNil(t, iamErr)
				require.Equal(t, iam.ErrCodeEntityAlreadyExistsException, iamErr.Code)
				names, err := store.ListUserInlinePolicies(ctx, "alice")
				require.NoError(t, err)
				require.ElementsMatch(t, []string{"p", "q"}, names)
			})
		}
	}
}
