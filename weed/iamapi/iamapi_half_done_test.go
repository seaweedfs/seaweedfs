package iamapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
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

func (s *contextStore) UpdateGroup(ctx context.Context, group *iam_pb.Group) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.fail("UpdateGroup"); err != nil {
		return err
	}
	return s.MemoryStore.UpdateGroup(ctx, group)
}

// iamApiServerWithUserPolicy has the user alice with the inline policy p, in the group devs.
func iamApiServerWithUserPolicy(t *testing.T) (*IamApiServer, *contextStore) {
	t.Helper()
	srv, cm, _ := iamApiServerWithCredentialManager()
	srv.s3ApiConfig = &IamS3ApiConfigure{option: &IamServerOption{}, credentialManager: cm}
	store := &contextStore{halfDeleteStore{MemoryStore: cm.Store.(*memory.MemoryStore)}}
	cm.Store = store
	ctx := context.Background()
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice"}}))
	require.Equal(t, http.StatusOK, postIamAction(ctx, srv, "PutUserPolicy", "PolicyName", "p", "PolicyDocument", targetedTestPolicy))
	alice, err := store.GetUser(ctx, "alice")
	require.NoError(t, err)
	require.NotEmpty(t, alice.Actions)
	return srv, store
}

func postIamAction(ctx context.Context, srv *IamApiServer, action string, params ...string) int {
	form := url.Values{"Action": {action}, "UserName": {"alice"}}
	for i := 0; i < len(params); i += 2 {
		form.Set(params[i], params[i+1])
	}
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode())).WithContext(ctx)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	srv.DoActions(rr, req)
	return rr.Code
}

// usersWithPolicies returns the inline policies of each user, and of each name that has some
// without being a user. A user that has the actions of a policy still has to have the policy.
func (s *contextStore) usersWithPolicies(t *testing.T) map[string][]string {
	t.Helper()
	users := make(map[string][]string)
	for _, name := range []string{"alice", "alicia"} {
		policies, err := s.ListUserInlinePolicies(context.Background(), name)
		require.NoError(t, err)
		user, err := s.GetUser(context.Background(), name)
		if err != nil {
			require.ErrorIs(t, err, credential.ErrUserNotFound)
			if len(policies) > 0 {
				users["no "+name] = policies
			}
			continue
		}
		users[name] = append([]string{}, policies...)
		if len(policies) == 0 {
			require.Empty(t, user.Actions, "%s has actions without the policy they are from", name)
		}
	}
	return users
}

// A change is completed when the client does not wait for the response.
func TestIamApiChangesOutliveTheClient(t *testing.T) {
	gone, cancel := context.WithCancel(context.Background())
	cancel()

	t.Run("DeleteUserPolicy", func(t *testing.T) {
		srv, store := iamApiServerWithUserPolicy(t)
		require.Equal(t, http.StatusOK, postIamAction(gone, srv, "DeleteUserPolicy", "PolicyName", "p"))
		require.Equal(t, map[string][]string{"alice": {}}, store.usersWithPolicies(t))
	})
	t.Run("UpdateUser", func(t *testing.T) {
		srv, store := iamApiServerWithUserPolicy(t)
		require.Equal(t, http.StatusOK, postIamAction(gone, srv, "UpdateUser", "NewUserName", "alicia"))
		require.Equal(t, map[string][]string{"alicia": {"p"}}, store.usersWithPolicies(t))
		devs, err := store.GetGroup(context.Background(), "devs")
		require.NoError(t, err)
		require.Equal(t, []string{"alicia"}, devs.Members)
	})
	t.Run("DeleteUser", func(t *testing.T) {
		srv, store := iamApiServerWithUserPolicy(t)
		require.Equal(t, http.StatusOK, postIamAction(gone, srv, "DeleteUser"))
		require.Empty(t, store.usersWithPolicies(t))
		devs, err := store.GetGroup(context.Background(), "devs")
		require.NoError(t, err)
		require.Empty(t, devs.Members)
	})
}
