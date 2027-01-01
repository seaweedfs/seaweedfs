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

// A user keeps its inline policies until it has its new name, and with that name if a later
// write fails.
func TestIamApiRenameThatFailsKeepsUserPolicies(t *testing.T) {
	for _, tc := range []struct {
		write string
		left  map[string][]string
		again int
	}{
		{"PutUserInlinePolicy", map[string][]string{"alice": {"p"}}, http.StatusOK},
		{"UpdateUser", map[string][]string{"alice": {"p"}}, http.StatusOK},
		{"UpdateGroup", map[string][]string{"alicia": {"p"}}, http.StatusNotFound},
		{"DeleteUserInlinePolicy", map[string][]string{"alicia": {"p"}, "no alice": {"p"}}, http.StatusNotFound},
	} {
		t.Run(tc.write, func(t *testing.T) {
			srv, store := iamApiServerWithUserPolicy(t)
			store.failing = tc.write
			require.Equal(t, http.StatusInternalServerError, postIamAction(context.Background(), srv, "UpdateUser", "NewUserName", "alicia"))
			require.Equal(t, tc.left, store.usersWithPolicies(t))

			require.Equal(t, tc.again, postIamAction(context.Background(), srv, "UpdateUser", "NewUserName", "alicia"))
			if tc.again == http.StatusOK {
				require.Equal(t, map[string][]string{"alicia": {"p"}}, store.usersWithPolicies(t))
			}
		})
	}
}

// Policies that an earlier rename of the same user has left under the new name are no obstacle,
// those of anybody else are.
func TestIamApiRenameToANameWithPolicies(t *testing.T) {
	for document, code := range map[string]int{
		targetedTestPolicy: http.StatusOK,
		strings.Replace(targetedTestPolicy, "bench", "other", 1): http.StatusConflict,
	} {
		srv, store := iamApiServerWithUserPolicy(t)
		doc, err := GetPolicyDocument(&document)
		require.NoError(t, err)
		require.NoError(t, store.PutUserInlinePolicy(context.Background(), "alicia", "p", doc))
		require.Equal(t, code, postIamAction(context.Background(), srv, "UpdateUser", "NewUserName", "alicia"))
	}
}

// A user whose delete fails half way is not left with the actions of a policy that is gone.
func TestIamApiDeleteUserThatFailsLeavesNoActions(t *testing.T) {
	for _, write := range []string{"UpdateUser", "DeleteUserInlinePolicy", "DeleteUser"} {
		t.Run(write, func(t *testing.T) {
			srv, store := iamApiServerWithUserPolicy(t)
			store.failing = write
			require.Equal(t, http.StatusInternalServerError, postIamAction(context.Background(), srv, "DeleteUser"))
			require.Contains(t, store.usersWithPolicies(t), "alice")
			require.Equal(t, http.StatusOK, postIamAction(context.Background(), srv, "DeleteUser"))
			require.Empty(t, store.usersWithPolicies(t))
		})
	}
}

// unlockedWriter fails the test if a response is written with policyLock held.
type unlockedWriter struct {
	*httptest.ResponseRecorder
	t *testing.T
}

func (w *unlockedWriter) check() {
	if !policyLock.TryLock() {
		w.t.Error("policyLock is held while the response is written")
		return
	}
	policyLock.Unlock()
}

func (w *unlockedWriter) WriteHeader(status int) {
	w.check()
	w.ResponseRecorder.WriteHeader(status)
}

func (w *unlockedWriter) Write(b []byte) (int, error) {
	w.check()
	return w.ResponseRecorder.Write(b)
}

func (w *unlockedWriter) Flush() {
	w.check()
	w.ResponseRecorder.Flush()
}

func TestIamApiResponseIsWrittenWithoutTheLock(t *testing.T) {
	srv, _ := iamApiServerWithUserPolicy(t)
	for action, want := range map[string]struct {
		code int
		body string
	}{
		"ListUsers":       {http.StatusOK, "<UserName>alice</UserName>"},
		"UpdateAccessKey": {http.StatusBadRequest, "<Code>InvalidInput</Code>"},
		"GetUserPolicy":   {http.StatusNotFound, "<Code>NoSuchEntity</Code>"},
		"NoSuchAction":    {http.StatusNotFound, "<Code>InvalidAction</Code>"},
	} {
		form := url.Values{"Action": {action}, "UserName": {"alice"}, "PolicyName": {"q"}}
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := &unlockedWriter{httptest.NewRecorder(), t}
		srv.DoActions(w, req)
		require.Equal(t, want.code, w.Code, action)
		require.Contains(t, w.Body.String(), want.body)
		require.NotEmpty(t, w.Result().Header.Get("Content-Length"))
	}
}
