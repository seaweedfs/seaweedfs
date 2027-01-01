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
	deletesToFailure int    // of an inline policy, if not 0
	renamed          func() // called once a user has its new name
}

func (s *contextStore) DeleteUserInlinePolicy(ctx context.Context, userName, policyName string) error {
	if s.deletesToFailure > 0 {
		if s.deletesToFailure--; s.deletesToFailure == 0 {
			s.failing = "DeleteUserInlinePolicy"
		}
	}
	return s.halfDeleteStore.DeleteUserInlinePolicy(ctx, userName, policyName)
}

func (s *contextStore) UpdateUser(ctx context.Context, username string, identity *iam_pb.Identity) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.halfDeleteStore.UpdateUser(ctx, username, identity); err != nil {
		return err
	}
	if s.renamed != nil && identity.Name != username {
		s.renamed()
	}
	return nil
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
	store := &contextStore{halfDeleteStore: halfDeleteStore{MemoryStore: cm.Store.(*memory.MemoryStore)}}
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

// The old name can have a new user, from another gateway, before the rename removed its copies.
func TestIamApiRenameKeepsThePoliciesOfANewUser(t *testing.T) {
	ctx := context.Background()
	srv, store := iamApiServerWithUserPolicy(t)
	store.renamed = func() {
		document := targetedTestPolicy
		doc, err := GetPolicyDocument(&document)
		require.NoError(t, err)
		require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
		require.NoError(t, store.PutUserInlinePolicy(ctx, "alice", "q", doc))
	}
	require.Equal(t, http.StatusOK, postIamAction(ctx, srv, "UpdateUser", "NewUserName", "alicia"))
	require.Equal(t, map[string][]string{"alice": {"q"}, "alicia": {"p"}}, store.usersWithPolicies(t))
}

// A rename that failed, and then failed to remove all of its copies, can be repeated.
func TestIamApiRenameAgainAfterAPartialCleanup(t *testing.T) {
	ctx := context.Background()
	srv, store := iamApiServerWithUserPolicy(t)
	require.Equal(t, http.StatusOK, postIamAction(ctx, srv, "PutUserPolicy", "PolicyName", "q", "PolicyDocument", targetedTestPolicy))

	store.failing, store.deletesToFailure = "UpdateUser", 2
	require.Equal(t, http.StatusInternalServerError, postIamAction(ctx, srv, "UpdateUser", "NewUserName", "alicia"))
	left := store.usersWithPolicies(t)
	require.ElementsMatch(t, []string{"p", "q"}, left["alice"])
	require.Len(t, left["no alicia"], 1)

	require.Equal(t, http.StatusOK, postIamAction(ctx, srv, "UpdateUser", "NewUserName", "alicia"))
	left = store.usersWithPolicies(t)
	require.Len(t, left, 1)
	require.ElementsMatch(t, []string{"p", "q"}, left["alicia"])
}

// Policies under the new name that are not the user's own are not given to it.
func TestIamApiRenameToANameWithOtherPolicies(t *testing.T) {
	other := strings.Replace(targetedTestPolicy, "bench", "other", 1)
	for name, left := range map[string]map[string]string{
		"different":    {"p": targetedTestPolicy, "q": other},
		"another name": {"p": targetedTestPolicy, "r": targetedTestPolicy},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			srv, store := iamApiServerWithUserPolicy(t)
			require.Equal(t, http.StatusOK, postIamAction(ctx, srv, "PutUserPolicy", "PolicyName", "q", "PolicyDocument", targetedTestPolicy))
			for policyName, document := range left {
				doc, err := GetPolicyDocument(&document)
				require.NoError(t, err)
				require.NoError(t, store.PutUserInlinePolicy(ctx, "alicia", policyName, doc))
			}
			require.Equal(t, http.StatusOK, postIamAction(ctx, srv, "UpdateUser", "NewUserName", "alicia"))
			users := store.usersWithPolicies(t)
			require.Len(t, users, 1)
			require.ElementsMatch(t, []string{"p", "q"}, users["alicia"])
			document := targetedTestPolicy
			own, err := GetPolicyDocument(&document)
			require.NoError(t, err)
			stored, err := store.GetUserInlinePolicy(ctx, "alicia", "q")
			require.NoError(t, err)
			require.Equal(t, own, *stored)
		})
	}
}

// A user whose delete fails half way is not left with the actions of a policy that is gone.
func TestIamApiDeleteUserThatFailsLeavesNoActions(t *testing.T) {
	srv, store := iamApiServerWithUserPolicy(t)
	store.failing = "DeleteUser"
	require.Equal(t, http.StatusInternalServerError, postIamAction(context.Background(), srv, "DeleteUser"))
	require.Contains(t, store.usersWithPolicies(t), "alice")
	require.Equal(t, http.StatusOK, postIamAction(context.Background(), srv, "DeleteUser"))
	require.Empty(t, store.usersWithPolicies(t))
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
