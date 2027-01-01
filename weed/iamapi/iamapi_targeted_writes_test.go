package iamapi

// Targeted-write regression tests: single-identity IAM actions must write only
// the identity they changed through the credential manager, not every identity
// via PutS3ApiConfiguration/SaveConfiguration.
// See https://github.com/seaweedfs/seaweedfs/issues/11865.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// targetedRecordingStore wraps a memory store and counts the write methods
// the dispatcher used, so a test can assert the single-identity path was
// taken. It embeds the concrete store (rather than the CredentialStore
// interface) so optional interfaces like InlinePolicyStore stay visible
// through the wrapper.
type targetedRecordingStore struct {
	*memory.MemoryStore
	saves            int
	createAccessKeys int
	deleteAccessKeys int
	updateUsers      int
	deleteUsers      int
	updateGroups     int
}

func (r *targetedRecordingStore) SaveConfiguration(ctx context.Context, config *iam_pb.S3ApiConfiguration) error {
	r.saves++
	return r.MemoryStore.SaveConfiguration(ctx, config)
}

func (r *targetedRecordingStore) CreateAccessKey(ctx context.Context, username string, cred *iam_pb.Credential) error {
	r.createAccessKeys++
	return r.MemoryStore.CreateAccessKey(ctx, username, cred)
}

func (r *targetedRecordingStore) DeleteAccessKey(ctx context.Context, username string, accessKey string) error {
	r.deleteAccessKeys++
	return r.MemoryStore.DeleteAccessKey(ctx, username, accessKey)
}

func (r *targetedRecordingStore) UpdateUser(ctx context.Context, username string, identity *iam_pb.Identity) error {
	r.updateUsers++
	return r.MemoryStore.UpdateUser(ctx, username, identity)
}

func (r *targetedRecordingStore) DeleteUser(ctx context.Context, username string) error {
	r.deleteUsers++
	return r.MemoryStore.DeleteUser(ctx, username)
}

func (r *targetedRecordingStore) UpdateGroup(ctx context.Context, group *iam_pb.Group) error {
	r.updateGroups++
	return r.MemoryStore.UpdateGroup(ctx, group)
}

func targetedIamApiServer() (*IamApiServer, *credential.CredentialManager, *countingConfigSaver, *targetedRecordingStore) {
	srv, cm, counter := iamApiServerWithCredentialManager()
	rec := &targetedRecordingStore{MemoryStore: cm.Store.(*memory.MemoryStore)}
	cm.Store = rec
	return srv, cm, counter, rec
}

const targetedTestPolicy = `{
	"Version": "2012-10-17",
	"Statement": [{"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::bench/*"]}]
}`

func TestIamApiCreateAccessKeyTargeted(t *testing.T) {
	srv, cm, counter, rec := targetedIamApiServer()
	ctx := context.Background()
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "bob"}))

	req, _ := iam.New(session.New()).CreateAccessKeyRequest(&iam.CreateAccessKeyInput{UserName: aws.String("alice")})
	_ = req.Build()
	out := CreateAccessKeyResponse{}
	resp, err := executeRequestWith(srv, req.HTTPRequest, &out)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.Code)

	assert.Equal(t, 0, counter.putCalled, "CreateAccessKey must not PutS3ApiConfiguration")
	assert.Equal(t, 0, rec.saves)
	assert.Equal(t, 1, rec.updateUsers)

	ident, err := cm.GetUser(ctx, "alice")
	require.NoError(t, err)
	require.Len(t, ident.Credentials, 1)
	assert.Equal(t, *out.CreateAccessKeyResult.AccessKey.AccessKeyId, ident.Credentials[0].AccessKey)
}

// CreateAccessKey creates a user the store does not know, which gets nothing of an
// earlier user of that name.
func TestIamApiCreateAccessKeyCreatesAnUnknownUser(t *testing.T) {
	srv, cm, counter, rec := targetedIamApiServer()
	ctx := context.Background()
	require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"ghost"}}))

	req, _ := iam.New(session.New()).CreateAccessKeyRequest(&iam.CreateAccessKeyInput{UserName: aws.String("ghost")})
	_ = req.Build()
	out := CreateAccessKeyResponse{}
	resp, err := executeRequestWith(srv, req.HTTPRequest, &out)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.Code)

	assert.Equal(t, 0, counter.putCalled)
	assert.Equal(t, 0, rec.saves)
	ident, err := cm.GetUser(ctx, "ghost")
	require.NoError(t, err)
	assert.Len(t, ident.Credentials, 1)
	g, err := cm.GetGroup(ctx, "devs")
	require.NoError(t, err)
	assert.Empty(t, g.Members)
}

// The admin UI and the shell do not list a service account with its parent.
func TestIamApiDeleteUserRefusedWithServiceAccounts(t *testing.T) {
	srv, cm, _, rec := targetedIamApiServer()
	ctx := context.Background()
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	require.NoError(t, cm.CreateServiceAccount(ctx, &iam_pb.ServiceAccount{Id: "sa:alice:1", ParentUser: "alice"}))

	req, _ := iam.New(session.New()).DeleteUserRequest(&iam.DeleteUserInput{UserName: aws.String("alice")})
	_ = req.Build()
	resp, err := executeRequestWith(srv, req.HTTPRequest, nil)
	require.NoError(t, err)
	assert.Equal(t, http.StatusConflict, resp.Code)
	assert.Equal(t, 0, rec.deleteUsers)
	_, err = cm.GetUser(ctx, "alice")
	require.NoError(t, err)
}

func TestIamApiDeleteUserFinishesAnEarlierDelete(t *testing.T) {
	srv, cm, _, _ := targetedIamApiServer()
	ctx := context.Background()
	require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice", "bob"}}))

	for _, want := range []int{http.StatusOK, http.StatusNotFound} {
		req, _ := iam.New(session.New()).DeleteUserRequest(&iam.DeleteUserInput{UserName: aws.String("alice")})
		_ = req.Build()
		resp, err := executeRequestWith(srv, req.HTTPRequest, nil)
		require.NoError(t, err)
		require.Equal(t, want, resp.Code)
		g, err := cm.GetGroup(ctx, "devs")
		require.NoError(t, err)
		require.Equal(t, []string{"bob"}, g.Members)
	}
}

func TestIamApiRenamedUserInheritsNothing(t *testing.T) {
	srv, cm, _, _ := targetedIamApiServer()
	ctx := context.Background()
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice"}}))
	require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "ops", Members: []string{"carol"}}))
	require.NoError(t, cm.CreateServiceAccount(ctx, &iam_pb.ServiceAccount{Id: "sa:carol:1", ParentUser: "carol"}))

	req, _ := iam.New(session.New()).UpdateUserRequest(&iam.UpdateUserInput{UserName: aws.String("alice"), NewUserName: aws.String("carol")})
	_ = req.Build()
	out := UpdateUserResponse{}
	resp, err := executeRequestWith(srv, req.HTTPRequest, &out)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.Code, resp.Body)

	for group, members := range map[string][]string{"devs": {"carol"}, "ops": {}} {
		g, err := cm.GetGroup(ctx, group)
		require.NoError(t, err)
		assert.ElementsMatch(t, members, g.Members, group)
	}
	_, err = cm.GetServiceAccount(ctx, "sa:carol:1")
	require.ErrorIs(t, err, credential.ErrServiceAccountNotFound)
}

func TestIamApiDeleteAccessKeyTargeted(t *testing.T) {
	srv, cm, counter, rec := targetedIamApiServer()
	ctx := context.Background()
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{
		Name:        "alice",
		Credentials: []*iam_pb.Credential{{AccessKey: "AKIATESTFAKEKEY00001", SecretKey: "testsecretfake"}},
	}))

	req, _ := iam.New(session.New()).DeleteAccessKeyRequest(&iam.DeleteAccessKeyInput{
		UserName:    aws.String("alice"),
		AccessKeyId: aws.String("AKIATESTFAKEKEY00001"),
	})
	_ = req.Build()
	out := DeleteAccessKeyResponse{}
	resp, err := executeRequestWith(srv, req.HTTPRequest, &out)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.Code)

	assert.Equal(t, 0, counter.putCalled, "DeleteAccessKey must not PutS3ApiConfiguration")
	assert.Equal(t, 1, rec.deleteAccessKeys)

	ident, err := cm.GetUser(ctx, "alice")
	require.NoError(t, err)
	assert.Empty(t, ident.Credentials)

	// Whoever mistypes the key to revoke must not be told that it is gone.
	req, _ = iam.New(session.New()).DeleteAccessKeyRequest(&iam.DeleteAccessKeyInput{
		UserName:    aws.String("alice"),
		AccessKeyId: aws.String("AKIATESTFAKEKEY99999"),
	})
	_ = req.Build()
	resp, _ = executeRequestWith(srv, req.HTTPRequest, &out)
	require.Equal(t, http.StatusNotFound, resp.Code)
	require.Contains(t, resp.Body.String(), "<Code>NoSuchEntity</Code>")
	assert.Equal(t, 0, counter.putCalled)
}

func TestIamApiUpdateAccessKeyTargeted(t *testing.T) {
	srv, cm, counter, rec := targetedIamApiServer()
	ctx := context.Background()
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{
		Name:        "alice",
		Credentials: []*iam_pb.Credential{{AccessKey: "AKIATESTFAKEKEY00001", SecretKey: "testsecretfake", Status: "Active"}},
	}))

	req, _ := iam.New(session.New()).UpdateAccessKeyRequest(&iam.UpdateAccessKeyInput{
		UserName:    aws.String("alice"),
		AccessKeyId: aws.String("AKIATESTFAKEKEY00001"),
		Status:      aws.String(iam.StatusTypeInactive),
	})
	_ = req.Build()
	out := UpdateAccessKeyResponse{}
	resp, err := executeRequestWith(srv, req.HTTPRequest, &out)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.Code)

	assert.Equal(t, 0, counter.putCalled, "UpdateAccessKey must not PutS3ApiConfiguration")
	assert.Equal(t, 1, rec.updateUsers)

	ident, err := cm.GetUser(ctx, "alice")
	require.NoError(t, err)
	require.Len(t, ident.Credentials, 1)
	assert.Equal(t, iam.StatusTypeInactive, ident.Credentials[0].Status)
}

func TestIamApiPutUserPolicyTargeted(t *testing.T) {
	srv, cm, counter, rec := targetedIamApiServer()
	ctx := context.Background()
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "bob"}))

	req, _ := iam.New(session.New()).PutUserPolicyRequest(&iam.PutUserPolicyInput{
		UserName:       aws.String("alice"),
		PolicyName:     aws.String("read-bench"),
		PolicyDocument: aws.String(targetedTestPolicy),
	})
	_ = req.Build()
	out := PutUserPolicyResponse{}
	resp, err := executeRequestWith(srv, req.HTTPRequest, &out)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.Code)

	assert.Equal(t, 0, counter.putCalled, "PutUserPolicy must not PutS3ApiConfiguration")
	assert.Equal(t, 0, rec.saves)
	assert.Equal(t, 1, rec.updateUsers)

	ident, err := cm.GetUser(ctx, "alice")
	require.NoError(t, err)
	assert.NotEmpty(t, ident.Actions, "recomputed Actions must be persisted for the one identity")
}

// The S3 servers decide by the document, so it can have what no action stands for.
// The user gets no actions then, also not those that it had from the policy before.
func TestIamApiInlinePolicyKeepsTheDocument(t *testing.T) {
	for name, document := range map[string]string{
		"a denial":                  `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::*"},{"Effect":"Deny","Action":"s3:DeleteObject","Resource":"*"}]}`,
		"another service":           `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"*"}]}`,
		"an action without a grant": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:CreateBucket","Resource":"arn:aws:s3:::*"}]}`,
	} {
		for _, owner := range []string{"user", "group"} {
			t.Run(name+" "+owner, func(t *testing.T) {
				srv, cm, saver, _ := targetedIamApiServer()
				ctx := context.Background()
				require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
				require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "ops", Members: []string{"alice"}}))
				for i, put := range []string{targetedTestPolicy, document} {
					api := iam.New(session.New())
					req, _ := api.PutUserPolicyRequest(&iam.PutUserPolicyInput{UserName: aws.String("alice"), PolicyName: aws.String("p"), PolicyDocument: aws.String(put)})
					if owner == "group" {
						req, _ = api.PutGroupPolicyRequest(&iam.PutGroupPolicyInput{GroupName: aws.String("ops"), PolicyName: aws.String("p"), PolicyDocument: aws.String(put)})
					}
					_ = req.Build()
					resp, err := executeRequestWith(srv, req.HTTPRequest, nil)
					require.NoError(t, err)
					require.Equal(t, http.StatusOK, resp.Code, "%s", resp.Body)
					ident, err := cm.GetUser(ctx, "alice")
					require.NoError(t, err)
					assert.Equal(t, i == 0 && owner == "user", len(ident.Actions) > 0, "%v", ident.Actions)
				}

				kept := saver.policies.InlinePolicies["alice"]["p"]
				if owner == "group" {
					kept = saver.policies.GroupInlinePolicies["ops"]["p"]
				}
				text, err := json.Marshal(kept)
				require.NoError(t, err)
				assert.JSONEq(t, document, string(text))
			})
		}
	}
}

func TestIamApiDeleteUserPolicyTargeted(t *testing.T) {
	srv, cm, counter, rec := targetedIamApiServer()
	ctx := context.Background()
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))

	putReq, _ := iam.New(session.New()).PutUserPolicyRequest(&iam.PutUserPolicyInput{
		UserName:       aws.String("alice"),
		PolicyName:     aws.String("read-bench"),
		PolicyDocument: aws.String(targetedTestPolicy),
	})
	_ = putReq.Build()
	putOut := PutUserPolicyResponse{}
	resp, err := executeRequestWith(srv, putReq.HTTPRequest, &putOut)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.Code)

	delReq, _ := iam.New(session.New()).DeleteUserPolicyRequest(&iam.DeleteUserPolicyInput{
		UserName:   aws.String("alice"),
		PolicyName: aws.String("read-bench"),
	})
	_ = delReq.Build()
	delOut := DeleteUserPolicyResponse{}
	resp, err = executeRequestWith(srv, delReq.HTTPRequest, &delOut)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.Code)

	assert.Equal(t, 0, counter.putCalled, "DeleteUserPolicy must not PutS3ApiConfiguration")
	assert.Equal(t, 3, rec.updateUsers)

	policies := Policies{}
	require.NoError(t, srv.s3ApiConfig.GetPolicies(&policies))
	assert.Empty(t, policies.InlinePolicies["alice"])
}

// halfDeleteStore fails one of the two writes of a policy delete or a policy put, once.
type halfDeleteStore struct {
	*memory.MemoryStore
	failing string
	updates int // of a user, which bring the other S3 servers up to date
}

func (s *halfDeleteStore) fail(write string) error {
	if s.failing != write {
		return nil
	}
	s.failing = ""
	return errors.New(write + " failed")
}

func (s *halfDeleteStore) UpdateUser(ctx context.Context, username string, identity *iam_pb.Identity) error {
	if err := s.fail("UpdateUser"); err != nil {
		return err
	}
	s.updates++
	return s.MemoryStore.UpdateUser(ctx, username, identity)
}

func (s *halfDeleteStore) PutUserInlinePolicy(ctx context.Context, userName, policyName string, document policy_engine.PolicyDocument) error {
	if err := s.fail("PutUserInlinePolicy"); err != nil {
		return err
	}
	if s.failing == "UpdateUser after it" {
		s.failing = "UpdateUser"
	}
	return s.MemoryStore.PutUserInlinePolicy(ctx, userName, policyName, document)
}

func (s *halfDeleteStore) DeleteUserInlinePolicy(ctx context.Context, userName, policyName string) error {
	if err := s.fail("DeleteUserInlinePolicy"); err != nil {
		return err
	}
	if s.failing == "UpdateUser after it" {
		s.failing = "UpdateUser"
	}
	return s.MemoryStore.DeleteUserInlinePolicy(ctx, userName, policyName)
}

func (s *halfDeleteStore) DeleteGroupInlinePolicy(ctx context.Context, groupName, policyName string) error {
	if err := s.fail("DeleteGroupInlinePolicy"); err != nil {
		return err
	}
	return s.MemoryStore.DeleteGroupInlinePolicy(ctx, groupName, policyName)
}

// A policy delete that failed half way is completed by the same request, and does not
// leave anybody the actions of the policy.
func TestIamApiDeletePolicyAgainAfterAFailure(t *testing.T) {
	for _, tc := range []struct{ kind, name, write string }{
		{"User", "alice", "UpdateUser"},
		{"User", "alice", "DeleteUserInlinePolicy"},
		{"Group", "devs", "UpdateUser"},
		{"Group", "devs", "DeleteGroupInlinePolicy"},
	} {
		t.Run(tc.kind+"/"+tc.write, func(t *testing.T) {
			ctx := context.Background()
			srv, cm, _ := iamApiServerWithCredentialManager()
			srv.s3ApiConfig = &IamS3ApiConfigure{option: &IamServerOption{}, credentialManager: cm}
			store := &halfDeleteStore{MemoryStore: cm.Store.(*memory.MemoryStore)}
			cm.Store = store
			require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
			require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice"}}))
			post := func(action string) int {
				form := url.Values{"Action": {action + tc.kind + "Policy"}, tc.kind + "Name": {tc.name}, "PolicyName": {"p"}, "PolicyDocument": {targetedTestPolicy}}
				req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				rr := httptest.NewRecorder()
				srv.DoActions(rr, req)
				return rr.Code
			}
			actions := func() []string {
				alice, err := cm.GetUser(ctx, "alice")
				require.NoError(t, err)
				return alice.Actions
			}
			require.Equal(t, http.StatusOK, post("Put"))
			if tc.kind == "Group" {
				// as an earlier version stored the user
				require.NoError(t, cm.UpdateUser(ctx, "alice", &iam_pb.Identity{Name: "alice", Actions: []string{"Read:bench/*"}}))
			}
			require.NotEmpty(t, actions())

			store.failing = tc.write
			require.Equal(t, http.StatusInternalServerError, post("Delete"))
			require.Equal(t, http.StatusOK, post("Delete"))
			require.Empty(t, actions())
			require.Equal(t, http.StatusNotFound, post("Delete"))
		})
	}
}

// When only the last write of a policy delete failed, the policy is gone, and the same
// request still brings the other S3 servers up to date.
func TestIamApiDeleteUserPolicyAgainReachesTheOtherServers(t *testing.T) {
	ctx := context.Background()
	srv, cm, _ := iamApiServerWithCredentialManager()
	srv.s3ApiConfig = &IamS3ApiConfigure{option: &IamServerOption{}, credentialManager: cm}
	store := &halfDeleteStore{MemoryStore: cm.Store.(*memory.MemoryStore)}
	cm.Store = store
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	post := func(action string) int {
		form := url.Values{"Action": {action}, "UserName": {"alice"}, "PolicyName": {"p"}, "PolicyDocument": {targetedTestPolicy}}
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rr := httptest.NewRecorder()
		srv.DoActions(rr, req)
		return rr.Code
	}
	require.Equal(t, http.StatusOK, post("PutUserPolicy"))
	store.failing = "UpdateUser after it"
	require.Equal(t, http.StatusInternalServerError, post("DeleteUserPolicy"))

	store.updates = 0
	require.Equal(t, http.StatusNotFound, post("DeleteUserPolicy"))
	require.Equal(t, 1, store.updates)
}

// A user with s3:* on every bucket has the Admin action. If a put of a narrower policy
// fails half way, the user may do no more than before, and the same request completes it.
func TestIamApiNarrowerUserPolicyAgainAfterAFailure(t *testing.T) {
	const accessKey = "AKIATESTFAKEKEY00001"
	for _, write := range []string{"UpdateUser", "PutUserInlinePolicy", "UpdateUser after it"} {
		t.Run(write, func(t *testing.T) {
			ctx := context.Background()
			srv, cm, _ := iamApiServerWithCredentialManager()
			srv.s3ApiConfig = &IamS3ApiConfigure{option: &IamServerOption{}, credentialManager: cm}
			store := &halfDeleteStore{MemoryStore: cm.Store.(*memory.MemoryStore)}
			cm.Store = store
			require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice", Credentials: []*iam_pb.Credential{{AccessKey: accessKey, SecretKey: "secret"}}}))
			put := func(action string) int {
				document := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"` + action + `","Resource":"arn:aws:s3:::*"}]}`
				form := url.Values{"Action": {"PutUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"p"}, "PolicyDocument": {document}}
				req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				rr := httptest.NewRecorder()
				srv.DoActions(rr, req)
				require.NoError(t, srv.iam.LoadS3ApiConfigurationFromCredentialManager())
				return rr.Code
			}
			administers := func() bool {
				alice, _, found := srv.iam.LookupByAccessKey(accessKey)
				require.True(t, found)
				return srv.iam.AuthorizeIamAction(httptest.NewRequest(http.MethodPost, "/", nil), alice, "CreateAccessKey", "bob") == s3err.ErrNone
			}
			actions := func() []string {
				alice, err := cm.GetUser(ctx, "alice")
				require.NoError(t, err)
				return alice.Actions
			}
			require.Equal(t, http.StatusOK, put("s3:*"))
			require.Equal(t, []string{"Admin"}, actions())
			require.False(t, administers())

			store.failing = write
			require.Equal(t, http.StatusInternalServerError, put("s3:GetObject"))
			require.False(t, administers())
			require.Equal(t, http.StatusOK, put("s3:GetObject"))
			require.False(t, administers())
			require.Equal(t, []string{"Read"}, actions())
		})
	}
}

// revokingStore revokes an access key of alice, as another server can, once a request
// that has loaded the configuration reads the policies.
type revokingStore struct {
	*memory.MemoryStore
	accessKey string
}

func (s *revokingStore) LoadInlinePolicies(ctx context.Context) (map[string]map[string]policy_engine.PolicyDocument, error) {
	if accessKey := s.accessKey; accessKey != "" {
		s.accessKey = ""
		if err := s.MemoryStore.DeleteAccessKey(ctx, "alice", accessKey); err != nil {
			return nil, err
		}
	}
	return s.MemoryStore.LoadInlinePolicies(ctx)
}

// The delete of a policy that is not there writes the user as it is stored by then, not
// as the request has loaded it, and this server reloads it too.
func TestIamApiDeleteOfAMissingPolicyBringsNoKeyBack(t *testing.T) {
	ctx := context.Background()
	const accessKey = "AKIATESTFAKEKEY00001"
	srv, cm, _ := iamApiServerWithCredentialManager()
	srv.s3ApiConfig = &IamS3ApiConfigure{option: &IamServerOption{}, credentialManager: cm}
	store := &revokingStore{MemoryStore: cm.Store.(*memory.MemoryStore)}
	cm.Store = store
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice", Credentials: []*iam_pb.Credential{{AccessKey: accessKey, SecretKey: "secret"}}}))
	require.NoError(t, srv.iam.LoadS3ApiConfigurationFromCredentialManager())
	_, _, found := srv.iam.LookupByAccessKey(accessKey)
	require.True(t, found)

	store.accessKey = accessKey
	form := url.Values{"Action": {"DeleteUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"p"}}
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	srv.DoActions(rr, req)
	require.Equal(t, http.StatusNotFound, rr.Code, rr.Body.String())
	alice, err := store.GetUser(ctx, "alice")
	require.NoError(t, err)
	require.Empty(t, alice.Credentials)
	_, _, found = srv.iam.LookupByAccessKey(accessKey)
	require.False(t, found)
}

// A repeated delete finds nothing, and still reloads a server that missed the first one.
func TestIamApiRepeatedDeleteReloads(t *testing.T) {
	ctx := context.Background()
	const accessKey = "AKIATESTFAKEKEY00001"
	for _, form := range []url.Values{
		{"Action": {"DeleteAccessKey"}, "UserName": {"alice"}, "AccessKeyId": {accessKey}},
		{"Action": {"DeleteGroupPolicy"}, "GroupName": {"staff"}, "PolicyName": {"p"}},
	} {
		srv, cm, _ := iamApiServerWithCredentialManager()
		require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice", Credentials: []*iam_pb.Credential{{AccessKey: accessKey, SecretKey: "secret"}}}))
		require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "staff"}))
		require.NoError(t, srv.iam.LoadS3ApiConfigurationFromCredentialManager())
		require.NoError(t, cm.DeleteAccessKey(ctx, "alice", accessKey))
		_, _, found := srv.iam.LookupByAccessKey(accessKey)
		require.True(t, found)

		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rr := httptest.NewRecorder()
		srv.DoActions(rr, req)
		require.Equal(t, http.StatusNotFound, rr.Code, rr.Body.String())
		_, _, found = srv.iam.LookupByAccessKey(accessKey)
		require.False(t, found, form.Get("Action"))
	}
}

func TestIamApiUpdateUserRenameTargeted(t *testing.T) {
	srv, cm, counter, _ := targetedIamApiServer()
	ctx := context.Background()
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "bob"}))
	require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice", "bob"}}))

	req, _ := iam.New(session.New()).UpdateUserRequest(&iam.UpdateUserInput{
		UserName:    aws.String("alice"),
		NewUserName: aws.String("alice-renamed"),
	})
	_ = req.Build()
	out := UpdateUserResponse{}
	resp, err := executeRequestWith(srv, req.HTTPRequest, &out)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.Code)

	assert.Equal(t, 0, counter.putCalled, "UpdateUser rename must not PutS3ApiConfiguration")

	_, err = cm.GetUser(ctx, "alice")
	require.ErrorIs(t, err, credential.ErrUserNotFound)
	_, err = cm.GetUser(ctx, "alice-renamed")
	require.NoError(t, err)

	g, err := cm.GetGroup(ctx, "devs")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"alice-renamed", "bob"}, g.Members)
}

func TestIamApiUserRenameAgainAfterAFailure(t *testing.T) {
	ctx := context.Background()
	srv, cm, _ := iamApiServerWithCredentialManager()
	srv.s3ApiConfig = &IamS3ApiConfigure{option: &IamServerOption{}, credentialManager: cm}
	store := &halfDeleteStore{MemoryStore: cm.Store.(*memory.MemoryStore), failing: "UpdateUser"}
	cm.Store = store
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	var doc policy_engine.PolicyDocument
	require.NoError(t, json.Unmarshal([]byte(targetedTestPolicy), &doc))
	require.NoError(t, cm.PutUserInlinePolicy(ctx, "alice", "p", doc))

	for _, step := range []struct {
		code  int
		owner string
	}{{http.StatusInternalServerError, "alice"}, {http.StatusOK, "bob"}} {
		form := url.Values{"Action": {"UpdateUser"}, "UserName": {"alice"}, "NewUserName": {"bob"}}
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rr := httptest.NewRecorder()
		srv.DoActions(rr, req)
		require.Equal(t, step.code, rr.Code, rr.Body.String())
		names, err := cm.ListUserInlinePolicies(ctx, step.owner)
		require.NoError(t, err)
		require.Equal(t, []string{"p"}, names, step.owner)
	}
}

// takenNameStore refuses a rename because another server has just given the new name to somebody.
type takenNameStore struct {
	*memory.MemoryStore
	otherServer func()
}

func (s *takenNameStore) UpdateUser(context.Context, string, *iam_pb.Identity) error {
	s.otherServer()
	return credential.ErrUserAlreadyExists
}

func TestIamApiRefusedRenameLeavesThePoliciesOfOthers(t *testing.T) {
	ctx := context.Background()
	srv, cm, _ := iamApiServerWithCredentialManager()
	srv.s3ApiConfig = &IamS3ApiConfigure{option: &IamServerOption{}, credentialManager: cm}
	var doc, newer policy_engine.PolicyDocument
	require.NoError(t, json.Unmarshal([]byte(targetedTestPolicy), &doc))
	require.NoError(t, json.Unmarshal([]byte(strings.Replace(targetedTestPolicy, "GetObject", "PutObject", 1)), &newer))
	cm.Store = &takenNameStore{MemoryStore: cm.Store.(*memory.MemoryStore), otherServer: func() {
		require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "bob"}))
		require.NoError(t, cm.PutUserInlinePolicy(ctx, "bob", "ofBob", doc))
		require.NoError(t, cm.PutUserInlinePolicy(ctx, "alice", "added", doc))
		require.NoError(t, cm.PutUserInlinePolicy(ctx, "alice", "changed", newer))
	}}
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	for _, name := range []string{"kept", "changed"} {
		require.NoError(t, cm.PutUserInlinePolicy(ctx, "alice", name, doc))
	}

	form := url.Values{"Action": {"UpdateUser"}, "UserName": {"alice"}, "NewUserName": {"bob"}}
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	srv.DoActions(rr, req)
	require.Equal(t, http.StatusConflict, rr.Code, rr.Body.String())

	stored, err := cm.LoadAllInlinePolicies(ctx)
	require.NoError(t, err)
	assert.Equal(t, map[string]policy_engine.PolicyDocument{"kept": doc, "added": doc, "changed": newer}, stored["alice"])
	assert.Equal(t, map[string]policy_engine.PolicyDocument{"ofBob": doc}, stored["bob"])
}

func TestIamApiDeleteUserTargeted(t *testing.T) {
	srv, cm, counter, rec := targetedIamApiServer()
	ctx := context.Background()
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "bob"}))
	require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice", "bob"}}))

	req, _ := iam.New(session.New()).DeleteUserRequest(&iam.DeleteUserInput{UserName: aws.String("alice")})
	_ = req.Build()
	out := DeleteUserResponse{}
	resp, err := executeRequestWith(srv, req.HTTPRequest, &out)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.Code)

	assert.Equal(t, 0, counter.putCalled, "DeleteUser must not PutS3ApiConfiguration")
	assert.Equal(t, 1, rec.deleteUsers)
	assert.Equal(t, 1, rec.updateGroups)

	_, err = cm.GetUser(ctx, "alice")
	require.ErrorIs(t, err, credential.ErrUserNotFound)
	g, err := cm.GetGroup(ctx, "devs")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"bob"}, g.Members)
	_, err = cm.GetUser(ctx, "bob")
	require.NoError(t, err, "other identities must be untouched")
}

// busyStore has another server create a user each time the configuration is loaded.
type busyStore struct {
	*targetedRecordingStore
	created []string
}

func (s *busyStore) LoadConfiguration(ctx context.Context) (*iam_pb.S3ApiConfiguration, error) {
	config, err := s.targetedRecordingStore.LoadConfiguration(ctx)
	name := fmt.Sprintf("user%d", len(s.created))
	s.created = append(s.created, name)
	return config, errors.Join(err, s.CreateUser(ctx, &iam_pb.Identity{Name: name}))
}

// Changing a group writes that record alone, and leaves alone what another
// server wrote since the configuration was loaded.
func TestIamApiGroupChangesTargeted(t *testing.T) {
	srv, cm, counter, rec := targetedIamApiServer()
	ctx := context.Background()
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "bob"}))
	require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "old"}))
	counter.policies = Policies{Policies: map[string]policy_engine.PolicyDocument{"read": {}, "write": {}}}
	store := &busyStore{targetedRecordingStore: rec}
	cm.Store = store

	for _, vals := range []url.Values{
		{"Action": {"CreateGroup"}, "GroupName": {"devs"}},
		{"Action": {"DeleteGroup"}, "GroupName": {"old"}},
		{"Action": {"AddUserToGroup"}, "GroupName": {"devs"}, "UserName": {"alice"}},
		{"Action": {"AddUserToGroup"}, "GroupName": {"devs"}, "UserName": {"bob"}},
		{"Action": {"RemoveUserFromGroup"}, "GroupName": {"devs"}, "UserName": {"bob"}},
		{"Action": {"AttachGroupPolicy"}, "GroupName": {"devs"}, "PolicyArn": {"arn:aws:iam:::policy/read"}},
		{"Action": {"AttachGroupPolicy"}, "GroupName": {"devs"}, "PolicyArn": {"arn:aws:iam:::policy/write"}},
		{"Action": {"DetachGroupPolicy"}, "GroupName": {"devs"}, "PolicyArn": {"arn:aws:iam:::policy/write"}},
		{"Action": {"UpdateGroup"}, "GroupName": {"devs"}, "Disabled": {"true"}},
	} {
		req, err := http.NewRequest(http.MethodPost, "/", strings.NewReader(vals.Encode()))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rr := httptest.NewRecorder()
		srv.DoActions(rr, req)
		require.Equal(t, http.StatusOK, rr.Code, "%v: %s", vals, rr.Body)
	}

	assert.Equal(t, 0, counter.putCalled, "no action may PutS3ApiConfiguration")
	assert.Equal(t, 7, rec.updateGroups)
	names, err := store.ListGroups(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"devs"}, names)
	group, err := store.GetGroup(ctx, "devs")
	require.NoError(t, err)
	assert.Equal(t, []string{"alice"}, group.Members)
	assert.Equal(t, []string{"read"}, group.PolicyNames)
	assert.True(t, group.Disabled)
	for _, name := range store.created {
		_, err := store.GetUser(ctx, name)
		assert.NoError(t, err, "%s, created by another server", name)
	}
}

// foreignKeyGroupStore refuses an inline policy for a group it does not hold, as the postgres
// store's foreign key does, and a write for a request that is gone.
type foreignKeyGroupStore struct {
	*memory.MemoryStore
	refusePolicy   bool
	cancelOnPolicy context.CancelFunc
}

func (s *foreignKeyGroupStore) PutGroupInlinePolicy(ctx context.Context, groupName, policyName string, doc policy_engine.PolicyDocument) error {
	if s.cancelOnPolicy != nil {
		s.cancelOnPolicy()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.refusePolicy {
		return errors.New("write refused")
	}
	if _, err := s.GetGroup(ctx, groupName); err != nil {
		return err
	}
	return s.MemoryStore.PutGroupInlinePolicy(ctx, groupName, policyName, doc)
}

func (s *foreignKeyGroupStore) DeleteGroup(ctx context.Context, groupName string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.MemoryStore.DeleteGroup(ctx, groupName)
}

func renameGroupWithInlinePolicy(t *testing.T, refusePolicy, cancelRequest bool) (*httptest.ResponseRecorder, *credential.CredentialManager, *countingConfigSaver) {
	srv, cm, counter := iamApiServerWithCredentialManager()
	store := &foreignKeyGroupStore{MemoryStore: cm.Store.(*memory.MemoryStore)}
	cm.Store = store
	ctx := context.Background()
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice"}}))
	var doc policy_engine.PolicyDocument
	require.NoError(t, json.Unmarshal([]byte(targetedTestPolicy), &doc))
	require.NoError(t, cm.PutGroupInlinePolicy(ctx, "devs", "guard", doc))
	store.refusePolicy = refusePolicy

	req, _ := iam.New(session.New()).UpdateGroupRequest(&iam.UpdateGroupInput{
		GroupName:    aws.String("devs"),
		NewGroupName: aws.String("admins"),
	})
	_ = req.Build()
	if cancelRequest {
		reqCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		store.cancelOnPolicy = cancel
		req.HTTPRequest = req.HTTPRequest.WithContext(reqCtx)
	}
	out := UpdateGroupResponse{}
	resp, _ := executeRequestWith(srv, req.HTTPRequest, &out)
	return resp, cm, counter
}

func TestIamApiUpdateGroupRenameMovesInlinePolicies(t *testing.T) {
	for _, cancelRequest := range []bool{false, true} {
		resp, cm, counter := renameGroupWithInlinePolicy(t, false, cancelRequest)
		require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
		ctx := context.Background()

		assert.Equal(t, 0, counter.putCalled, "a group rename must not PutS3ApiConfiguration")
		g, err := cm.GetGroup(ctx, "admins")
		require.NoError(t, err)
		assert.Equal(t, []string{"alice"}, g.Members)
		_, err = cm.GetGroup(ctx, "devs")
		require.ErrorIs(t, err, credential.ErrGroupNotFound)
		names, err := cm.ListGroupInlinePolicies(ctx, "admins")
		require.NoError(t, err)
		assert.Equal(t, []string{"guard"}, names)
		names, err = cm.ListGroupInlinePolicies(ctx, "devs")
		require.NoError(t, err)
		assert.Empty(t, names)
	}
}

func TestIamApiUpdateGroupFailedRenameKeepsGroup(t *testing.T) {
	resp, cm, counter := renameGroupWithInlinePolicy(t, true, false)
	require.NotEqual(t, http.StatusOK, resp.Code)
	ctx := context.Background()

	assert.Equal(t, 0, counter.putCalled)
	g, err := cm.GetGroup(ctx, "devs")
	require.NoError(t, err)
	assert.Equal(t, []string{"alice"}, g.Members)
	names, err := cm.ListGroupInlinePolicies(ctx, "devs")
	require.NoError(t, err)
	assert.Equal(t, []string{"guard"}, names)
	_, err = cm.GetGroup(ctx, "admins")
	require.ErrorIs(t, err, credential.ErrGroupNotFound)
}

func TestIamApiCreateGroupDropsPoliciesLeftUnderItsName(t *testing.T) {
	srv, cm, counter := iamApiServerWithCredentialManager()
	ctx := context.Background()
	var doc policy_engine.PolicyDocument
	require.NoError(t, json.Unmarshal([]byte(targetedTestPolicy), &doc))
	require.NoError(t, cm.PutGroupInlinePolicy(ctx, "devs", "stale", doc))

	req, _ := iam.New(session.New()).CreateGroupRequest(&iam.CreateGroupInput{GroupName: aws.String("devs")})
	_ = req.Build()
	out := CreateGroupResponse{}
	resp, err := executeRequestWith(srv, req.HTTPRequest, &out)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())

	assert.Equal(t, 0, counter.putCalled, "CreateGroup must not PutS3ApiConfiguration")
	_, err = cm.GetGroup(ctx, "devs")
	require.NoError(t, err)
	names, err := cm.ListGroupInlinePolicies(ctx, "devs")
	require.NoError(t, err)
	assert.Empty(t, names, "a new group must not get the policies of an earlier one")
}

// The server reads a user of its configuration from there alone. A key that it "deleted" went on
// working, and a new one never did.
func TestIamApiRefusesToChangeStaticUsers(t *testing.T) {
	srv, cm, counter, _ := targetedIamApiServer()
	cm.SetStaticIdentities([]*iam_pb.Identity{{Name: "static", Credentials: []*iam_pb.Credential{{AccessKey: "AKSTATIC", SecretKey: "secret"}}}})
	for _, form := range []url.Values{
		{"Action": {"CreateAccessKey"}, "UserName": {"static"}},
		{"Action": {"CreateAccessKey"}}, // for the caller
		{"Action": {"DeleteAccessKey"}, "UserName": {"static"}, "AccessKeyId": {"AKSTATIC"}},
		{"Action": {"PutUserPolicy"}, "UserName": {"static"}, "PolicyName": {"p"}, "PolicyDocument": {targetedTestPolicy}},
	} {
		action := form.Get("Action")
		for _, target := range []string{"/", "/?Action=" + action} {
			if target != "/" {
				form.Del("Action")
			}
			req := httptest.NewRequest(http.MethodPost, target, strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req = req.WithContext(s3_constants.SetIdentityNameInContext(req.Context(), "static"))
			rr := httptest.NewRecorder()
			srv.DoActions(rr, req)
			assert.Equal(t, http.StatusBadRequest, rr.Code, "%s %s", target, action)
			assert.Contains(t, rr.Body.String(), iam.ErrCodeUnmodifiableEntityException)
		}
	}
	assert.Zero(t, counter.putCalled)
}

// A stored user with the name of a static one is never read, so the name is taken.
func TestIamApiRefusesToCreateAUserWithTheNameOfAStaticOne(t *testing.T) {
	srv, cm, _, _ := targetedIamApiServer()
	cm.SetStaticIdentities([]*iam_pb.Identity{{Name: "static"}})
	form := url.Values{"Action": {"CreateUser"}, "UserName": {"static"}}
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	srv.DoActions(rr, req)
	assert.Equal(t, http.StatusConflict, rr.Code)
	_, err := cm.GetUser(context.Background(), "static")
	assert.ErrorIs(t, err, credential.ErrUserNotFound)
}
