package s3api

// Targeted-write regression tests: single-identity IAM actions must write and
// propagate only the identity they changed, not every identity via
// SaveConfiguration. See https://github.com/seaweedfs/seaweedfs/issues/11865.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/credential/postgres"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingStore wraps a memory store and counts the write methods the
// dispatcher used, so a test can assert the single-identity path was taken and
// SaveConfiguration was not. It embeds the concrete store (rather than the
// CredentialStore interface) so optional interfaces like InlinePolicyStore and
// UserRenamer stay visible through the wrapper.
type recordingStore struct {
	*memory.MemoryStore
	saves            int
	createAccessKeys int
	deleteAccessKeys int
	updateUsers      int
	deleteUsers      int
	updateGroups     int
}

func (r *recordingStore) SaveConfiguration(ctx context.Context, config *iam_pb.S3ApiConfiguration) error {
	r.saves++
	return r.MemoryStore.SaveConfiguration(ctx, config)
}

func (r *recordingStore) CreateAccessKey(ctx context.Context, username string, cred *iam_pb.Credential) error {
	r.createAccessKeys++
	return r.MemoryStore.CreateAccessKey(ctx, username, cred)
}

func (r *recordingStore) DeleteAccessKey(ctx context.Context, username string, accessKey string) error {
	r.deleteAccessKeys++
	return r.MemoryStore.DeleteAccessKey(ctx, username, accessKey)
}

func (r *recordingStore) UpdateUser(ctx context.Context, username string, identity *iam_pb.Identity) error {
	r.updateUsers++
	return r.MemoryStore.UpdateUser(ctx, username, identity)
}

func (r *recordingStore) DeleteUser(ctx context.Context, username string) error {
	r.deleteUsers++
	return r.MemoryStore.DeleteUser(ctx, username)
}

func (r *recordingStore) UpdateGroup(ctx context.Context, group *iam_pb.Group) error {
	r.updateGroups++
	return r.MemoryStore.UpdateGroup(ctx, group)
}

// newTargetedWriteTestApi seeds cfg into the store and wraps the store in a
// recordingStore. The initial sync save happens before the recorder is
// installed so it does not count.
func newTargetedWriteTestApi(t *testing.T, cfg *iam_pb.S3ApiConfiguration) (*EmbeddedIamApiForTest, *recordingStore) {
	t.Helper()
	api := NewEmbeddedIamApiForTest()
	api.mockConfig = cfg
	// Trigger the one-time mockConfig -> store seed through a read action.
	_, iamErr := api.ExecuteAction(context.Background(), url.Values{"Action": {"ListUsers"}}, false, "")
	require.Nil(t, iamErr)
	rec := &recordingStore{MemoryStore: api.credentialManager.Store.(*memory.MemoryStore)}
	api.credentialManager.Store = rec
	return api, rec
}

func executeAction(t *testing.T, api *EmbeddedIamApiForTest, vals url.Values) {
	t.Helper()
	_, iamErr := api.ExecuteAction(context.Background(), vals, false, "")
	require.Nil(t, iamErr)
}

func TestEmbeddedIamCreateAccessKeyTargeted(t *testing.T) {
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}, {Name: "bob"}},
	})
	ctx := context.Background()

	resp, iamErr := api.ExecuteAction(ctx, url.Values{
		"Action":   {"CreateAccessKey"},
		"UserName": {"alice"},
	}, false, "")
	require.Nil(t, iamErr)
	require.Equal(t, 0, rec.saves, "CreateAccessKey must not SaveConfiguration")
	require.Equal(t, 1, rec.updateUsers)

	out := resp.(*iamCreateAccessKeyResponse)
	ident, err := api.credentialManager.GetUser(ctx, "alice")
	require.NoError(t, err)
	require.Len(t, ident.Credentials, 1)
	assert.Equal(t, *out.CreateAccessKeyResult.AccessKey.AccessKeyId, ident.Credentials[0].AccessKey)

	// The new key resolves in the store.
	byKey, err := api.credentialManager.GetUserByAccessKey(ctx, *out.CreateAccessKeyResult.AccessKey.AccessKeyId)
	require.NoError(t, err)
	assert.Equal(t, "alice", byKey.Name)
}

func TestEmbeddedIamDeleteAccessKeyTargeted(t *testing.T) {
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{
			Name:        "alice",
			Credentials: []*iam_pb.Credential{{AccessKey: "AKIATESTFAKEKEY00001", SecretKey: "testsecretfake"}},
		}},
	})
	ctx := context.Background()

	executeAction(t, api, url.Values{
		"Action":      {"DeleteAccessKey"},
		"UserName":    {"alice"},
		"AccessKeyId": {"AKIATESTFAKEKEY00001"},
	})
	require.Equal(t, 0, rec.saves, "DeleteAccessKey must not SaveConfiguration")
	require.Equal(t, 1, rec.deleteAccessKeys)

	ident, err := api.credentialManager.GetUser(ctx, "alice")
	require.NoError(t, err)
	assert.Empty(t, ident.Credentials)
	_, err = api.credentialManager.GetUserByAccessKey(ctx, "AKIATESTFAKEKEY00001")
	require.ErrorIs(t, err, credential.ErrAccessKeyNotFound)
}

func TestEmbeddedIamUpdateAccessKeyTargeted(t *testing.T) {
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{
			Name: "alice",
			Credentials: []*iam_pb.Credential{
				{AccessKey: "AKIATESTFAKEKEY00001", SecretKey: "testsecretfake", Status: iamAccessKeyStatusActive},
			},
		}},
	})
	ctx := context.Background()

	executeAction(t, api, url.Values{
		"Action":      {"UpdateAccessKey"},
		"UserName":    {"alice"},
		"AccessKeyId": {"AKIATESTFAKEKEY00001"},
		"Status":      {iamAccessKeyStatusInactive},
	})
	require.Equal(t, 0, rec.saves, "UpdateAccessKey must not SaveConfiguration")
	require.Equal(t, 1, rec.updateUsers)

	ident, err := api.credentialManager.GetUser(ctx, "alice")
	require.NoError(t, err)
	require.Len(t, ident.Credentials, 1)
	assert.Equal(t, iamAccessKeyStatusInactive, ident.Credentials[0].Status)
}

const iamTargetedTestPolicy = `{
	"Version": "2012-10-17",
	"Statement": [{"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::bench/*"]}]
}`

func TestEmbeddedIamPutUserPolicyTargeted(t *testing.T) {
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}, {Name: "bob"}},
	})
	ctx := context.Background()

	executeAction(t, api, url.Values{
		"Action":         {"PutUserPolicy"},
		"UserName":       {"alice"},
		"PolicyName":     {"read-bench"},
		"PolicyDocument": {iamTargetedTestPolicy},
	})
	require.Equal(t, 0, rec.saves, "PutUserPolicy must not SaveConfiguration")
	require.Equal(t, 1, rec.updateUsers)

	ident, err := api.credentialManager.GetUser(ctx, "alice")
	require.NoError(t, err)
	assert.NotEmpty(t, ident.Actions, "identity Actions must be recomputed and persisted")

	doc, err := api.credentialManager.GetUserInlinePolicy(ctx, "alice", "read-bench")
	require.NoError(t, err)
	require.NotNil(t, doc)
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

// A policy delete that failed half way is completed by the same request, and does not
// leave the user the actions of the policy.
func TestEmbeddedIamDeleteUserPolicyAgainAfterAFailure(t *testing.T) {
	for _, write := range []string{"UpdateUser", "DeleteUserInlinePolicy"} {
		t.Run(write, func(t *testing.T) {
			ctx := context.Background()
			api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{Name: "alice"}}})
			store := &halfDeleteStore{MemoryStore: rec.MemoryStore}
			api.credentialManager.Store = store
			_, iamErr := api.ExecuteAction(ctx, url.Values{
				"Action": {"PutUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"p"},
				"PolicyDocument": {`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:Get*","Resource":"arn:aws:s3:::b/*"}]}`},
			}, false, "")
			require.Nil(t, iamErr)

			store.failing = write
			del := url.Values{"Action": {"DeleteUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"p"}}
			_, iamErr = api.ExecuteAction(ctx, del, false, "")
			require.NotNil(t, iamErr)
			require.Equal(t, iam.ErrCodeServiceFailureException, iamErr.Code)

			_, iamErr = api.ExecuteAction(ctx, del, false, "")
			require.Nil(t, iamErr)
			alice, err := store.GetUser(ctx, "alice")
			require.NoError(t, err)
			require.Empty(t, alice.Actions)
			names, err := store.ListUserInlinePolicies(ctx, "alice")
			require.NoError(t, err)
			require.Empty(t, names)
		})
	}
}

// When only the last write of a policy delete failed, the policy is gone, and the same
// request still brings the other S3 servers up to date.
func TestEmbeddedIamDeleteUserPolicyAgainReachesTheOtherServers(t *testing.T) {
	ctx := context.Background()
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{Name: "alice"}}})
	store := &halfDeleteStore{MemoryStore: rec.MemoryStore}
	api.credentialManager.Store = store
	executeAction(t, api, url.Values{
		"Action": {"PutUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"p"}, "PolicyDocument": {iamTargetedTestPolicy},
	})
	store.failing = "UpdateUser after it"
	del := url.Values{"Action": {"DeleteUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"p"}}
	_, iamErr := api.ExecuteAction(ctx, del, false, "")
	require.NotNil(t, iamErr)
	require.Equal(t, iam.ErrCodeServiceFailureException, iamErr.Code)

	store.updates = 0
	_, iamErr = api.ExecuteAction(ctx, del, false, "")
	require.NotNil(t, iamErr)
	require.Equal(t, iam.ErrCodeNoSuchEntityException, iamErr.Code)
	require.Equal(t, 1, store.updates)
}

// A user with s3:* on every bucket has the Admin action. If a put of a narrower policy
// fails half way, the user may do no more than before, and the same request completes it.
func TestEmbeddedIamNarrowerUserPolicyAgainAfterAFailure(t *testing.T) {
	for _, cidr := range []string{"", "10.99.99.0/24"} {
		for _, write := range []string{"UpdateUser", "PutUserInlinePolicy", "UpdateUser after it"} {
			t.Run(write+" "+cidr, func(t *testing.T) {
				ctx := context.Background()
				s3iam := newTestS3ApiServerWithMemoryIAM(t, []*iam_pb.Identity{{Name: "alice"}, {Name: "bob"}}).iam
				store := &halfDeleteStore{MemoryStore: s3iam.credentialManager.Store.(*memory.MemoryStore)}
				s3iam.credentialManager.Store = store
				api := NewEmbeddedIamApi(s3iam.credentialManager, s3iam, false)
				put := func(document string) *iamError {
					_, iamErr := api.ExecuteAction(ctx, url.Values{
						"Action": {"PutUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"p"}, "PolicyDocument": {document},
					}, false, "")
					require.NoError(t, s3iam.LoadS3ApiConfigurationFromCredentialManager())
					return iamErr
				}
				writes := func() bool {
					return s3iam.VerifyActionPermission(putObjectRequest(), s3iam.lookupByIdentityName("alice"), s3_constants.ACTION_WRITE, "mybucket", "file.txt") == s3err.ErrNone
				}
				administers := func() bool {
					return s3iam.AuthorizeIamAction(iamPostRequest(""), s3iam.lookupByIdentityName("alice"), "CreateAccessKey", "bob") == s3err.ErrNone
				}
				wide := everyBucketPolicy("arn:aws:s3:::*", cidr)
				require.Nil(t, put(wide))
				require.Equal(t, cidr == "", writes())
				require.False(t, administers())

				store.failing = write
				narrower := strings.ReplaceAll(wide, "s3:*", "s3:GetObject")
				require.NotNil(t, put(narrower))
				require.False(t, administers())
				// until the new policy is stored, the old one holds
				require.Equal(t, cidr == "" && write != "UpdateUser after it", writes())

				require.Nil(t, put(narrower))
				require.False(t, administers())
				require.False(t, writes())
				alice, err := store.GetUser(ctx, "alice")
				require.NoError(t, err)
				require.Equal(t, []string{"Read"}, alice.Actions)
			})
		}
	}
}

// A policy that the store does not keep is refused, and the user keeps its actions.
func TestEmbeddedIamRefusedUserPolicyKeepsActions(t *testing.T) {
	config := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{Name: "alice", Actions: []string{"Admin"}}}}
	api := NewEmbeddedIamApi(&credential.CredentialManager{Store: actionsOnlyStore{}}, nil, false)
	_, iamErr := api.PutUserPolicy(config, url.Values{
		"UserName": {"alice"}, "PolicyName": {"p"},
		"PolicyDocument": {strings.ReplaceAll(everyBucketPolicy("arn:aws:s3:::*", "10.99.99.0/24"), "s3:*", "s3:GetObject")},
	}, func() error {
		t.Error("a refused policy changes no user")
		return nil
	})
	require.NotNil(t, iamErr)
	require.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)
	require.Equal(t, []string{"Admin"}, config.Identities[0].Actions)
}

// revokingStore revokes an access key of alice, as another server can, once a request
// that has loaded the configuration reads her policies.
type revokingStore struct {
	*memory.MemoryStore
	accessKey string
}

func (s *revokingStore) ListUserInlinePolicies(ctx context.Context, userName string) ([]string, error) {
	if accessKey := s.accessKey; accessKey != "" {
		s.accessKey = ""
		if err := s.MemoryStore.DeleteAccessKey(ctx, "alice", accessKey); err != nil {
			return nil, err
		}
	}
	return s.MemoryStore.ListUserInlinePolicies(ctx, userName)
}

// The delete of a policy that is not there writes the user as it is stored by then, not
// as the request has loaded it, and this server reloads it too.
func TestEmbeddedIamDeleteOfAMissingPolicyBringsNoKeyBack(t *testing.T) {
	ctx := context.Background()
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{
		Name: "alice", Credentials: []*iam_pb.Credential{{AccessKey: "AKIATESTFAKEKEY00001", SecretKey: "secret"}},
	}}})
	store := &revokingStore{MemoryStore: rec.MemoryStore, accessKey: "AKIATESTFAKEKEY00001"}
	api.credentialManager.Store = store
	reloads := 0
	api.reloadConfigurationFunc = func() error { reloads++; return nil }

	_, iamErr := api.ExecuteAction(ctx, url.Values{"Action": {"DeleteUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"p"}}, false, "")
	require.NotNil(t, iamErr)
	require.Equal(t, iam.ErrCodeNoSuchEntityException, iamErr.Code)
	alice, err := store.GetUser(ctx, "alice")
	require.NoError(t, err)
	require.Empty(t, alice.Credentials)
	require.Equal(t, 1, reloads)
}

// A repeated delete finds nothing, and still reloads a server that missed the first one.
func TestEmbeddedIamRepeatedDeleteReloads(t *testing.T) {
	api, _ := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}}, Groups: []*iam_pb.Group{{Name: "staff"}},
	})
	reloads := 0
	api.reloadConfigurationFunc = func() error { reloads++; return nil }
	for i, vals := range []url.Values{
		{"Action": {"DeleteAccessKey"}, "UserName": {"alice"}, "AccessKeyId": {"AKIATESTFAKEKEY00001"}},
		{"Action": {"DeleteGroupPolicy"}, "GroupName": {"staff"}, "PolicyName": {"p"}},
	} {
		_, iamErr := api.ExecuteAction(context.Background(), vals, false, "")
		require.NotNil(t, iamErr)
		require.Equal(t, iam.ErrCodeNoSuchEntityException, iamErr.Code)
		require.Equal(t, i+1, reloads, vals.Get("Action"))
	}
}

func TestEmbeddedIamDeleteUserPolicyTargeted(t *testing.T) {
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}},
	})
	ctx := context.Background()

	executeAction(t, api, url.Values{
		"Action":         {"PutUserPolicy"},
		"UserName":       {"alice"},
		"PolicyName":     {"read-bench"},
		"PolicyDocument": {iamTargetedTestPolicy},
	})
	require.Equal(t, 1, rec.updateUsers)

	executeAction(t, api, url.Values{
		"Action":     {"DeleteUserPolicy"},
		"UserName":   {"alice"},
		"PolicyName": {"read-bench"},
	})
	require.Equal(t, 0, rec.saves, "DeleteUserPolicy must not SaveConfiguration")
	require.Equal(t, 3, rec.updateUsers)

	policies, err := api.credentialManager.ListUserInlinePolicies(ctx, "alice")
	require.NoError(t, err)
	assert.Empty(t, policies)
	ident, err := api.credentialManager.GetUser(ctx, "alice")
	require.NoError(t, err)
	assert.Empty(t, ident.Actions)
}

func TestEmbeddedIamSetUserStatusTargeted(t *testing.T) {
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}},
	})
	ctx := context.Background()

	executeAction(t, api, url.Values{
		"Action":   {"SetUserStatus"},
		"UserName": {"alice"},
		"Status":   {iamAccessKeyStatusInactive},
	})
	require.Equal(t, 0, rec.saves, "SetUserStatus must not SaveConfiguration")
	require.Equal(t, 1, rec.updateUsers)

	ident, err := api.credentialManager.GetUser(ctx, "alice")
	require.NoError(t, err)
	assert.True(t, ident.Disabled)
}

func TestEmbeddedIamUpdateUserRenameTargeted(t *testing.T) {
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}, {Name: "bob"}},
		Groups: []*iam_pb.Group{
			{Name: "devs", Members: []string{"alice", "bob"}},
			{Name: "ops", Members: []string{"bob"}},
		},
	})
	ctx := context.Background()
	// Groups in the seed config must also be created in the store directly:
	// the memory store only surfaces groups written via CreateGroup.
	require.NoError(t, api.credentialManager.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice", "bob"}}))
	require.NoError(t, api.credentialManager.CreateGroup(ctx, &iam_pb.Group{Name: "ops", Members: []string{"bob"}}))
	require.NoError(t, api.credentialManager.PutUserInlinePolicy(ctx, "alice", "p1", mustParseIamTargetedTestPolicy(t)))

	executeAction(t, api, url.Values{
		"Action":      {"UpdateUser"},
		"UserName":    {"alice"},
		"NewUserName": {"alice-renamed"},
	})
	require.Equal(t, 0, rec.saves, "UpdateUser rename must not SaveConfiguration")

	_, err := api.credentialManager.GetUser(ctx, "alice")
	require.ErrorIs(t, err, credential.ErrUserNotFound)
	_, err = api.credentialManager.GetUser(ctx, "alice-renamed")
	require.NoError(t, err)

	// Group membership and inline policies follow the rename.
	g, err := api.credentialManager.GetGroup(ctx, "devs")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"alice-renamed", "bob"}, g.Members)
	g, err = api.credentialManager.GetGroup(ctx, "ops")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"bob"}, g.Members)

	policies, err := api.credentialManager.ListUserInlinePolicies(ctx, "alice-renamed")
	require.NoError(t, err)
	assert.Equal(t, []string{"p1"}, policies)
	policies, err = api.credentialManager.ListUserInlinePolicies(ctx, "alice")
	require.NoError(t, err)
	assert.Empty(t, policies)
}

func TestEmbeddedIamDeleteUserTargeted(t *testing.T) {
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}, {Name: "bob"}},
		Groups:     []*iam_pb.Group{{Name: "devs", Members: []string{"alice", "bob"}}},
	})
	ctx := context.Background()
	require.NoError(t, api.credentialManager.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice", "bob"}}))

	executeAction(t, api, url.Values{
		"Action":   {"DeleteUser"},
		"UserName": {"alice"},
	})
	require.Equal(t, 0, rec.saves, "DeleteUser must not SaveConfiguration")
	require.Equal(t, 1, rec.deleteUsers)
	require.Equal(t, 1, rec.updateGroups)

	_, err := api.credentialManager.GetUser(ctx, "alice")
	require.ErrorIs(t, err, credential.ErrUserNotFound)
	g, err := api.credentialManager.GetGroup(ctx, "devs")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"bob"}, g.Members)
	_, err = api.credentialManager.GetUser(ctx, "bob")
	require.NoError(t, err, "other identities must be untouched")
}

// The admin UI and the shell do not list a service account with its parent.
func TestEmbeddedIamDeleteUserRefusedWithServiceAccounts(t *testing.T) {
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		{Name: "alice"}, {Name: "bob", ServiceAccountIds: []string{"sa:bob:gone"}},
	}})
	ctx := context.Background()
	require.NoError(t, api.credentialManager.CreateServiceAccount(ctx, &iam_pb.ServiceAccount{Id: "sa:alice:1", ParentUser: "alice"}))

	_, iamErr := api.ExecuteAction(ctx, url.Values{"Action": {"DeleteUser"}, "UserName": {"alice"}}, false, "")
	require.NotNil(t, iamErr)
	require.Equal(t, iam.ErrCodeDeleteConflictException, iamErr.Code)
	require.Equal(t, 0, rec.deleteUsers)

	executeAction(t, api, url.Values{"Action": {"DeleteUser"}, "UserName": {"bob"}})
}

func TestEmbeddedIamDeleteUserFinishesAnEarlierDelete(t *testing.T) {
	api, _ := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{})
	ctx := context.Background()
	require.NoError(t, api.credentialManager.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice", "bob"}}))

	executeAction(t, api, url.Values{"Action": {"DeleteUser"}, "UserName": {"alice"}})
	g, err := api.credentialManager.GetGroup(ctx, "devs")
	require.NoError(t, err)
	require.Equal(t, []string{"bob"}, g.Members)

	_, iamErr := api.ExecuteAction(ctx, url.Values{"Action": {"DeleteUser"}, "UserName": {"alice"}}, false, "")
	require.NotNil(t, iamErr, "nothing is left")
	require.Equal(t, iam.ErrCodeNoSuchEntityException, iamErr.Code)
}

func TestEmbeddedIamRenamedUserInheritsNothing(t *testing.T) {
	api, _ := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{Name: "alice"}}})
	ctx := context.Background()
	cm := api.credentialManager
	require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice"}}))
	require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "ops", Members: []string{"carol"}}))
	require.NoError(t, cm.CreateServiceAccount(ctx, &iam_pb.ServiceAccount{Id: "sa:carol:1", ParentUser: "carol"}))

	executeAction(t, api, url.Values{"Action": {"UpdateUser"}, "UserName": {"alice"}, "NewUserName": {"carol"}})

	for group, members := range map[string][]string{"devs": {"carol"}, "ops": {}} {
		g, err := cm.GetGroup(ctx, group)
		require.NoError(t, err)
		assert.ElementsMatch(t, members, g.Members, group)
	}
	_, err := cm.GetServiceAccount(ctx, "sa:carol:1")
	require.ErrorIs(t, err, credential.ErrServiceAccountNotFound)
}

// TestEmbeddedIamTargetedSkipPersist: skipPersist must suppress the targeted
// write exactly like it suppresses the full save.
// busyStore has another server create a user each time the configuration is loaded.
type busyStore struct {
	*recordingStore
	created []string
}

func (s *busyStore) LoadConfiguration(ctx context.Context) (*iam_pb.S3ApiConfiguration, error) {
	config, err := s.recordingStore.LoadConfiguration(ctx)
	name := fmt.Sprintf("user%d", len(s.created))
	s.created = append(s.created, name)
	return config, errors.Join(err, s.CreateUser(ctx, &iam_pb.Identity{Name: name}))
}

// Changing a group or a user's tags writes that record alone, and leaves alone
// what another server wrote since the configuration was loaded.
func TestEmbeddedIamGroupAndTagChangesTargeted(t *testing.T) {
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}, {Name: "bob"}},
	})
	ctx := context.Background()
	require.NoError(t, rec.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"bob"}, PolicyNames: []string{"old"}}))
	require.NoError(t, rec.PutPolicy(ctx, "read", policy_engine.PolicyDocument{Version: "2012-10-17"}))
	store := &busyStore{recordingStore: rec}
	api.credentialManager.Store = store

	for _, vals := range []url.Values{
		{"Action": {"AddUserToGroup"}, "GroupName": {"devs"}, "UserName": {"alice"}},
		{"Action": {"RemoveUserFromGroup"}, "GroupName": {"devs"}, "UserName": {"bob"}},
		{"Action": {"AttachGroupPolicy"}, "GroupName": {"devs"}, "PolicyArn": {"arn:aws:iam::aws:policy/read"}},
		{"Action": {"DetachGroupPolicy"}, "GroupName": {"devs"}, "PolicyArn": {"arn:aws:iam::aws:policy/old"}},
		{"Action": {"UpdateGroup"}, "GroupName": {"devs"}, "Disabled": {"true"}},
		{"Action": {"TagUser"}, "UserName": {"alice"}, "Tags.member.1.Key": {"team"}, "Tags.member.1.Value": {"a"}},
		{"Action": {"TagUser"}, "UserName": {"alice"}, "Tags.member.1.Key": {"env"}, "Tags.member.1.Value": {"b"}},
		{"Action": {"UntagUser"}, "UserName": {"alice"}, "TagKeys.member.1": {"env"}},
	} {
		executeAction(t, api, vals)
	}

	assert.Equal(t, 0, rec.saves, "no action may SaveConfiguration")
	assert.Equal(t, 5, rec.updateGroups)
	assert.Equal(t, 3, rec.updateUsers)
	group, err := store.GetGroup(ctx, "devs")
	require.NoError(t, err)
	assert.Equal(t, []string{"alice"}, group.Members)
	assert.Equal(t, []string{"read"}, group.PolicyNames)
	assert.True(t, group.Disabled)
	alice, err := store.GetUser(ctx, "alice")
	require.NoError(t, err)
	require.Len(t, alice.Tags, 1)
	assert.Equal(t, "team", alice.Tags[0].Key)
	for _, name := range store.created {
		_, err := store.GetUser(ctx, name)
		assert.NoError(t, err, "%s, created by another server", name)
	}
}

func TestEmbeddedIamTargetedSkipPersist(t *testing.T) {
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}},
	})
	ctx := context.Background()

	for _, vals := range []url.Values{
		{"Action": {"CreateAccessKey"}, "UserName": {"alice"}},
		{"Action": {"SetUserStatus"}, "UserName": {"alice"}, "Status": {iamAccessKeyStatusInactive}},
		{"Action": {"PutUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"p"}, "PolicyDocument": {iamTargetedTestPolicy}},
	} {
		_, iamErr := api.ExecuteAction(ctx, vals, true /*skipPersist*/, "")
		require.Nil(t, iamErr, "action %v", vals.Get("Action"))
	}
	assert.Equal(t, 0, rec.saves)
	assert.Equal(t, 0, rec.createAccessKeys)
	assert.Equal(t, 0, rec.updateUsers)

	ident, err := api.credentialManager.GetUser(ctx, "alice")
	require.NoError(t, err)
	assert.Empty(t, ident.Credentials)
	assert.False(t, ident.Disabled)
}

// The server reads a static user from its configuration alone. A change that is stored for such a
// user has no effect, so it is refused.
func TestEmbeddedIamRefusesToChangeStaticUsers(t *testing.T) {
	api := NewEmbeddedIamApiForTest()
	ctx := context.Background()
	api.credentialManager.SetStaticIdentities([]*iam_pb.Identity{{Name: "static", Credentials: []*iam_pb.Credential{{AccessKey: "AKSTATIC", SecretKey: "secret"}}}})
	rec := &recordingStore{MemoryStore: api.credentialManager.Store.(*memory.MemoryStore)}
	api.credentialManager.Store = rec
	require.NoError(t, api.credentialManager.CreateGroup(ctx, &iam_pb.Group{Name: "ops"}))
	require.NoError(t, api.credentialManager.PutPolicy(ctx, "p", mustParseIamTargetedTestPolicy(t)))
	// from before these were refused
	require.NoError(t, api.credentialManager.PutUserInlinePolicy(ctx, "static", "old", mustParseIamTargetedTestPolicy(t)))

	for _, vals := range []url.Values{
		{"Action": {"CreateAccessKey"}},
		{"Action": {"UpdateAccessKey"}, "AccessKeyId": {"AKSTATIC"}, "Status": {iamAccessKeyStatusInactive}},
		{"Action": {"DeleteAccessKey"}, "AccessKeyId": {"AKSTATIC"}},
		{"Action": {"SetUserStatus"}, "Status": {iamAccessKeyStatusInactive}},
		{"Action": {"PutUserPolicy"}, "PolicyName": {"p"}, "PolicyDocument": {iamTargetedTestPolicy}},
		{"Action": {"AttachUserPolicy"}, "PolicyArn": {iamPolicyArn("p")}},
		{"Action": {"TagUser"}, "Tags.member.1.Key": {"team"}, "Tags.member.1.Value": {"a"}},
		{"Action": {"UntagUser"}, "TagKeys.member.1": {"team"}},
		{"Action": {"DeleteUser"}},
		{"Action": {"CreateServiceAccount"}, "ParentUser": {"static"}},
	} {
		if vals.Get("ParentUser") == "" {
			vals.Set("UserName", "static")
		}
		_, iamErr := api.ExecuteAction(ctx, vals, false, "")
		require.NotNil(t, iamErr, vals.Get("Action"))
		assert.Equal(t, iam.ErrCodeUnmodifiableEntityException, iamErr.Code, vals.Get("Action"))
	}
	assert.Zero(t, rec.saves)
	accounts, err := rec.ListServiceAccounts(ctx)
	require.NoError(t, err)
	assert.Empty(t, accounts)

	// A group applies to a static user, and what was stored for one can go.
	executeAction(t, api, url.Values{"Action": {"AddUserToGroup"}, "GroupName": {"ops"}, "UserName": {"static"}})
	executeAction(t, api, url.Values{"Action": {"DeleteUserPolicy"}, "UserName": {"static"}, "PolicyName": {"old"}})
	names, err := rec.ListUserInlinePolicies(ctx, "static")
	require.NoError(t, err)
	assert.Empty(t, names)
}

func mustParseIamTargetedTestPolicy(t *testing.T) (doc policy_engine.PolicyDocument) {
	t.Helper()
	require.NoError(t, json.Unmarshal([]byte(iamTargetedTestPolicy), &doc))
	return doc
}

// groupStore refuses the writes it is told to, and keeps what another gateway
// has each time it is told of a group: the members and the inline policies.
type groupStore struct {
	*memory.MemoryStore
	refusePolicy, refuseDelete, refusePolicyDelete bool
	cancelOnPolicy                                 context.CancelFunc
	told                                           []string
}

func (s *groupStore) tell(group *iam_pb.Group) {
	names, _ := s.ListGroupInlinePolicies(context.Background(), group.Name)
	s.told = append(s.told, fmt.Sprintf("%s %v %v", group.Name, group.Members, names))
}

func (s *groupStore) CreateGroup(ctx context.Context, group *iam_pb.Group) error {
	defer s.tell(group)
	return s.MemoryStore.CreateGroup(ctx, group)
}

func (s *groupStore) UpdateGroup(ctx context.Context, group *iam_pb.Group) error {
	defer s.tell(group)
	return s.MemoryStore.UpdateGroup(ctx, group)
}

func (s *groupStore) DeleteGroup(ctx context.Context, groupName string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.refuseDelete {
		return errors.New("delete refused")
	}
	s.told = append(s.told, "no "+groupName)
	return s.MemoryStore.DeleteGroup(ctx, groupName)
}

func (s *groupStore) PutGroupInlinePolicy(ctx context.Context, groupName, policyName string, doc policy_engine.PolicyDocument) error {
	if s.cancelOnPolicy != nil {
		s.cancelOnPolicy()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.refusePolicy {
		return errors.New("write refused")
	}
	return s.MemoryStore.PutGroupInlinePolicy(ctx, groupName, policyName, doc)
}

func (s *groupStore) DeleteGroupInlinePolicy(ctx context.Context, groupName, policyName string) error {
	if s.refusePolicyDelete {
		return errors.New("delete refused")
	}
	return s.MemoryStore.DeleteGroupInlinePolicy(ctx, groupName, policyName)
}

// groups returns what the store has of the groups devs and eng: their inline
// policies, also when the group itself is gone.
func (s *groupStore) groups(t *testing.T) map[string][]string {
	t.Helper()
	groups := make(map[string][]string)
	for _, name := range []string{"devs", "eng"} {
		policies, err := s.ListGroupInlinePolicies(context.Background(), name)
		require.NoError(t, err)
		if _, err := s.GetGroup(context.Background(), name); err == nil || len(policies) > 0 {
			groups[name] = policies
		}
	}
	return groups
}

// newGroupWithInlinePolicy holds the group devs, with the member alice and the
// inline policy guard.
func newGroupWithInlinePolicy(t *testing.T) (*EmbeddedIamApiForTest, *groupStore) {
	t.Helper()
	api := NewEmbeddedIamApiForTest()
	api.mockConfig = nil
	store := &groupStore{MemoryStore: api.credentialManager.Store.(*memory.MemoryStore)}
	api.credentialManager.Store = store
	ctx := context.Background()
	require.NoError(t, store.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice"}}))
	require.NoError(t, store.PutGroupInlinePolicy(ctx, "devs", "guard", policy_engine.PolicyDocument{Version: "2012-10-17"}))
	store.told = nil
	return api, store
}

func TestEmbeddedIamGroupRenameCarriesInlinePolicies(t *testing.T) {
	api, store := newGroupWithInlinePolicy(t)

	executeAction(t, api, url.Values{"Action": {"UpdateGroup"}, "GroupName": {"devs"}, "NewGroupName": {"eng"}})

	assert.Equal(t, map[string][]string{"eng": {"guard"}}, store.groups(t))
	group, err := store.GetGroup(context.Background(), "eng")
	require.NoError(t, err)
	assert.Equal(t, []string{"alice"}, group.Members)
	// Another gateway knows the policies of eng when it learns its members, and only then forgets devs.
	assert.Equal(t, []string{"eng [] []", "eng [alice] [guard]", "no devs"}, store.told)
}

func TestEmbeddedIamGroupRenameFailureKeepsOldGroup(t *testing.T) {
	rename := url.Values{"Action": {"UpdateGroup"}, "GroupName": {"devs"}, "NewGroupName": {"eng"}}

	api, store := newGroupWithInlinePolicy(t)
	store.refusePolicy = true
	_, iamErr := api.ExecuteAction(context.Background(), rename, false, "")
	require.NotNil(t, iamErr)
	assert.Equal(t, map[string][]string{"devs": {"guard"}}, store.groups(t))

	// With both groups complete, their members may do what they could before.
	api, store = newGroupWithInlinePolicy(t)
	store.refuseDelete = true
	_, iamErr = api.ExecuteAction(context.Background(), rename, false, "")
	require.NotNil(t, iamErr)
	assert.Equal(t, map[string][]string{"devs": {"guard"}, "eng": {"guard"}}, store.groups(t))

	// A request that is gone is still completed.
	api, store = newGroupWithInlinePolicy(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store.cancelOnPolicy = cancel
	_, iamErr = api.ExecuteAction(ctx, rename, false, "")
	require.Nil(t, iamErr)
	assert.Equal(t, map[string][]string{"eng": {"guard"}}, store.groups(t))
}

func TestEmbeddedIamGroupNameIsReusedWithoutItsOldPolicies(t *testing.T) {
	api, store := newGroupWithInlinePolicy(t)
	store.refusePolicyDelete = true
	executeAction(t, api, url.Values{"Action": {"UpdateGroup"}, "GroupName": {"devs"}, "NewGroupName": {"eng"}})
	require.Equal(t, map[string][]string{"devs": {"guard"}, "eng": {"guard"}}, store.groups(t))

	create := url.Values{"Action": {"CreateGroup"}, "GroupName": {"devs"}}
	_, iamErr := api.ExecuteAction(context.Background(), create, false, "")
	require.NotNil(t, iamErr, "the new group would have the policy of the old one")
	_, err := store.GetGroup(context.Background(), "devs")
	require.ErrorIs(t, err, credential.ErrGroupNotFound)

	store.refusePolicyDelete = false
	executeAction(t, api, create)
	assert.Equal(t, map[string][]string{"devs": {}, "eng": {"guard"}}, store.groups(t))

	// A rename does not add to what is left under the new name either.
	api, store = newGroupWithInlinePolicy(t)
	require.NoError(t, store.PutGroupInlinePolicy(context.Background(), "eng", "old", policy_engine.PolicyDocument{Version: "2012-10-17"}))
	executeAction(t, api, url.Values{"Action": {"UpdateGroup"}, "GroupName": {"devs"}, "NewGroupName": {"eng"}})
	assert.Equal(t, map[string][]string{"eng": {"guard"}}, store.groups(t))
}

func TestEmbeddedIamGroupNameTakenByAnotherServer(t *testing.T) {
	for _, form := range []url.Values{
		{"Action": {"CreateGroup"}, "GroupName": {"eng"}},
		{"Action": {"UpdateGroup"}, "GroupName": {"devs"}, "NewGroupName": {"eng"}},
	} {
		api, store := newGroupWithInlinePolicy(t)
		load := api.getS3ApiConfigurationFunc
		api.getS3ApiConfigurationFunc = func(s3cfg *iam_pb.S3ApiConfiguration) error {
			defer func() { // the other server creates eng right after this one has read the groups
				assert.NoError(t, store.CreateGroup(context.Background(), &iam_pb.Group{Name: "eng"}))
				assert.NoError(t, store.PutGroupInlinePolicy(context.Background(), "eng", "live", policy_engine.PolicyDocument{Version: "2012-10-17"}))
			}()
			return load(s3cfg)
		}

		_, iamErr := api.ExecuteAction(context.Background(), form, false, "")
		if assert.NotNil(t, iamErr, form) {
			assert.Equal(t, iam.ErrCodeEntityAlreadyExistsException, iamErr.Code)
		}
		assert.Equal(t, map[string][]string{"devs": {"guard"}, "eng": {"live"}}, store.groups(t), form)
	}
}

func TestEmbeddedIamDeleteGroupWithInlinePolicy(t *testing.T) {
	api, store := newGroupWithInlinePolicy(t)
	require.NoError(t, store.UpdateGroup(context.Background(), &iam_pb.Group{Name: "devs"}))

	_, iamErr := api.ExecuteAction(context.Background(), url.Values{"Action": {"DeleteGroup"}, "GroupName": {"devs"}}, false, "")
	require.NotNil(t, iamErr)
	assert.Equal(t, "DeleteConflict", iamErr.Code)
	assert.Equal(t, map[string][]string{"devs": {"guard"}}, store.groups(t))

	executeAction(t, api, url.Values{"Action": {"DeleteGroupPolicy"}, "GroupName": {"devs"}, "PolicyName": {"guard"}})
	executeAction(t, api, url.Values{"Action": {"DeleteGroup"}, "GroupName": {"devs"}})
	assert.Empty(t, store.groups(t))
}

// takingStore creates the user alicia, as another server would, before the write with that name.
type takingStore struct {
	*memory.MemoryStore
	before       string
	reuseOldName bool
}

func (s *takingStore) take(ctx context.Context, write string) {
	if s.before == write {
		s.before = ""
		_ = s.MemoryStore.CreateUser(ctx, &iam_pb.Identity{Name: "alicia"})
	}
}

func (s *takingStore) PutUserInlinePolicy(ctx context.Context, userName, policyName string, document policy_engine.PolicyDocument) error {
	s.take(ctx, "PutUserInlinePolicy")
	return s.MemoryStore.PutUserInlinePolicy(ctx, userName, policyName, document)
}

func (s *takingStore) UpdateUser(ctx context.Context, username string, identity *iam_pb.Identity) error {
	s.take(ctx, "UpdateUser")
	if err := s.MemoryStore.UpdateUser(ctx, username, identity); err != nil {
		return err
	}
	if s.reuseOldName && username != identity.Name {
		return s.MemoryStore.CreateUser(ctx, &iam_pb.Identity{Name: username})
	}
	return nil
}

// A new user who gets the old name right after the rename does not undo it.
func TestEmbeddedIamRenameThatFreesTheNameForAnotherUser(t *testing.T) {
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		{Name: "alice", Credentials: []*iam_pb.Credential{{AccessKey: "AKIAALICE", SecretKey: "secret"}}},
	}})
	ctx := context.Background()
	store := &takingStore{MemoryStore: rec.MemoryStore, reuseOldName: true}
	require.NoError(t, store.PutUserInlinePolicy(ctx, "alice", "p", policy_engine.PolicyDocument{Version: "2012-10-17"}))
	api.credentialManager.Store = credential.NewPropagatingCredentialStore(store, nil, nil)
	executeAction(t, api, url.Values{"Action": {"UpdateUser"}, "UserName": {"alice"}, "NewUserName": {"alicia"}})
	for name, want := range map[string]int{"alice": 0, "alicia": 1} {
		policyNames, err := store.ListUserInlinePolicies(ctx, name)
		require.NoError(t, err)
		require.Len(t, policyNames, want, name)
	}
}

func TestEmbeddedIamRenameToANameThatIsTakenMeanwhile(t *testing.T) {
	for _, write := range []string{"PutUserInlinePolicy", "UpdateUser"} {
		t.Run(write, func(t *testing.T) {
			api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
				{Name: "alice", Credentials: []*iam_pb.Credential{{AccessKey: "AKIAALICE", SecretKey: "secret"}}},
			}})
			ctx := context.Background()
			store := &takingStore{MemoryStore: rec.MemoryStore}
			require.NoError(t, store.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice"}}))
			require.NoError(t, store.PutUserInlinePolicy(ctx, "alice", "p", policy_engine.PolicyDocument{Version: "2012-10-17"}))
			store.before = write
			api.credentialManager.Store = credential.NewPropagatingCredentialStore(store, nil, nil)

			_, iamErr := api.ExecuteAction(ctx, url.Values{"Action": {"UpdateUser"}, "UserName": {"alice"}, "NewUserName": {"alicia"}}, false, "")
			require.NotNil(t, iamErr)
			require.Equal(t, iam.ErrCodeEntityAlreadyExistsException, iamErr.Code)
			for _, name := range []string{"alice", "alicia"} {
				_, err := store.GetUser(ctx, name)
				require.NoError(t, err)
			}
			policyNames, err := store.ListUserInlinePolicies(ctx, "alice")
			require.NoError(t, err)
			require.Equal(t, []string{"p"}, policyNames)
			g, err := store.GetGroup(ctx, "devs")
			require.NoError(t, err)
			require.Equal(t, []string{"alice"}, g.Members)
		})
	}
}

// takenNameStore has no RenameUser, as filer_etc. Another server gives the new name to somebody
// while the policies are copied, or right before the user is written.
type takenNameStore struct {
	credential.CredentialStore
	credential.InlinePolicyStore
	whenCopied  bool
	otherServer func()
}

func (s *takenNameStore) PutUserInlinePolicy(ctx context.Context, userName, policyName string, doc policy_engine.PolicyDocument) error {
	if s.whenCopied {
		s.otherServer()
	}
	return s.InlinePolicyStore.PutUserInlinePolicy(ctx, userName, policyName, doc)
}

func (s *takenNameStore) UpdateUser(ctx context.Context, userName string, identity *iam_pb.Identity) error {
	if s.whenCopied {
		return s.CredentialStore.UpdateUser(ctx, userName, identity)
	}
	s.otherServer()
	return credential.ErrUserAlreadyExists
}

func TestEmbeddedIamRefusedRenameLeavesNoPolicies(t *testing.T) {
	for _, whenCopied := range []bool{false, true} {
		t.Run(fmt.Sprintf("whenCopied=%v", whenCopied), func(t *testing.T) {
			ctx := context.Background()
			api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{Name: "alice"}}})
			var doc policy_engine.PolicyDocument
			require.NoError(t, json.Unmarshal([]byte(iamTargetedTestPolicy), &doc))
			store := rec.MemoryStore
			require.NoError(t, store.PutUserInlinePolicy(ctx, "alice", "p", doc))
			api.credentialManager.Store = &takenNameStore{CredentialStore: store, InlinePolicyStore: store, whenCopied: whenCopied, otherServer: func() {
				require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: "bob"}))
				require.NoError(t, store.PutUserInlinePolicy(ctx, "bob", "ofBob", doc))
				// Not copied by the rename, although alice has the same.
				for _, user := range []string{"alice", "bob"} {
					require.NoError(t, store.PutUserInlinePolicy(ctx, user, "ofBoth", doc))
				}
			}}

			_, iamErr := api.ExecuteAction(ctx, url.Values{"Action": {"UpdateUser"}, "UserName": {"alice"}, "NewUserName": {"bob"}}, false, "")
			require.NotNil(t, iamErr)
			require.Equal(t, iam.ErrCodeEntityAlreadyExistsException, iamErr.Code)
			for user, want := range map[string][]string{"alice": {"p", "ofBoth"}, "bob": {"ofBob", "ofBoth"}} {
				names, err := store.ListUserInlinePolicies(ctx, user)
				require.NoError(t, err)
				require.ElementsMatch(t, want, names, user)
			}
		})
	}
}

// The server wraps its store to tell the other servers about changes.
func TestEmbeddedIamRenameInPostgresTakesInlinePoliciesAlong(t *testing.T) {
	db := store_test.NewPostgresTestDatabase(t)
	config := viper.New()
	for key, value := range map[string]any{
		"hostname": db.Hostname, "port": db.Port, "username": db.User, "password": db.Password,
		"database": db.Database, "schema": db.Schema, "sslmode": db.SSLMode,
	} {
		config.Set(key, value)
	}
	store := &postgres.PostgresStore{}
	require.NoError(t, store.Initialize(config, ""))
	t.Cleanup(store.Shutdown)
	ctx := context.Background()
	require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: "alice", Credentials: []*iam_pb.Credential{{AccessKey: "AKIAALICE", SecretKey: "secret"}}}))
	require.NoError(t, store.PutUserInlinePolicy(ctx, "alice", "p", policy_engine.PolicyDocument{Version: "2012-10-17"}))

	api, _ := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{})
	api.credentialManager.Store = credential.NewPropagatingCredentialStore(store, nil, nil)
	executeAction(t, api, url.Values{"Action": {"UpdateUser"}, "UserName": {"alice"}, "NewUserName": {"alicia"}})

	_, err := store.GetUser(ctx, "alice")
	require.ErrorIs(t, err, credential.ErrUserNotFound)
	renamed, err := store.GetUser(ctx, "alicia")
	require.NoError(t, err)
	require.Len(t, renamed.Credentials, 1)
	policyNames, err := store.ListUserInlinePolicies(ctx, "alicia")
	require.NoError(t, err)
	require.Equal(t, []string{"p"}, policyNames)
}

// reusedNameStore renames a user in one step, and another server gives the old name to somebody
// right after.
type reusedNameStore struct {
	*memory.MemoryStore
}

func (s *reusedNameStore) RenameUser(ctx context.Context, oldName, newName string) error {
	if err := s.MemoryStore.RenameUser(ctx, oldName, newName); err != nil {
		return err
	}
	return s.MemoryStore.CreateUser(ctx, &iam_pb.Identity{Name: oldName})
}

func TestEmbeddedIamRenameWhoseOldNameIsReused(t *testing.T) {
	ctx := context.Background()
	api, rec := newTargetedWriteTestApi(t, &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{Name: "alice"}}})
	require.NoError(t, rec.MemoryStore.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice"}}))
	api.credentialManager.Store = &reusedNameStore{MemoryStore: rec.MemoryStore}

	executeAction(t, api, url.Values{"Action": {"UpdateUser"}, "UserName": {"alice"}, "NewUserName": {"bob"}})
	devs, err := rec.MemoryStore.GetGroup(ctx, "devs")
	require.NoError(t, err)
	assert.Equal(t, []string{"bob"}, devs.Members)
}
