package s3api

import (
	"context"
	"errors"
	"net/url"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// sharedStore is a store that another server changes as soon as a request has loaded it.
type sharedStore struct {
	*memory.MemoryStore
	changeByOther func()
}

func (s *sharedStore) LoadConfiguration(ctx context.Context) (*iam_pb.S3ApiConfiguration, error) {
	config, err := s.MemoryStore.LoadConfiguration(ctx)
	if err == nil {
		// as the other stores do
		config.ServiceAccounts, err = s.ListServiceAccounts(ctx)
	}
	if change := s.changeByOther; change != nil {
		s.changeByOther = nil
		change()
	}
	return config, err
}

// A change through one server leaves what another one stored since the request began: a new
// user, and a new key, member or policy of the same user and group.
func TestIamChangesKeepThoseOfAnotherServer(t *testing.T) {
	ctx := context.Background()
	const readAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::*"}]}`
	const arn = "arn:aws:iam:::policy/"
	account := &iam_pb.ServiceAccount{Id: "sa:alice:0123456789abcdef0123456789abcdef", ParentUser: "alice", Credential: &iam_pb.Credential{AccessKey: "sakey"}}
	user := func(t *testing.T, cm *credential.CredentialManager, name string) *iam_pb.Identity {
		t.Helper()
		ident, err := cm.GetUser(ctx, name)
		require.NoError(t, err)
		return ident
	}
	group := func(t *testing.T, cm *credential.CredentialManager) *iam_pb.Group {
		t.Helper()
		g, err := cm.GetGroup(ctx, "ops")
		require.NoError(t, err)
		return g
	}

	for _, tt := range []struct {
		values url.Values
		stored func(t *testing.T, cm *credential.CredentialManager)
	}{
		{url.Values{"Action": {"TagUser"}, "UserName": {"alice"}, "Tags.member.1.Key": {"new"}, "Tags.member.1.Value": {"v"}},
			func(t *testing.T, cm *credential.CredentialManager) { assert.Len(t, user(t, cm, "alice").Tags, 3) }},
		{url.Values{"Action": {"UntagUser"}, "UserName": {"alice"}, "TagKeys.member.1": {"old"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				require.Len(t, user(t, cm, "alice").Tags, 1)
				assert.Equal(t, "other", user(t, cm, "alice").Tags[0].Key)
			}},
		{url.Values{"Action": {"SetUserStatus"}, "UserName": {"alice"}, "Status": {"Inactive"}},
			func(t *testing.T, cm *credential.CredentialManager) { assert.True(t, user(t, cm, "alice").Disabled) }},
		{url.Values{"Action": {"UpdateAccessKey"}, "UserName": {"alice"}, "AccessKeyId": {"old"}, "Status": {"Inactive"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.Equal(t, "Inactive", user(t, cm, "alice").Credentials[0].Status)
			}},
		{url.Values{"Action": {"PutUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"new"}, "PolicyDocument": {readAll}},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.Equal(t, []string{"Read"}, user(t, cm, "alice").Actions)
			}},
		{url.Values{"Action": {"DeleteUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"old"}},
			func(t *testing.T, cm *credential.CredentialManager) { assert.Empty(t, user(t, cm, "alice").Actions) }},
		{url.Values{"Action": {"UpdateUser"}, "UserName": {"alice"}, "NewUserName": {"alicia"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.Len(t, user(t, cm, "alicia").Credentials, 2)
				assert.Contains(t, group(t, cm).Members, "alicia")
				assert.NotContains(t, group(t, cm).Members, "alice")
			}},
		{url.Values{"Action": {"DeleteUser"}, "UserName": {"carol"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.NotContains(t, group(t, cm).Members, "carol")
			}},
		{url.Values{"Action": {"AddUserToGroup"}, "GroupName": {"ops"}, "UserName": {"dave"}},
			func(t *testing.T, cm *credential.CredentialManager) { assert.Contains(t, group(t, cm).Members, "dave") }},
		{url.Values{"Action": {"RemoveUserFromGroup"}, "GroupName": {"ops"}, "UserName": {"alice"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.NotContains(t, group(t, cm).Members, "alice")
			}},
		{url.Values{"Action": {"AttachGroupPolicy"}, "GroupName": {"ops"}, "PolicyArn": {arn + "new"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.Contains(t, group(t, cm).PolicyNames, "new")
			}},
		{url.Values{"Action": {"DetachGroupPolicy"}, "GroupName": {"ops"}, "PolicyArn": {arn + "old"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.NotContains(t, group(t, cm).PolicyNames, "old")
			}},
		{url.Values{"Action": {"UpdateGroup"}, "GroupName": {"ops"}, "Disabled": {"true"}},
			func(t *testing.T, cm *credential.CredentialManager) { assert.True(t, group(t, cm).Disabled) }},
		{url.Values{"Action": {"CreateServiceAccount"}, "ParentUser": {"alice"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				accounts, err := cm.ListServiceAccounts(ctx)
				require.NoError(t, err)
				assert.Len(t, accounts, 2)
				assert.Len(t, user(t, cm, "alice").ServiceAccountIds, 2)
			}},
		{url.Values{"Action": {"UpdateServiceAccount"}, "ServiceAccountId": {account.Id}, "Status": {"Inactive"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				stored, err := cm.GetServiceAccount(ctx, account.Id)
				require.NoError(t, err)
				assert.True(t, stored.Disabled)
			}},
		{url.Values{"Action": {"DeleteServiceAccount"}, "ServiceAccountId": {account.Id}},
			func(t *testing.T, cm *credential.CredentialManager) {
				accounts, err := cm.ListServiceAccounts(ctx)
				require.NoError(t, err)
				assert.Empty(t, accounts)
				assert.Empty(t, user(t, cm, "alice").ServiceAccountIds)
			}},
	} {
		t.Run(tt.values.Get("Action"), func(t *testing.T) {
			store := &sharedStore{MemoryStore: &memory.MemoryStore{}}
			require.NoError(t, store.Initialize(nil, ""))
			cm := &credential.CredentialManager{Store: store}
			for _, name := range []string{"bob", "carol", "dave"} {
				require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: name}))
			}
			require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice", Actions: []string{"Write"}, Credentials: []*iam_pb.Credential{{AccessKey: "old"}},
				Tags: []*iam_pb.UserTag{{Key: "old", Value: "v"}}, ServiceAccountIds: []string{account.Id}}))
			require.NoError(t, cm.CreateServiceAccount(ctx, account))
			require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "ops", Members: []string{"alice", "carol"}, PolicyNames: []string{"old"}}))
			for _, name := range []string{"old", "new", "other"} {
				require.NoError(t, cm.PutPolicy(ctx, name, policy_engine.PolicyDocument{}))
			}
			require.NoError(t, cm.PutUserInlinePolicy(ctx, "alice", "old", policy_engine.PolicyDocument{}))

			store.changeByOther = func() {
				assert.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "other"}))
				assert.NoError(t, cm.ChangeUser(ctx, "alice", func(alice *iam_pb.Identity) error {
					alice.Credentials = append(alice.Credentials, &iam_pb.Credential{AccessKey: "other"})
					alice.Tags = append(alice.Tags, &iam_pb.UserTag{Key: "other", Value: "v"})
					return nil
				}))
				assert.NoError(t, cm.ChangeGroup(ctx, "ops", func(ops *iam_pb.Group) error {
					ops.Members = append(ops.Members, "bob")
					ops.PolicyNames = append(ops.PolicyNames, "other")
					return nil
				}))
			}
			api := &EmbeddedIamApi{credentialManager: cm, reloadConfigurationFunc: func() error { return nil }}
			_, iamErr := api.ExecuteAction(ctx, tt.values, false, "")
			require.Nil(t, iamErr)
			require.Nil(t, store.changeByOther)

			tt.stored(t, cm)
			name := "alice"
			if tt.values.Get("Action") == "UpdateUser" {
				name = "alicia"
			}
			alice := user(t, cm, name)
			require.Len(t, alice.Credentials, 2)
			assert.Equal(t, "other", alice.Credentials[1].AccessKey)
			assert.Contains(t, group(t, cm).Members, "bob")
			assert.Contains(t, group(t, cm).PolicyNames, "other")
			user(t, cm, "other")
		})
	}
}

// readPolicyStore is a store that another server changes as soon as a request has read one of the
// inline policies.
type readPolicyStore struct {
	*memory.MemoryStore
	policyName    string
	changeByOther func()
}

func (s *readPolicyStore) GetUserInlinePolicy(ctx context.Context, userName, policyName string) (*policy_engine.PolicyDocument, error) {
	document, err := s.MemoryStore.GetUserInlinePolicy(ctx, userName, policyName)
	if change := s.changeByOther; change != nil && policyName == s.policyName {
		s.changeByOther = nil
		change()
	}
	return document, err
}

// Two servers change inline policies of the same user. The actions of the user are those of the
// policies that are left, not of those that one of the servers has read.
func TestActionsOfInlinePoliciesChangedByTwoServers(t *testing.T) {
	ctx := context.Background()
	read := policy_engine.PolicyDocument{Version: "2012-10-17", Statement: []policy_engine.PolicyStatement{{
		Effect: policy_engine.PolicyEffectAllow, Action: policy_engine.NewStringOrStringSlice("s3:GetObject"), Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::*")}}}
	write := read
	write.Statement = []policy_engine.PolicyStatement{read.Statement[0]}
	write.Statement[0].Action = policy_engine.NewStringOrStringSlice("s3:PutObject")
	const readAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::*"}]}`

	setActions := func(cm *credential.CredentialManager, actions ...string) error {
		return cm.ChangeUser(ctx, "alice", func(alice *iam_pb.Identity) error {
			alice.Actions = actions
			return nil
		})
	}
	for _, tt := range []struct {
		values  url.Values
		before  map[string]policy_engine.PolicyDocument
		read    string
		another func(cm *credential.CredentialManager) error
		want    []string
	}{
		{url.Values{"Action": {"PutUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"new"}, "PolicyDocument": {readAll}},
			nil, "new",
			func(cm *credential.CredentialManager) error {
				if err := cm.PutUserInlinePolicy(ctx, "alice", "theirs", write); err != nil {
					return err
				}
				return setActions(cm, "Read", "Write")
			}, []string{"Read", "Write"}},
		{url.Values{"Action": {"DeleteUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"old"}},
			map[string]policy_engine.PolicyDocument{"old": read, "theirs": write}, "theirs",
			func(cm *credential.CredentialManager) error {
				if err := cm.DeleteUserInlinePolicy(ctx, "alice", "theirs"); err != nil {
					return err
				}
				return setActions(cm, "Read")
			}, nil},
	} {
		t.Run(tt.values.Get("Action"), func(t *testing.T) {
			store := &readPolicyStore{MemoryStore: &memory.MemoryStore{}}
			require.NoError(t, store.Initialize(nil, ""))
			cm := &credential.CredentialManager{Store: store}
			require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
			for name, document := range tt.before {
				require.NoError(t, cm.PutUserInlinePolicy(ctx, "alice", name, document))
			}
			store.policyName, store.changeByOther = tt.read, func() { assert.NoError(t, tt.another(cm)) }

			api := &EmbeddedIamApi{credentialManager: cm, reloadConfigurationFunc: func() error { return nil }}
			_, iamErr := api.ExecuteAction(ctx, tt.values, false, "")
			require.Nil(t, iamErr)
			require.Nil(t, store.changeByOther)
			alice, err := cm.GetUser(ctx, "alice")
			require.NoError(t, err)
			assert.ElementsMatch(t, tt.want, alice.Actions)
		})
	}
}

// comparingStore saves a user only if it is still as it was read, as the filer and the Postgres
// stores do. afterRead runs once, between the two.
type comparingStore struct {
	*memory.MemoryStore
	beforeDelete, afterRead, afterPolicyRead func()
}

func runOnce(change *func()) {
	if run := *change; run != nil {
		*change = nil
		run()
	}
}

func (s *comparingStore) ChangeUser(ctx context.Context, username string, change func(identity *iam_pb.Identity) error) error {
	for {
		read, err := s.GetUser(ctx, username)
		if err != nil {
			return err
		}
		changed := proto.Clone(read).(*iam_pb.Identity)
		if err := change(changed); err != nil {
			return err
		}
		runOnce(&s.afterRead)
		if stored, err := s.GetUser(ctx, username); err != nil {
			return err
		} else if proto.Equal(stored, read) {
			return s.UpdateUser(ctx, username, changed)
		}
	}
}

func (s *comparingStore) ChangeGroup(ctx context.Context, groupName string, change func(group *iam_pb.Group) error) error {
	return errors.New("not used")
}

func (s *comparingStore) GetUserInlinePolicy(ctx context.Context, userName, policyName string) (*policy_engine.PolicyDocument, error) {
	defer runOnce(&s.afterPolicyRead)
	return s.MemoryStore.GetUserInlinePolicy(ctx, userName, policyName)
}

func (s *comparingStore) DeleteUserInlinePolicy(ctx context.Context, userName, policyName string) error {
	runOnce(&s.beforeDelete)
	return s.MemoryStore.DeleteUserInlinePolicy(ctx, userName, policyName)
}

// One server stores an inline policy while another one deletes it. The user does not keep the
// actions of a policy that is gone.
func TestActionsOfAnInlinePolicyStoredAndDeletedByTwoServers(t *testing.T) {
	ctx := context.Background()
	put := url.Values{"Action": {"PutUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"p"},
		"PolicyDocument": {`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::*"}]}`}}
	remove := url.Values{"Action": {"DeleteUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"p"}}

	for name, run := range map[string]func(store *comparingStore, execute func(values url.Values)){
		"deleted before the user is read": func(store *comparingStore, execute func(values url.Values)) {
			store.afterPolicyRead = func() { execute(remove) }
			execute(put)
		},
		"deleted before the user is saved": func(store *comparingStore, execute func(values url.Values)) {
			execute(put)
			read, deleted, saved := make(chan struct{}), make(chan struct{}), make(chan struct{})
			store.beforeDelete = func() {
				store.afterRead = func() {
					close(read)
					<-deleted
				}
				go func() {
					defer close(saved)
					execute(put)
				}()
				<-read
			}
			execute(remove)
			close(deleted)
			<-saved
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := &comparingStore{MemoryStore: &memory.MemoryStore{}}
			require.NoError(t, store.Initialize(nil, ""))
			cm := &credential.CredentialManager{Store: store}
			require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))

			run(store, func(values url.Values) {
				server := &EmbeddedIamApi{credentialManager: cm, reloadConfigurationFunc: func() error { return nil }}
				_, iamErr := server.ExecuteAction(ctx, values, false, "")
				assert.Nil(t, iamErr)
			})
			names, err := cm.ListUserInlinePolicies(ctx, "alice")
			require.NoError(t, err)
			require.Empty(t, names)
			alice, err := cm.GetUser(ctx, "alice")
			require.NoError(t, err)
			assert.Empty(t, alice.Actions)
		})
	}
}
