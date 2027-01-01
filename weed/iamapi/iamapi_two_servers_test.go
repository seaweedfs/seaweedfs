package iamapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// sharedStore is a store that another server changes as soon as a request has loaded the
// users and groups, and again as soon as it has read the policies.
type sharedStore struct {
	*memory.MemoryStore
	changeRecords, changePolicies func()
}

func runOnce(change *func()) {
	if run := *change; run != nil {
		*change = nil
		run()
	}
}

func (s *sharedStore) LoadConfiguration(ctx context.Context) (*iam_pb.S3ApiConfiguration, error) {
	defer runOnce(&s.changeRecords)
	return s.MemoryStore.LoadConfiguration(ctx)
}

// LoadGroupInlinePolicies is the last of the reads that make up the list of all policies.
func (s *sharedStore) LoadGroupInlinePolicies(ctx context.Context) (map[string]map[string]policy_engine.PolicyDocument, error) {
	defer runOnce(&s.changePolicies)
	return s.MemoryStore.LoadGroupInlinePolicies(ctx)
}

// A change through `weed iam` leaves what another server stored since the request began: a new
// user, a new key, member or policy of the same user and group, and new policies.
func TestChangesKeepThoseOfAnotherServer(t *testing.T) {
	ctx := context.Background()
	const readAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::*"}]}`
	document := samplePolicyDocument("arn:aws:s3:::*")
	arn := func(name string) []string { return []string{policyArnPrefix + name} }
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
	policies := func(t *testing.T, cm *credential.CredentialManager) (names []string) {
		t.Helper()
		managed, err := cm.ListPolicyNames(ctx)
		require.NoError(t, err)
		users, err := cm.LoadAllInlinePolicies(ctx)
		require.NoError(t, err)
		groups, err := cm.LoadAllGroupInlinePolicies(ctx)
		require.NoError(t, err)
		for _, owners := range []map[string]map[string]policy_engine.PolicyDocument{users, groups} {
			for owner, inline := range owners {
				for name := range inline {
					names = append(names, owner+"/"+name)
				}
			}
		}
		return append(names, managed...)
	}

	for _, tt := range []struct {
		values url.Values
		stored func(t *testing.T, cm *credential.CredentialManager)
	}{
		{url.Values{"Action": {"UpdateAccessKey"}, "UserName": {"alice"}, "AccessKeyId": {"old"}, "Status": {"Inactive"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.Equal(t, "Inactive", user(t, cm, "alice").Credentials[0].Status)
			}},
		{url.Values{"Action": {"AttachUserPolicy"}, "UserName": {"alice"}, "PolicyArn": arn("new")},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.Contains(t, user(t, cm, "alice").PolicyNames, "new")
			}},
		{url.Values{"Action": {"DetachUserPolicy"}, "UserName": {"alice"}, "PolicyArn": arn("old")},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.NotContains(t, user(t, cm, "alice").PolicyNames, "old")
			}},
		{url.Values{"Action": {"PutUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"new"}, "PolicyDocument": {readAll}},
			func(t *testing.T, cm *credential.CredentialManager) { assert.Contains(t, policies(t, cm), "alice/new") }},
		{url.Values{"Action": {"DeleteUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"old"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.NotContains(t, policies(t, cm), "alice/old")
			}},
		{url.Values{"Action": {"UpdateUser"}, "UserName": {"alice"}, "NewUserName": {"alicia"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.Contains(t, policies(t, cm), "alicia/old")
				assert.Contains(t, group(t, cm).Members, "alicia")
				assert.NotContains(t, group(t, cm).Members, "alice")
			}},
		{url.Values{"Action": {"DeleteUser"}, "UserName": {"carol"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.NotContains(t, group(t, cm).Members, "carol")
			}},
		{url.Values{"Action": {"AddUserToGroup"}, "GroupName": {"ops"}, "UserName": {"dave"}},
			func(t *testing.T, cm *credential.CredentialManager) { assert.Contains(t, group(t, cm).Members, "dave") }},
		{url.Values{"Action": {"RemoveUserFromGroup"}, "GroupName": {"ops"}, "UserName": {"carol"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.NotContains(t, group(t, cm).Members, "carol")
			}},
		{url.Values{"Action": {"AttachGroupPolicy"}, "GroupName": {"ops"}, "PolicyArn": arn("new")},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.Contains(t, group(t, cm).PolicyNames, "new")
			}},
		{url.Values{"Action": {"DetachGroupPolicy"}, "GroupName": {"ops"}, "PolicyArn": arn("old")},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.NotContains(t, group(t, cm).PolicyNames, "old")
			}},
		{url.Values{"Action": {"UpdateGroup"}, "GroupName": {"ops"}, "Disabled": {"true"}},
			func(t *testing.T, cm *credential.CredentialManager) { assert.True(t, group(t, cm).Disabled) }},
		{url.Values{"Action": {"PutGroupPolicy"}, "GroupName": {"ops"}, "PolicyName": {"new"}, "PolicyDocument": {readAll}},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.Contains(t, policies(t, cm), "ops/new")
				assert.Empty(t, user(t, cm, "carol").Actions, "the S3 servers evaluate the policy")
			}},
		{url.Values{"Action": {"DeleteGroupPolicy"}, "GroupName": {"ops"}, "PolicyName": {"old"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				assert.NotContains(t, policies(t, cm), "ops/old")
			}},
		{url.Values{"Action": {"CreatePolicy"}, "PolicyName": {"newer"}, "PolicyDocument": {readAll}},
			func(t *testing.T, cm *credential.CredentialManager) { assert.Contains(t, policies(t, cm), "newer") }},
		{url.Values{"Action": {"CreatePolicyVersion"}, "PolicyArn": arn("old"), "PolicyDocument": {readAll}, "SetAsDefault": {"true"}},
			func(t *testing.T, cm *credential.CredentialManager) {
				old, err := cm.GetPolicy(ctx, "old")
				require.NoError(t, err)
				assert.Equal(t, []string{"s3:GetObject"}, old.Statement[0].Action.Strings())
			}},
		{url.Values{"Action": {"DeletePolicy"}, "PolicyArn": arn("new")},
			func(t *testing.T, cm *credential.CredentialManager) { assert.NotContains(t, policies(t, cm), "new") }},
	} {
		t.Run(tt.values.Get("Action"), func(t *testing.T) {
			store := &sharedStore{MemoryStore: &memory.MemoryStore{}}
			require.NoError(t, store.Initialize(nil, ""))
			cm := &credential.CredentialManager{Store: store}
			for _, name := range []string{"bob", "carol", "dave"} {
				require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: name}))
			}
			require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice", PolicyNames: []string{"old"}, Credentials: []*iam_pb.Credential{{AccessKey: "old"}}}))
			require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "ops", Members: []string{"alice", "carol"}, PolicyNames: []string{"old"}}))
			for _, name := range []string{"old", "new", "other"} {
				require.NoError(t, cm.PutPolicy(ctx, name, document))
			}
			require.NoError(t, cm.PutUserInlinePolicy(ctx, "alice", "old", document))
			require.NoError(t, cm.PutGroupInlinePolicy(ctx, "ops", "old", document))

			store.changeRecords = func() {
				assert.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "other"}))
				assert.NoError(t, cm.ChangeUser(ctx, "alice", func(alice *iam_pb.Identity) error {
					alice.Credentials = append(alice.Credentials, &iam_pb.Credential{AccessKey: "other"})
					alice.PolicyNames = append(alice.PolicyNames, "other")
					return nil
				}))
				assert.NoError(t, cm.ChangeGroup(ctx, "ops", func(ops *iam_pb.Group) error {
					ops.Members = append(ops.Members, "bob")
					ops.PolicyNames = append(ops.PolicyNames, "other")
					return nil
				}))
			}
			store.changePolicies = func() {
				assert.NoError(t, cm.PutPolicy(ctx, "theirs", document))
				assert.NoError(t, cm.PutUserInlinePolicy(ctx, "bob", "theirs", document))
				assert.NoError(t, cm.PutGroupInlinePolicy(ctx, "ops", "theirs", document))
			}
			iamOfServer := &s3api.IdentityAccessManagement{}
			iamOfServer.SetCredentialManagerForTest(cm)
			server := &IamApiServer{s3ApiConfig: &IamS3ApiConfigure{option: &IamServerOption{}, credentialManager: cm}, iam: iamOfServer}
			request, err := http.NewRequest(http.MethodPost, "http://iam.test/", strings.NewReader(tt.values.Encode()))
			require.NoError(t, err)
			request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			response, err := executeRequestWith(server, request, nil)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, response.Code, "%s", response.Body)
			require.Nil(t, store.changeRecords)

			tt.stored(t, cm)
			name := "alice"
			if tt.values.Get("Action") == "UpdateUser" {
				name = "alicia"
			}
			alice := user(t, cm, name)
			require.Len(t, alice.Credentials, 2)
			assert.Equal(t, "other", alice.Credentials[1].AccessKey)
			assert.Contains(t, alice.PolicyNames, "other")
			assert.Contains(t, group(t, cm).Members, "bob")
			assert.Contains(t, group(t, cm).PolicyNames, "other")
			user(t, cm, "other")
			if store.changePolicies == nil {
				assert.Subset(t, policies(t, cm), []string{"theirs", "bob/theirs", "ops/theirs"})
			}
		})
	}
}

// Another server changes the policies of a user after a request has read them. The actions of
// the user are those of the inline policies that it has in the end.
func TestActionsOfPoliciesChangedByTwoServers(t *testing.T) {
	ctx := context.Background()
	const readAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::*"}]}`
	document := func(action string) policy_engine.PolicyDocument {
		doc := samplePolicyDocument("arn:aws:s3:::*")
		doc.Statement[0].Action = policy_engine.NewStringOrStringSlice(action)
		return doc
	}
	for _, tt := range []struct {
		values  url.Values
		another func(cm *credential.CredentialManager) error
		want    []string
	}{
		{url.Values{"Action": {"PutUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"new"}, "PolicyDocument": {readAll}},
			func(cm *credential.CredentialManager) error {
				return cm.PutUserInlinePolicy(ctx, "alice", "theirs", document("s3:PutObject"))
			}, []string{"Read", "Write", "List"}},
		{url.Values{"Action": {"DeleteUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"old"}},
			func(cm *credential.CredentialManager) error {
				return cm.DeleteUserInlinePolicy(ctx, "alice", "older")
			}, nil},
		{url.Values{"Action": {"CreatePolicyVersion"}, "PolicyArn": {policyArnPrefix + "attached"}, "PolicyDocument": {readAll}, "SetAsDefault": {"true"}},
			func(cm *credential.CredentialManager) error {
				return cm.ChangeUser(ctx, "alice", func(alice *iam_pb.Identity) error {
					alice.PolicyNames = append(alice.PolicyNames, "theirs")
					return nil
				})
			}, nil},
	} {
		t.Run(tt.values.Get("Action"), func(t *testing.T) {
			store := &sharedStore{MemoryStore: &memory.MemoryStore{}}
			require.NoError(t, store.Initialize(nil, ""))
			cm := &credential.CredentialManager{Store: store}
			require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice", PolicyNames: []string{"attached"}}))
			require.NoError(t, cm.PutPolicy(ctx, "attached", document("s3:PutObjectTagging")))
			require.NoError(t, cm.PutPolicy(ctx, "theirs", document("s3:PutObject")))
			require.NoError(t, cm.PutUserInlinePolicy(ctx, "alice", "old", document("s3:GetObject")))
			require.NoError(t, cm.PutUserInlinePolicy(ctx, "alice", "older", document("s3:ListBucket")))
			store.changePolicies = func() { assert.NoError(t, tt.another(cm)) }

			iamOfServer := &s3api.IdentityAccessManagement{}
			iamOfServer.SetCredentialManagerForTest(cm)
			server := &IamApiServer{s3ApiConfig: &IamS3ApiConfigure{option: &IamServerOption{}, credentialManager: cm}, iam: iamOfServer}
			request, err := http.NewRequest(http.MethodPost, "http://iam.test/", strings.NewReader(tt.values.Encode()))
			require.NoError(t, err)
			request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			response, err := executeRequestWith(server, request, nil)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, response.Code, "%s", response.Body)

			alice, err := cm.GetUser(ctx, "alice")
			require.NoError(t, err)
			assert.ElementsMatch(t, tt.want, alice.Actions)
		})
	}
}

// savingStore is a store that another server changes after a request has made the actions of a
// user and before it saves them.
type savingStore struct {
	*memory.MemoryStore
	changeByOther func()
}

func (s *savingStore) UpdateUser(ctx context.Context, username string, identity *iam_pb.Identity) error {
	runOnce(&s.changeByOther)
	return s.MemoryStore.UpdateUser(ctx, username, identity)
}

// Another server deletes an inline policy while a request stores it. The other server finds the
// user without the actions of the policy, and the user does not keep them in the end.
func TestActionsOfAnInlinePolicyDeletedByAnotherServer(t *testing.T) {
	ctx := context.Background()
	store := &savingStore{MemoryStore: &memory.MemoryStore{}}
	require.NoError(t, store.Initialize(nil, ""))
	cm := &credential.CredentialManager{Store: store}
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
	store.changeByOther = func() {
		assert.NoError(t, cm.DeleteUserInlinePolicy(ctx, "alice", "p"))
		alice, err := cm.GetUser(ctx, "alice")
		assert.NoError(t, err)
		assert.Empty(t, alice.Actions)
	}

	iamOfServer := &s3api.IdentityAccessManagement{}
	iamOfServer.SetCredentialManagerForTest(cm)
	server := &IamApiServer{s3ApiConfig: &IamS3ApiConfigure{option: &IamServerOption{}, credentialManager: cm}, iam: iamOfServer}
	values := url.Values{"Action": {"PutUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"p"},
		"PolicyDocument": {`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::*"}]}`}}
	request, err := http.NewRequest(http.MethodPost, "http://iam.test/", strings.NewReader(values.Encode()))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	response, err := executeRequestWith(server, request, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.Code, "%s", response.Body)
	require.Nil(t, store.changeByOther)

	alice, err := cm.GetUser(ctx, "alice")
	require.NoError(t, err)
	assert.Empty(t, alice.Actions)
}

type filerEtcNamedStore struct{ *memory.MemoryStore }

func (filerEtcNamedStore) GetName() credential.CredentialStoreTypeName {
	return credential.StoreTypeFilerEtc
}

// The filer_etc store reads the legacy file itself: a second read, here of a filer that does not
// answer, could find a policy that the first one did not.
func TestLegacyPoliciesAreReadOnceWithFilerEtc(t *testing.T) {
	store := filerEtcNamedStore{&memory.MemoryStore{}}
	require.NoError(t, store.Initialize(nil, ""))
	configure := &IamS3ApiConfigure{
		option:            &IamServerOption{Filers: []pb.ServerAddress{"127.0.0.1:1.1"}, GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials())},
		credentialManager: &credential.CredentialManager{Store: store},
	}
	require.NoError(t, configure.GetPolicies(&Policies{}))
}

// A policy is created only if there is none of the name, also if another server creates it
// after this one has read the policies.
func TestCreatePolicyKeepsTheOneThatIsStored(t *testing.T) {
	ctx := context.Background()
	store := &sharedStore{MemoryStore: &memory.MemoryStore{}}
	require.NoError(t, store.Initialize(nil, ""))
	configure, fake := newConfigureWithBundle(t, store)
	bundle, err := json.Marshal(Policies{Policies: map[string]policy_engine.PolicyDocument{"bundled": samplePolicyDocument("arn:aws:s3:::first")}})
	require.NoError(t, err)
	fake.bundle = bundle
	iama := &IamApiServer{s3ApiConfig: configure}
	create := func(name, resource string) *IamError {
		_, iamErr := iama.CreatePolicy(nil, url.Values{"PolicyName": {name}, "PolicyDocument": {
			`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["` + resource + `"]}]}`}})
		return iamErr
	}
	resourceOf := func(name string) []string {
		document, err := store.GetPolicy(ctx, name)
		require.NoError(t, err)
		require.NotNil(t, document, name)
		return document.Statement[0].Resource.Strings()
	}

	// The other server has moved the policies of the bundle into the store, too.
	store.changePolicies = func() {
		assert.NoError(t, store.PutPolicy(ctx, "bundled", samplePolicyDocument("arn:aws:s3:::changed")))
	}
	require.Nil(t, create("own", "arn:aws:s3:::first"))
	assert.Equal(t, []string{"arn:aws:s3:::changed"}, resourceOf("bundled"))

	store.changePolicies = func() {
		assert.NoError(t, store.PutPolicy(ctx, "other", samplePolicyDocument("arn:aws:s3:::first")))
	}
	for _, name := range []string{"other", "own"} {
		iamErr := create(name, "arn:aws:s3:::second")
		require.NotNil(t, iamErr, name)
		assert.Equal(t, iam.ErrCodeEntityAlreadyExistsException, iamErr.Code)
		assert.Equal(t, []string{"arn:aws:s3:::first"}, resourceOf(name))
	}
}
