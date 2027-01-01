package iamapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
)

const (
	uploadPolicy    = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::backups/*"}]}`
	uploadPolicyArn = policyArnPrefix + "upload"
	memberAccessKey = "AKIATESTFAKEMEMBER001"
)

// policyActionsServer is an IAM API server on a store that an S3 server evaluates.
type policyActionsServer struct {
	*IamApiServer
	t  *testing.T
	cm *credential.CredentialManager
}

func newPolicyActionsServer(t *testing.T, member *iam_pb.Identity) *policyActionsServer {
	t.Helper()
	configure, cm := newIamS3ApiConfigureForTest(t)
	iamInstance := &s3api.IdentityAccessManagement{}
	iamInstance.SetCredentialManagerForTest(cm)
	member.Name = "member"
	member.Credentials = []*iam_pb.Credential{{AccessKey: memberAccessKey, SecretKey: "testMemberSecretFake00000000000000000000"}}
	require.NoError(t, cm.CreateUser(context.Background(), member))
	return &policyActionsServer{IamApiServer: &IamApiServer{s3ApiConfig: configure, iam: iamInstance}, t: t, cm: cm}
}

// do sends requests like "Action=CreateGroup&GroupName=uploaders".
func (s *policyActionsServer) do(requests ...string) {
	s.t.Helper()
	for _, request := range requests {
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(request))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rr := httptest.NewRecorder()
		s.DoActions(rr, req)
		require.Equal(s.t, http.StatusOK, rr.Code, "%s: %s", request, rr.Body)
	}
}

func (s *policyActionsServer) actions() []string {
	s.t.Helper()
	member, err := s.cm.GetUser(context.Background(), "member")
	require.NoError(s.t, err)
	return member.Actions
}

// allows reports whether an S3 server lets the member PUT or DELETE an object.
func (s *policyActionsServer) allows(method string) bool {
	s.t.Helper()
	require.NoError(s.t, s.iam.LoadS3ApiConfigurationFromCredentialManager())
	identity, _, found := s.iam.LookupByAccessKey(memberAccessKey)
	require.True(s.t, found)
	r := httptest.NewRequest(method, "/backups/db.dump", nil)
	return s.iam.VerifyActionPermission(r, identity, s3_constants.ACTION_WRITE, "backups", "db.dump") == s3err.ErrNone
}

func policyDocument(t *testing.T, text string) (document policy_engine.PolicyDocument) {
	t.Helper()
	require.NoError(t, json.Unmarshal([]byte(text), &document))
	return document
}

func TestTakenPolicyLeavesNoActions(t *testing.T) {
	document := "PolicyDocument=" + url.QueryEscape(uploadPolicy)
	group := []string{"Action=CreateGroup&GroupName=uploaders", "Action=AddUserToGroup&GroupName=uploaders&UserName=member"}
	groupInline := append(group, "Action=PutGroupPolicy&GroupName=uploaders&PolicyName=upload&"+document)
	managed := "Action=CreatePolicy&PolicyName=upload&" + document
	newVersion := "Action=CreatePolicyVersion&SetAsDefault=true&PolicyArn=" + uploadPolicyArn + "&" + document
	groupManaged := append(group, managed, "Action=AttachGroupPolicy&GroupName=uploaders&PolicyArn="+uploadPolicyArn, newVersion)
	userManaged := []string{managed, "Action=AttachUserPolicy&UserName=member&PolicyArn=" + uploadPolicyArn}

	updateGroup := func(change func(*iam_pb.Group)) func(*policyActionsServer) {
		return func(s *policyActionsServer) {
			stored, err := s.cm.GetGroup(context.Background(), "uploaders")
			require.NoError(s.t, err)
			change(stored)
			require.NoError(s.t, s.cm.UpdateGroup(context.Background(), stored))
		}
	}
	request := func(text string) func(*policyActionsServer) {
		return func(s *policyActionsServer) { s.do(text) }
	}
	for name, test := range map[string]struct {
		grant []string
		take  func(*policyActionsServer)
	}{
		"UpdateGroup":         {groupInline, request("Action=UpdateGroup&GroupName=uploaders&Disabled=true")},
		"RemoveUserFromGroup": {groupInline, request("Action=RemoveUserFromGroup&GroupName=uploaders&UserName=member")},
		"DeleteGroupPolicy":   {groupInline, request("Action=DeleteGroupPolicy&GroupName=uploaders&PolicyName=upload")},
		"DetachGroupPolicy":   {groupManaged, request("Action=DetachGroupPolicy&GroupName=uploaders&PolicyArn=" + uploadPolicyArn)},
		"DetachUserPolicy":    {userManaged, request("Action=DetachUserPolicy&UserName=member&PolicyArn=" + uploadPolicyArn)},
		// as the S3 gateway, the admin UI and weed shell do it
		"disabled elsewhere": {groupInline, updateGroup(func(g *iam_pb.Group) { g.Disabled = true })},
		"removed elsewhere":  {groupInline, updateGroup(func(g *iam_pb.Group) { g.Members = nil })},
		"detached elsewhere": {userManaged, func(s *policyActionsServer) {
			require.NoError(s.t, s.cm.DetachUserPolicy(context.Background(), "member", "upload"))
		}},
	} {
		t.Run(name, func(t *testing.T) {
			s := newPolicyActionsServer(t, &iam_pb.Identity{})
			s.do(test.grant...)
			require.True(t, s.allows(http.MethodPut), "the policy allows uploads")
			require.False(t, s.allows(http.MethodDelete), "the policy does not allow deletes")

			test.take(s)
			require.Empty(t, s.actions())
			require.False(t, s.allows(http.MethodPut), "without the policy")
			require.False(t, s.allows(http.MethodDelete), "without the policy")
		})
	}
}

const (
	everythingPolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::*"}]}`
	readWritePolicy  = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject"],"Resource":["arn:aws:s3:::backups","arn:aws:s3:::backups/*"]}]}`
)

// readWriteActions stand for readWritePolicy.
var readWriteActions = []string{"Read:backups", "Write:backups", "Read:backups/*", "Write:backups/*"}

// Users of an earlier version have the actions of their policies, until they lose the policy.
func TestTakenPolicyTakesItsStoredActions(t *testing.T) {
	ctx := context.Background()
	for name, test := range map[string]struct {
		document            string
		userActions, remain []string
	}{
		"actions of the policy":        {readWritePolicy, readWriteActions, []string{}},
		"and others":                   {readWritePolicy, append([]string{"Admin", "List"}, readWriteActions...), []string{"Admin", "List"}},
		"and one of an inline policy":  {readWritePolicy, append([]string{"Read:inline/*"}, readWriteActions...), []string{"Read:inline/*"}},
		"Admin":                        {everythingPolicy, []string{"Admin", "List"}, []string{"List"}},
		"actions that overlap with it": {readWritePolicy, []string{"Read:backups", "Write:backups"}, []string{"Read:backups", "Write:backups"}},
		"Admin of a user":              {readWritePolicy, []string{"Admin"}, []string{"Admin"}},
	} {
		for how, request := range map[string]string{
			"UpdateGroup":         "Action=UpdateGroup&GroupName=inline&Disabled=true",
			"RemoveUserFromGroup": "Action=RemoveUserFromGroup&GroupName=inline&UserName=member",
			"DeleteGroupPolicy":   "Action=DeleteGroupPolicy&GroupName=inline&PolicyName=p",
			"PutGroupPolicy":      "Action=PutGroupPolicy&GroupName=inline&PolicyName=p&PolicyDocument=" + url.QueryEscape(uploadPolicy),
			"DetachGroupPolicy":   "Action=DetachGroupPolicy&GroupName=managed&PolicyArn=" + policyArnPrefix + "p",
			"DetachUserPolicy":    "Action=DetachUserPolicy&UserName=member&PolicyArn=" + policyArnPrefix + "p",
			"CreatePolicyVersion": "Action=CreatePolicyVersion&SetAsDefault=true&PolicyArn=" + policyArnPrefix + "p&PolicyDocument=" + url.QueryEscape(uploadPolicy),
		} {
			t.Run(name+"/"+how, func(t *testing.T) {
				s := newPolicyActionsServer(t, &iam_pb.Identity{Actions: test.userActions})
				document := policyDocument(t, test.document)
				inline := policyDocument(t, strings.ReplaceAll(strings.ReplaceAll(uploadPolicy, "PutObject", "GetObject"), "backups", "inline"))
				require.NoError(t, s.cm.PutUserInlinePolicy(ctx, "member", "inline", inline))
				switch how {
				case "DetachUserPolicy", "CreatePolicyVersion":
					require.NoError(t, s.cm.PutPolicy(ctx, "p", document))
					require.NoError(t, s.cm.AttachUserPolicy(ctx, "member", "p"))
				case "DetachGroupPolicy":
					require.NoError(t, s.cm.PutPolicy(ctx, "p", document))
					require.NoError(t, s.cm.CreateGroup(ctx, &iam_pb.Group{Name: "managed", Members: []string{"member"}, PolicyNames: []string{"p"}}))
				default:
					require.NoError(t, s.cm.CreateGroup(ctx, &iam_pb.Group{Name: "inline", Members: []string{"member"}}))
					require.NoError(t, s.cm.PutGroupInlinePolicy(ctx, "inline", "p", document))
				}
				s.do(request)
				require.ElementsMatch(t, test.remain, s.actions())
			})
		}
	}
}

// Two policies can stand for the same action. When one goes, what was made of the other does
// not stay behind without that action, where it would look as if it was given directly.
func TestTakenPolicyTakesTheActionsOfOtherPolicies(t *testing.T) {
	ctx := context.Background()
	const writeTagPolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:PutObject","s3:PutObjectTagging"],"Resource":["arn:aws:s3:::backups","arn:aws:s3:::backups/*"]}]}`
	detach := "Action=DetachUserPolicy&UserName=member&PolicyArn=" + policyArnPrefix
	for name, takes := range map[string][]string{
		"DetachUserPolicy": {detach + "first", detach + "second"},
		"UpdateGroup":      {"Action=UpdateGroup&GroupName=uploaders&Disabled=true", detach + "first", detach + "second"},
	} {
		t.Run(name, func(t *testing.T) {
			s, store := newChangingServer(t, append([]string{"List", "Tagging:backups", "Tagging:backups/*"}, readWriteActions...))
			require.NoError(t, s.cm.PutPolicy(ctx, "first", policyDocument(t, readWritePolicy)))
			require.NoError(t, s.cm.PutPolicy(ctx, "second", policyDocument(t, writeTagPolicy)))
			require.NoError(t, s.cm.AttachUserPolicy(ctx, "member", "first"))
			require.NoError(t, s.cm.AttachUserPolicy(ctx, "member", "second"))
			for _, take := range takes {
				s.do(take)
				require.Equal(t, []string{"List"}, s.actions(), take)
			}
			member, err := store.GetUser(ctx, "member")
			require.NoError(t, err)
			require.Empty(t, member.PolicyNames)
		})
	}
}

// A policy takes nothing from what s3.configure gave to the user.
func TestPolicyLeavesActionsGivenDirectly(t *testing.T) {
	given := []string{"Write:backups", "List"}
	s := newPolicyActionsServer(t, &iam_pb.Identity{Actions: given})
	s.do(
		"Action=CreatePolicy&PolicyName=upload&PolicyDocument="+url.QueryEscape(uploadPolicy),
		"Action=AttachUserPolicy&UserName=member&PolicyArn="+uploadPolicyArn,
	)
	require.Equal(t, given, s.actions())
	require.False(t, s.allows(http.MethodDelete), "the policy decides")

	s.do("Action=DetachUserPolicy&UserName=member&PolicyArn=" + uploadPolicyArn)
	require.Equal(t, given, s.actions())
	require.True(t, s.allows(http.MethodDelete), "the actions decide again")
}

// What the policies of users made in an earlier version goes when the server starts, so that
// it does not matter which server takes the policy away. What they may do stays the same.
func TestStoredPolicyActionsGoAtStart(t *testing.T) {
	ctx := context.Background()
	s := newPolicyActionsServer(t, &iam_pb.Identity{Actions: append([]string{"Admin", "List"}, readWriteActions...)})
	require.NoError(t, s.cm.PutPolicy(ctx, "everything", policyDocument(t, everythingPolicy)))
	require.NoError(t, s.cm.PutPolicy(ctx, "upload", policyDocument(t, uploadPolicy)))
	require.NoError(t, s.cm.PutPolicy(ctx, "both", policyDocument(t, readWritePolicy)))
	require.NoError(t, s.cm.AttachUserPolicy(ctx, "member", "everything"))
	for _, user := range []string{"managed", "inline", "inline too", "disabled", "none"} {
		require.NoError(t, s.cm.CreateUser(ctx, &iam_pb.Identity{Name: user, Actions: readWriteActions}))
	}
	require.NoError(t, s.cm.CreateUser(ctx, &iam_pb.Identity{Name: "direct", Actions: []string{"Read:backups"}, PolicyNames: []string{"both"}}))
	groups := []*iam_pb.Group{
		{Name: "managed", PolicyNames: []string{"both"}, Members: []string{"member", "managed"}},
		{Name: "inline", Members: []string{"inline", "inline too"}},
		{Name: "disabled", PolicyNames: []string{"both"}, Members: []string{"disabled"}, Disabled: true},
	}
	for _, group := range groups {
		require.NoError(t, s.cm.CreateGroup(ctx, group))
	}
	require.NoError(t, s.cm.PutGroupInlinePolicy(ctx, "inline", "p", policyDocument(t, readWritePolicy)))
	require.NoError(t, s.cm.PutUserInlinePolicy(ctx, "inline too", "upload", policyDocument(t, uploadPolicy)))

	s.dropStoredPolicyActions(ctx)

	for user, want := range map[string][]string{
		"member":     {"Admin", "List"},
		"managed":    {},
		"inline":     {},
		"inline too": {"Write:backups/*"},
		"direct":     {"Read:backups"},
		// without a policy, the actions decide: an operator has to tell
		"disabled": readWriteActions,
		"none":     readWriteActions,
	} {
		stored, err := s.cm.GetUser(ctx, user)
		require.NoError(t, err)
		require.ElementsMatch(t, want, stored.Actions, user)
	}
}

// changingStore runs meanwhile once after the configuration is loaded, as another server that
// writes the same store.
type changingStore struct {
	*memory.MemoryStore
	meanwhile func()
	failing   string // the user whose next update fails
	loadError error  // returned with the configuration
	updated   []string
}

func (s *changingStore) LoadConfiguration(ctx context.Context) (*iam_pb.S3ApiConfiguration, error) {
	config, err := s.MemoryStore.LoadConfiguration(ctx)
	if s.meanwhile != nil {
		s.meanwhile()
		s.meanwhile = nil
	}
	return config, errors.Join(err, s.loadError)
}

func (s *changingStore) UpdateUser(ctx context.Context, userName string, user *iam_pb.Identity) error {
	if s.failing == userName {
		s.failing = ""
		return errors.New("not now")
	}
	s.updated = append(s.updated, userName)
	return s.MemoryStore.UpdateUser(ctx, userName, user)
}

func newChangingServer(t *testing.T, actions []string) (*policyActionsServer, *changingStore) {
	t.Helper()
	ctx := context.Background()
	s := newPolicyActionsServer(t, &iam_pb.Identity{Actions: actions})
	store := &changingStore{MemoryStore: s.cm.Store.(*memory.MemoryStore)}
	s.cm.Store = store
	require.NoError(t, store.CreateUser(ctx, &iam_pb.Identity{Name: "other", Actions: actions}))
	require.NoError(t, store.CreateGroup(ctx, &iam_pb.Group{Name: "uploaders", Members: []string{"member", "other"}}))
	require.NoError(t, store.PutGroupInlinePolicy(ctx, "uploaders", "p", policyDocument(t, readWritePolicy)))
	return s, store
}

// What another server changes of a user while the actions are removed stays changed.
func TestRemovingActionsKeepsOtherChanges(t *testing.T) {
	ctx := context.Background()
	requests := map[string]func(*policyActionsServer){
		"start": func(s *policyActionsServer) { s.dropStoredPolicyActions(ctx) },
	}
	for _, request := range []string{
		"Action=UpdateGroup&GroupName=uploaders&Disabled=true",
		"Action=RemoveUserFromGroup&GroupName=uploaders&UserName=member",
		"Action=DeleteGroupPolicy&GroupName=uploaders&PolicyName=p",
		"Action=PutGroupPolicy&GroupName=uploaders&PolicyName=p&PolicyDocument=" + url.QueryEscape(uploadPolicy),
	} {
		requests[strings.Split(request, "&")[0]] = func(s *policyActionsServer) { s.do(request) }
	}
	for name, run := range requests {
		t.Run(name, func(t *testing.T) {
			s, store := newChangingServer(t, append([]string{"List"}, readWriteActions...))
			store.meanwhile = func() {
				require.NoError(t, store.DeleteAccessKey(ctx, "member", memberAccessKey))
			}
			run(s)
			member, err := store.GetUser(ctx, "member")
			require.NoError(t, err)
			require.Empty(t, member.Credentials, "the access key was revoked")
			require.Equal(t, []string{"List"}, member.Actions)
		})
		t.Run(name+"/actions given", func(t *testing.T) {
			s, store := newChangingServer(t, readWriteActions)
			given := []string{"Read:backups"}
			store.meanwhile = func() {
				require.NoError(t, store.MemoryStore.UpdateUser(ctx, "member", &iam_pb.Identity{Name: "member", Actions: given}))
			}
			run(s)
			require.Equal(t, given, s.actions())
		})
		t.Run(name+"/user deleted", func(t *testing.T) {
			s, store := newChangingServer(t, readWriteActions)
			store.meanwhile = func() { require.NoError(t, store.DeleteUser(ctx, "member")) }
			run(s)
			_, err := store.GetUser(ctx, "member")
			require.ErrorIs(t, err, credential.ErrUserNotFound)
		})
		t.Run(name+"/nothing to remove", func(t *testing.T) {
			s, store := newChangingServer(t, []string{"List"})
			run(s)
			require.Empty(t, store.updated)
		})
	}
}

// The policy went, and the actions that were made of it before go too.
func TestStartRemovesActionsOfAPolicyTakenMeanwhile(t *testing.T) {
	s, store := newChangingServer(t, readWriteActions)
	store.meanwhile = func() {
		require.NoError(t, store.UpdateGroup(context.Background(), &iam_pb.Group{Name: "uploaders"}))
	}
	s.dropStoredPolicyActions(context.Background())
	require.Empty(t, s.actions())
}

func TestStartGoesOnWithoutUnreadableUsers(t *testing.T) {
	ctx := context.Background()
	s, store := newChangingServer(t, readWriteActions)
	store.loadError = &credential.UnreadableIdentitiesError{Files: []string{"damaged.json"}, Err: errors.New("damaged.json: not JSON")}
	require.ErrorContains(t, s.tryDropStoredPolicyActions(ctx, map[string]bool{}), "damaged.json")
	require.Empty(t, s.actions())
	require.ElementsMatch(t, []string{"member", "other"}, store.updated)

	store.loadError = errors.New("no filer")
	require.ErrorContains(t, s.tryDropStoredPolicyActions(ctx, map[string]bool{}), "no filer")
}

// A group is saved after a change of its policies only for the S3 servers.
func TestGroupPolicyKeepsOtherChangesOfTheGroup(t *testing.T) {
	ctx := context.Background()
	s, store := newChangingServer(t, nil)
	store.meanwhile = func() {
		require.NoError(t, store.UpdateGroup(ctx, &iam_pb.Group{Name: "uploaders", Members: []string{"other"}}))
	}
	s.do("Action=PutGroupPolicy&GroupName=uploaders&PolicyName=p&PolicyDocument=" + url.QueryEscape(uploadPolicy))
	group, err := store.GetGroup(ctx, "uploaders")
	require.NoError(t, err)
	require.Equal(t, []string{"other"}, group.Members)
}

func TestStartGoesOnAfterAnErrorAndReportsIt(t *testing.T) {
	ctx := context.Background()
	for _, failing := range []string{"member", "other"} {
		s, store := newChangingServer(t, readWriteActions)
		store.failing = failing
		warned := make(map[string]bool)
		require.ErrorContains(t, s.tryDropStoredPolicyActions(ctx, warned), failing)
		require.Len(t, store.updated, 1, "the other user")
		require.NoError(t, s.tryDropStoredPolicyActions(ctx, warned))
		require.ElementsMatch(t, []string{"member", "other"}, store.updated)
		require.Empty(t, s.actions())
	}
}
