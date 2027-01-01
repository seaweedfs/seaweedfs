package iamapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func postIamAction(srv *IamApiServer, values url.Values) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(values.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	srv.DoActions(rr, req)
	return rr
}

// Earlier versions saved with each user what its managed policies and those of its groups allow.
// That is taken back before such a policy goes, and the actions of s3.configure stay.
func TestSavedActionsGoWithThePolicy(t *testing.T) {
	const narrow = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::other"}]}`
	policy := func(action, resource string) policy_engine.PolicyDocument {
		return policy_engine.PolicyDocument{Version: "2012-10-17", Statement: []policy_engine.PolicyStatement{{
			Effect:   policy_engine.PolicyEffectAllow,
			Action:   policy_engine.NewStringOrStringSlice(action),
			Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::" + resource),
		}}}
	}
	all := []string{"Write:own/*", "Read:managed/*", "Read:group/*", "Read:inline/*"}
	for _, values := range []url.Values{
		{"Action": {"RemoveUserFromGroup"}, "GroupName": {"devs"}},
		{"Action": {"DetachUserPolicy"}, "PolicyArn": {"arn:aws:iam:::policy/managed"}},
		{"Action": {"DetachGroupPolicy"}, "GroupName": {"devs"}, "PolicyArn": {"arn:aws:iam:::policy/group"}},
		{"Action": {"DeleteGroupPolicy"}, "GroupName": {"devs"}, "PolicyName": {"inline"}},
		{"Action": {"PutGroupPolicy"}, "GroupName": {"devs"}, "PolicyName": {"inline"}, "PolicyDocument": {narrow}},
		{"Action": {"CreatePolicyVersion"}, "PolicyArn": {"arn:aws:iam:::policy/managed"}, "PolicyDocument": {narrow}, "SetAsDefault": {"true"}},
		{"Action": {"CreatePolicyVersion"}, "PolicyArn": {"arn:aws:iam:::policy/group"}, "PolicyDocument": {narrow}, "SetAsDefault": {"true"}},
		{"Action": {"UpdateGroup"}, "GroupName": {"devs"}, "NewGroupName": {"ops"}, "Disabled": {"true"}},
	} {
		for user, actions := range map[string][]string{
			"saved":      all,
			"own":        {"Write:own/*"},
			"configured": append([]string{"Tagging:bucket"}, all...),
			"admin":      {"Admin"},
		} {
			t.Run(values.Get("Action")+" "+values.Get("PolicyArn")+" "+user, func(t *testing.T) {
				ctx := context.Background()
				srv, cm, _ := iamApiServerWithCredentialManager()
				srv.s3ApiConfig = &IamS3ApiConfigure{option: &IamServerOption{}, credentialManager: cm}
				require.NoError(t, cm.CreatePolicy(ctx, "managed", policy("s3:GetObject", "managed/*")))
				require.NoError(t, cm.CreatePolicy(ctx, "group", policy("s3:GetObject", "group/*")))
				require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: user, Actions: actions, PolicyNames: []string{"managed"}}))
				require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{user}, PolicyNames: []string{"group"}}))
				require.NoError(t, cm.PutUserInlinePolicy(ctx, user, "own", policy("s3:PutObject", "own/*")))
				require.NoError(t, cm.PutGroupInlinePolicy(ctx, "devs", "inline", policy("s3:GetObject", "inline/*")))

				values.Set("UserName", user)
				rr := postIamAction(srv, values)
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
				stored, err := cm.GetUser(ctx, user)
				require.NoError(t, err)
				if user == "saved" {
					actions = []string{"Write:own/*"}
				}
				assert.Equal(t, actions, stored.Actions)
			})
		}
	}
}

// Before 4.60, s3:* on every bucket was saved as the Admin action. The S3 servers take an Admin
// action next to such a policy for the policy's.
func TestSavedAdminActionGoesWithThePolicy(t *testing.T) {
	full := policy_engine.PolicyDocument{Version: "2012-10-17", Statement: []policy_engine.PolicyStatement{{
		Effect:   policy_engine.PolicyEffectAllow,
		Action:   policy_engine.NewStringOrStringSlice("s3:*"),
		Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::*"),
	}}}
	for name, tt := range map[string]struct {
		alice  *iam_pb.Identity
		group  *iam_pb.Group
		values url.Values
	}{
		"of the user": {
			&iam_pb.Identity{Name: "alice", PolicyNames: []string{"full"}},
			&iam_pb.Group{Name: "devs"},
			url.Values{"Action": {"DetachUserPolicy"}, "PolicyArn": {"arn:aws:iam:::policy/full"}},
		},
		"of a group": {
			&iam_pb.Identity{Name: "alice"},
			&iam_pb.Group{Name: "devs", Members: []string{"alice"}, PolicyNames: []string{"full"}},
			url.Values{"Action": {"RemoveUserFromGroup"}, "GroupName": {"devs"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			srv, cm, _ := iamApiServerWithCredentialManager()
			srv.s3ApiConfig = &IamS3ApiConfigure{option: &IamServerOption{}, credentialManager: cm}
			require.NoError(t, cm.CreatePolicy(ctx, "full", full))
			tt.alice.Actions = []string{"Admin"}
			require.NoError(t, cm.CreateUser(ctx, tt.alice))
			require.NoError(t, cm.CreateGroup(ctx, tt.group))

			tt.values.Set("UserName", "alice")
			rr := postIamAction(srv, tt.values)
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			alice, err := cm.GetUser(ctx, "alice")
			require.NoError(t, err)
			assert.Empty(t, alice.Actions)
		})
	}
}

// revokingConfig has another server delete the keys of alice right after the users are loaded.
type revokingConfig struct {
	IamS3ApiConfig
	cm *credential.CredentialManager
}

func (c revokingConfig) GetS3ApiConfiguration(s3cfg *iam_pb.S3ApiConfiguration) error {
	if err := c.IamS3ApiConfig.GetS3ApiConfiguration(s3cfg); err != nil {
		return err
	}
	return c.cm.DeleteAccessKey(context.Background(), "alice", "AKIAREVOKED")
}

// A key that another server deletes while the saved actions are taken back stays deleted.
func TestSavedActionsGoWithoutBringingAKeyBack(t *testing.T) {
	ctx := context.Background()
	srv, cm, config := iamApiServerWithCredentialManager()
	config.policies.Policies = map[string]policy_engine.PolicyDocument{"read": samplePolicyDocument("arn:aws:s3:::bkt")}
	srv.s3ApiConfig = revokingConfig{config, cm}
	require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice", Actions: []string{"Read:bkt"}, Credentials: []*iam_pb.Credential{
		{AccessKey: "AKIAREVOKED", SecretKey: "s"}, {AccessKey: "AKIAKEPT", SecretKey: "s"},
	}}))
	require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice"}, PolicyNames: []string{"read"}}))

	rr := postIamAction(srv, url.Values{"Action": {"RemoveUserFromGroup"}, "GroupName": {"devs"}, "UserName": {"alice"}})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	alice, err := cm.GetUser(ctx, "alice")
	require.NoError(t, err)
	assert.Empty(t, alice.Actions)
	require.Len(t, alice.Credentials, 1)
	assert.Equal(t, "AKIAKEPT", alice.Credentials[0].AccessKey)
}

// storeWithoutGroupPolicies keeps no inline policies, as the gRPC store does.
type storeWithoutGroupPolicies struct{ credential.CredentialStore }

// Where the store keeps no policies of groups, the S3 servers know them from the members only.
func TestGroupPolicyIsSavedWithTheMembersWhereTheStoreKeepsNone(t *testing.T) {
	ctx := context.Background()
	const document = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:*","s3:GetObject"],"Resource":"arn:aws:s3:::*"}]}`
	for _, keeps := range []bool{true, false} {
		srv, cm, _ := iamApiServerWithCredentialManager()
		if !keeps {
			cm.Store = storeWithoutGroupPolicies{cm.Store}
		}
		require.NoError(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}))
		require.NoError(t, cm.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"alice"}}))

		rr := postIamAction(srv, url.Values{"Action": {"PutGroupPolicy"}, "GroupName": {"devs"}, "PolicyName": {"p"}, "PolicyDocument": {document}})
		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
		alice, err := cm.GetUser(ctx, "alice")
		require.NoError(t, err)
		if keeps {
			assert.Empty(t, alice.Actions)
		} else {
			assert.Equal(t, []string{"Read"}, alice.Actions, "and no Admin action")
		}
	}
}
