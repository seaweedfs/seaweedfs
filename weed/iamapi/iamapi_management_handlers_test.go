package iamapi

import (
	"encoding/json"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/arn"
	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// mockIamS3ApiConfig is a mock for testing
type mockIamS3ApiConfig struct {
	policies Policies
}

func (m *mockIamS3ApiConfig) GetS3ApiConfiguration(s3cfg *iam_pb.S3ApiConfiguration) (err error) {
	return nil
}

func (m *mockIamS3ApiConfig) PutS3ApiConfiguration(s3cfg *iam_pb.S3ApiConfiguration) (err error) {
	return nil
}

func (m *mockIamS3ApiConfig) GetPolicies(policies *Policies) (err error) {
	*policies = m.policies
	if m.policies.Policies == nil {
		return filer_pb.ErrNotFound
	}
	return nil
}

func (m *mockIamS3ApiConfig) PutPolicies(policies *Policies) (err error) {
	m.policies = *policies
	return nil
}

func TestGroupsHaveAnArnAndPath(t *testing.T) {
	iama := &IamApiServer{s3ApiConfig: &mockIamS3ApiConfig{}}
	s3cfg := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{Name: "u"}}}
	created, iamErr := iama.CreateGroup(s3cfg, url.Values{"GroupName": {"g"}})
	assert.Nil(t, iamErr)
	s3cfg.Groups[0].Members = []string{"u"}
	got, iamErr := iama.GetGroup(s3cfg, url.Values{"GroupName": {"g"}})
	assert.Nil(t, iamErr)
	forUser, iamErr := iama.ListGroupsForUser(s3cfg, url.Values{"UserName": {"u"}})
	assert.Nil(t, iamErr)

	for name, group := range map[string]*iam.Group{
		"CreateGroup":       &created.CreateGroupResult.Group,
		"GetGroup":          &got.GetGroupResult.Group,
		"ListGroups":        iama.ListGroups(s3cfg, url.Values{}).ListGroupsResult.Groups[0],
		"ListGroupsForUser": forUser.ListGroupsForUserResult.Groups[0],
	} {
		assert.Equal(t, "arn:aws:iam::000000000000:group/g", aws.StringValue(group.Arn), name)
		assert.Equal(t, "/", aws.StringValue(group.Path), name)
	}
}

func TestGetActionsUserPath(t *testing.T) {

	policyDocument := policy_engine.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy_engine.PolicyStatement{
			{
				Effect:   policy_engine.PolicyEffectAllow,
				Action:   policy_engine.NewStringOrStringSlice("s3:Put*", "s3:PutBucketAcl", "s3:Get*", "s3:GetBucketAcl", "s3:List*", "s3:Tagging*", "s3:DeleteBucket*"),
				Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::shared/user-Alice/*"),
			},
		},
	}

	actions, _ := GetActions(&policyDocument)

	expectedActions := []string{
		"Write:shared/user-Alice/*",
		"WriteAcp:shared/user-Alice/*",
		"Read:shared/user-Alice/*",
		"ReadAcp:shared/user-Alice/*",
		"List:shared/user-Alice/*",
		"Tagging:shared/user-Alice/*",
		"DeleteBucket:shared/user-Alice/*",
	}
	assert.Equal(t, expectedActions, actions)
}

func TestGetActionsWildcardPath(t *testing.T) {

	policyDocument := policy_engine.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy_engine.PolicyStatement{
			{
				Effect:   policy_engine.PolicyEffectAllow,
				Action:   policy_engine.NewStringOrStringSlice("s3:Get*", "s3:PutBucketAcl"),
				Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::*"),
			},
		},
	}

	actions, _ := GetActions(&policyDocument)

	expectedActions := []string{
		"Read",
		"WriteAcp",
	}
	assert.Equal(t, expectedActions, actions)
}

func TestGetActionsColonInPath(t *testing.T) {
	policyDocument := policy_engine.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy_engine.PolicyStatement{
			{
				Effect:   policy_engine.PolicyEffectAllow,
				Action:   policy_engine.NewStringOrStringSlice("s3:Get*"),
				Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::shared/home/${aws:username}/*"),
			},
		},
	}

	actions, err := GetActions(&policyDocument)

	assert.Nil(t, err)
	assert.Equal(t, []string{"Read:shared/home/${aws:username}/*"}, actions)
}

func TestGetActionsInvalidAction(t *testing.T) {
	policyDocument := policy_engine.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy_engine.PolicyStatement{
			{
				Effect:   policy_engine.PolicyEffectAllow,
				Action:   policy_engine.NewStringOrStringSlice("s3:InvalidAction"),
				Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::shared/user-Alice/*"),
			},
		},
	}

	_, err := GetActions(&policyDocument)
	assert.NotNil(t, err)
	assert.Equal(t, "not a valid action: 'InvalidAction'", err.Error())
}

// An action that none of ours stands for does not take the others of the policy
// along: the S3 gateway gives the same.
func TestActionsOfPolicyWithUnmappedAction(t *testing.T) {
	policy := func(statements ...policy_engine.PolicyStatement) policy_engine.PolicyDocument {
		return policy_engine.PolicyDocument{Version: "2012-10-17", Statement: statements}
	}
	allow := func(actions ...string) policy_engine.PolicyStatement {
		return policy_engine.PolicyStatement{
			Effect:   policy_engine.PolicyEffectAllow,
			Action:   policy_engine.NewStringOrStringSlice(actions...),
			Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::bkt"),
		}
	}
	deny := allow("s3:DeleteObject")
	deny.Effect = policy_engine.PolicyEffectDeny
	mixed := policy(allow("s3:CreateBucket", "s3:GetObject"), allow("s3:ListBucket"))

	actions, err := GetActions(&mixed)
	assert.EqualError(t, err, "not a valid action: 'CreateBucket'")
	assert.Equal(t, []string{"Read:bkt", "List:bkt"}, actions)

	withDeny := policy(allow("s3:CreateBucket", "s3:GetObject"), deny)
	actions, err = GetActions(&withDeny)
	assert.Error(t, err)
	assert.Empty(t, actions)

	alice := &iam_pb.Identity{Name: "alice"}
	config := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{alice}}
	for name, where := range map[string]struct {
		policies Policies
		ident    *iam_pb.Identity
		groups   []*iam_pb.Group
	}{
		"inline": {
			policies: Policies{InlinePolicies: map[string]map[string]policy_engine.PolicyDocument{"alice": {"p": mixed}}},
			ident:    alice,
		},
		"managed": {
			policies: Policies{Policies: map[string]policy_engine.PolicyDocument{"p": mixed}},
			ident:    &iam_pb.Identity{Name: "alice", PolicyNames: []string{"p"}},
		},
		"managed of a group": {
			policies: Policies{Policies: map[string]policy_engine.PolicyDocument{"p": mixed}},
			ident:    alice,
			groups:   []*iam_pb.Group{{Name: "g", Members: []string{"alice"}, PolicyNames: []string{"p"}}},
		},
		"inline of a group": {
			policies: Policies{GroupInlinePolicies: map[string]map[string]policy_engine.PolicyDocument{"g": {"p": mixed}}},
			ident:    alice,
			groups:   []*iam_pb.Group{{Name: "g", Members: []string{"alice"}}},
		},
	} {
		config.Groups = where.groups
		actions, err := computeAllActionsForUser(&IamApiServer{}, "alice", &where.policies, where.ident, config)
		require.NoError(t, err, name)
		assert.ElementsMatch(t, []string{"Read:bkt", "List:bkt"}, actions, name)
	}
}

func TestPutGetUserPolicyPreservesStatements(t *testing.T) {
	s3cfg := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}},
	}
	policyJSON := `{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ],
      "Resource": [
        "arn:aws:s3:::my-bucket/*",
        "arn:aws:s3:::test/*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:PutObject"
      ],
      "Resource": [
        "arn:aws:s3:::my-bucket/*",
        "arn:aws:s3:::test/*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:DeleteObject"
      ],
      "Resource": [
        "arn:aws:s3:::my-bucket/*",
        "arn:aws:s3:::test/*"
      ]
    }
  ]
}`

	iama := &IamApiServer{
		s3ApiConfig: &mockIamS3ApiConfig{},
	}
	putValues := url.Values{
		"UserName":       []string{"alice"},
		"PolicyName":     []string{"inline-policy"},
		"PolicyDocument": []string{policyJSON},
	}
	_, iamErr := iama.PutUserPolicy(s3cfg, putValues)
	assert.Nil(t, iamErr)

	getValues := url.Values{
		"UserName":   []string{"alice"},
		"PolicyName": []string{"inline-policy"},
	}
	resp, iamErr := iama.GetUserPolicy(s3cfg, getValues)
	assert.Nil(t, iamErr)

	// Verify that key policy properties are preserved (not merged or lost)
	var got policy_engine.PolicyDocument
	assert.NoError(t, json.Unmarshal([]byte(resp.GetUserPolicyResult.PolicyDocument), &got))

	// Assert we have exactly 3 statements (not merged into 1 or lost)
	assert.Equal(t, 3, len(got.Statement))

	// Assert that DeleteObject statement is present (was lost in the bug)
	deleteObjectFound := false
	for _, stmt := range got.Statement {
		if len(stmt.Action.Strings()) > 0 {
			for _, action := range stmt.Action.Strings() {
				if action == "s3:DeleteObject" {
					deleteObjectFound = true
					break
				}
			}
		}
	}
	assert.True(t, deleteObjectFound, "s3:DeleteObject action was lost")
}

// TestPutGetUserPolicyIssue9008 is a regression test for
// https://github.com/seaweedfs/seaweedfs/issues/9008: put-user-policy followed
// by get-user-policy must return the same policy document that was submitted,
// with Action and Resource lists intact (no duplication, no collapsing).
func TestPutGetUserPolicyIssue9008(t *testing.T) {
	s3cfg := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "steward"}},
	}
	policyJSON := `{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:ListBucket"],
      "Resource": ["arn:aws:s3:::b-le*", "arn:aws:s3:::b-le*/*"]
    }]
  }`

	mockCfg := &mockIamS3ApiConfig{}
	iama := &IamApiServer{s3ApiConfig: mockCfg}
	_, iamErr := iama.PutUserPolicy(s3cfg, url.Values{
		"UserName":       []string{"steward"},
		"PolicyName":     []string{"steward_policy"},
		"PolicyDocument": []string{policyJSON},
	})
	assert.Nil(t, iamErr)

	// Part 1: verbatim round-trip. GetUserPolicy returns the exact document
	// that was persisted, with Action and Resource lists intact.
	resp, iamErr := iama.GetUserPolicy(s3cfg, url.Values{
		"UserName":   []string{"steward"},
		"PolicyName": []string{"steward_policy"},
	})
	assert.Nil(t, iamErr)

	var got policy_engine.PolicyDocument
	assert.NoError(t, json.Unmarshal([]byte(resp.GetUserPolicyResult.PolicyDocument), &got))

	assert.Equal(t, "2012-10-17", got.Version)
	assert.Equal(t, 1, len(got.Statement))
	stmt := got.Statement[0]
	assert.Equal(t, policy_engine.PolicyEffectAllow, stmt.Effect)
	assert.ElementsMatch(t, []string{"s3:GetObject", "s3:PutObject", "s3:ListBucket"}, stmt.Action.Strings())
	assert.ElementsMatch(t, []string{"arn:aws:s3:::b-le*", "arn:aws:s3:::b-le*/*"}, stmt.Resource.Strings())

	// Part 2: fallback reconstruction. Clear the persisted inline policy so
	// GetUserPolicy must rebuild the document from ident.Actions. The fallback
	// is lossy (distinct S3 verbs collapse to wildcards like s3:Get*), but it
	// must not duplicate actions nor conflate bucket-level and object-level
	// resources.
	mockCfg.policies = Policies{}

	resp, iamErr = iama.GetUserPolicy(s3cfg, url.Values{
		"UserName":   []string{"steward"},
		"PolicyName": []string{"steward_policy"},
	})
	assert.Nil(t, iamErr)

	var fallback policy_engine.PolicyDocument
	assert.NoError(t, json.Unmarshal([]byte(resp.GetUserPolicyResult.PolicyDocument), &fallback))
	assert.Equal(t, 1, len(fallback.Statement), "fallback should merge equal-action statements")
	fstmt := fallback.Statement[0]

	// Each coarse verb appears exactly once (no duplication from the
	// Read/Write/List -> s3:Get*/s3:Put*/s3:List* expansion).
	assert.ElementsMatch(t, []string{"s3:Get*", "s3:Put*", "s3:List*"}, fstmt.Action.Strings())

	// Bucket-level and object-level resources stay distinct — the bare bucket
	// pattern must not be rewritten to an object ARN.
	assert.ElementsMatch(t, []string{"arn:aws:s3:::b-le*", "arn:aws:s3:::b-le*/*"}, fstmt.Resource.Strings())
}

func TestMultipleInlinePoliciesAggregateActions(t *testing.T) {
	s3cfg := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}},
	}

	policy1JSON := `{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:ListBucket"],
      "Resource": ["arn:aws:s3:::bucket-a/*"]
    }
  ]
}`

	policy2JSON := `{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject"],
      "Resource": ["arn:aws:s3:::bucket-b/*"]
    }
  ]
}`

	iama := &IamApiServer{
		s3ApiConfig: &mockIamS3ApiConfig{},
	}

	// Put first inline policy
	putValues1 := url.Values{
		"UserName":       []string{"alice"},
		"PolicyName":     []string{"policy-read"},
		"PolicyDocument": []string{policy1JSON},
	}
	_, iamErr := iama.PutUserPolicy(s3cfg, putValues1)
	assert.Nil(t, iamErr)

	// Check that alice's actions include read operations
	aliceIdent := s3cfg.Identities[0]
	assert.Greater(t, len(aliceIdent.Actions), 0, "Actions should not be empty after first policy")

	// Put second inline policy
	putValues2 := url.Values{
		"UserName":       []string{"alice"},
		"PolicyName":     []string{"policy-write"},
		"PolicyDocument": []string{policy2JSON},
	}
	_, iamErr = iama.PutUserPolicy(s3cfg, putValues2)
	assert.Nil(t, iamErr)

	// Check that alice now has aggregated actions from both policies
	// Should include Read and List (from policy1) and Write (from policy2)
	// with resource paths indicating which policy they came from

	// Build a set of actual action strings for exact membership checks
	actionSet := make(map[string]bool)
	for _, action := range aliceIdent.Actions {
		actionSet[action] = true
	}

	// Expected actions from both policies:
	// - policy1: GetObject, ListBucket on bucket-a/*  → "Read:bucket-a/*", "List:bucket-a/*"
	// - policy2: PutObject on bucket-b/*  → "Write:bucket-b/*"
	expectedActions := []string{
		"Read:bucket-a/*",
		"List:bucket-a/*",
		"Write:bucket-b/*",
	}

	for _, expectedAction := range expectedActions {
		assert.True(t, actionSet[expectedAction], "Expected action '%s' not found in aggregated actions. Got: %v", expectedAction, aliceIdent.Actions)
	}
}

// newTestIamApiServer creates a minimal IamApiServer for unit testing with only s3ApiConfig set.
// Other fields (iam, masterClient, etc.) are left nil — tests must not call code paths that use them.
func newTestIamApiServer(policies Policies) *IamApiServer {
	return &IamApiServer{
		s3ApiConfig: &mockIamS3ApiConfig{policies: policies},
	}
}

func TestGetPolicy(t *testing.T) {
	policyDoc := policy_engine.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy_engine.PolicyStatement{
			{
				Effect:   policy_engine.PolicyEffectAllow,
				Action:   policy_engine.NewStringOrStringSlice("s3:GetObject"),
				Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::*"),
			},
		},
	}
	iama := newTestIamApiServer(Policies{
		Policies: map[string]policy_engine.PolicyDocument{"my-policy": policyDoc},
	})
	s3cfg := &iam_pb.S3ApiConfiguration{}

	// Success case
	values := url.Values{"PolicyArn": []string{"arn:aws:iam:::policy/my-policy"}}
	resp, iamErr := iama.GetPolicy(s3cfg, values)
	assert.Nil(t, iamErr)
	assert.Equal(t, "my-policy", *resp.GetPolicyResult.Policy.PolicyName)
	assert.Equal(t, "arn:aws:iam:::policy/my-policy", *resp.GetPolicyResult.Policy.Arn)
	policyName := "my-policy"
	expectedId := Hash(&policyName)
	assert.Equal(t, expectedId, *resp.GetPolicyResult.Policy.PolicyId)

	// Not found case
	values = url.Values{"PolicyArn": []string{"arn:aws:iam:::policy/nonexistent"}}
	_, iamErr = iama.GetPolicy(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeNoSuchEntityException, iamErr.Code)

	// Invalid ARN
	values = url.Values{"PolicyArn": []string{"invalid-arn"}}
	_, iamErr = iama.GetPolicy(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)

	// Empty ARN
	values = url.Values{"PolicyArn": []string{""}}
	_, iamErr = iama.GetPolicy(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)
}

func TestDeletePolicy(t *testing.T) {
	policyDoc := policy_engine.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy_engine.PolicyStatement{
			{
				Effect:   policy_engine.PolicyEffectAllow,
				Action:   policy_engine.NewStringOrStringSlice("s3:GetObject"),
				Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::*"),
			},
		},
	}
	mock := &mockIamS3ApiConfig{policies: Policies{
		Policies: map[string]policy_engine.PolicyDocument{"my-policy": policyDoc},
	}}
	iama := &IamApiServer{s3ApiConfig: mock}

	// Reject deletion when policy is attached to a user (AWS-compatible behavior)
	s3cfg := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{
			Name:        "alice",
			PolicyNames: []string{"my-policy"},
		}},
	}
	values := url.Values{"PolicyArn": []string{"arn:aws:iam:::policy/my-policy"}}
	_, iamErr := iama.DeletePolicy(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeDeleteConflictException, iamErr.Code)

	// Succeed when no users are attached
	s3cfgEmpty := &iam_pb.S3ApiConfiguration{}
	_, iamErr = iama.DeletePolicy(s3cfgEmpty, values)
	assert.Nil(t, iamErr)

	// Verify deleted
	_, iamErr = iama.GetPolicy(s3cfgEmpty, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeNoSuchEntityException, iamErr.Code)
}

func TestListPolicies(t *testing.T) {
	iama := newTestIamApiServer(Policies{})
	s3cfg := &iam_pb.S3ApiConfiguration{}

	// Empty case
	resp, iamErr := iama.ListPolicies(s3cfg, url.Values{})
	assert.Nil(t, iamErr)
	assert.Empty(t, resp.ListPoliciesResult.Policies)

	// Populated case
	policyDoc := policy_engine.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy_engine.PolicyStatement{
			{
				Effect:   policy_engine.PolicyEffectAllow,
				Action:   policy_engine.NewStringOrStringSlice("s3:GetObject"),
				Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::*"),
			},
		},
	}
	iama = newTestIamApiServer(Policies{
		Policies: map[string]policy_engine.PolicyDocument{
			"policy-a": policyDoc,
			"policy-b": policyDoc,
		},
	})

	resp, iamErr = iama.ListPolicies(s3cfg, url.Values{})
	assert.Nil(t, iamErr)
	assert.Equal(t, 2, len(resp.ListPoliciesResult.Policies))
	for _, p := range resp.ListPoliciesResult.Policies {
		name := *p.PolicyName
		expectedId := Hash(&name)
		assert.Equal(t, expectedId, *p.PolicyId, "PolicyId should be Hash(policyName) for %s", name)
	}
}

func TestAttachUserPolicy(t *testing.T) {
	policyDoc := policy_engine.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy_engine.PolicyStatement{
			{
				Effect:   policy_engine.PolicyEffectAllow,
				Action:   policy_engine.NewStringOrStringSlice("s3:GetObject"),
				Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::*"),
			},
		},
	}
	iama := newTestIamApiServer(Policies{
		Policies: map[string]policy_engine.PolicyDocument{"my-policy": policyDoc},
	})
	s3cfg := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}},
	}

	// Success case
	values := url.Values{
		"UserName":  []string{"alice"},
		"PolicyArn": []string{"arn:aws:iam:::policy/my-policy"},
	}
	_, iamErr := iama.AttachUserPolicy(s3cfg, values)
	assert.Nil(t, iamErr)
	assert.Contains(t, s3cfg.Identities[0].PolicyNames, "my-policy")
	// Verify actions were computed from the managed policy
	assert.Greater(t, len(s3cfg.Identities[0].Actions), 0)

	// Idempotent re-attach
	_, iamErr = iama.AttachUserPolicy(s3cfg, values)
	assert.Nil(t, iamErr)
	// Should still have exactly one entry
	count := 0
	for _, name := range s3cfg.Identities[0].PolicyNames {
		if name == "my-policy" {
			count++
		}
	}
	assert.Equal(t, 1, count)

	// Policy not found
	values = url.Values{
		"UserName":  []string{"alice"},
		"PolicyArn": []string{"arn:aws:iam:::policy/nonexistent"},
	}
	_, iamErr = iama.AttachUserPolicy(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeNoSuchEntityException, iamErr.Code)

	// User not found
	values = url.Values{
		"UserName":  []string{"bob"},
		"PolicyArn": []string{"arn:aws:iam:::policy/my-policy"},
	}
	_, iamErr = iama.AttachUserPolicy(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeNoSuchEntityException, iamErr.Code)
}

// The delete of an access key or a policy that is not there is an error, and changes
// nothing. That of a policy took the actions away that the user had from elsewhere.
func TestDeleteOfWhatIsNotThere(t *testing.T) {
	document := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:Get*","Resource":"arn:aws:s3:::b/*"}]}`
	iama := newTestIamApiServer(Policies{})
	s3cfg := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{
			{Name: "alice", Actions: []string{"Read", "Write"}, Credentials: []*iam_pb.Credential{{AccessKey: "AKIATESTFAKEKEY00001"}}},
			{Name: "bob"},
		},
		Groups: []*iam_pb.Group{{Name: "group"}},
	}
	_, iamErr := iama.PutUserPolicy(s3cfg, url.Values{"UserName": {"bob"}, "PolicyName": {"p"}, "PolicyDocument": {document}})
	require.Nil(t, iamErr)
	_, iamErr = iama.PutGroupPolicy(s3cfg, url.Values{"GroupName": {"group"}, "PolicyName": {"p"}, "PolicyDocument": {document}})
	require.Nil(t, iamErr)
	before := proto.Clone(s3cfg)

	deleteUserPolicy := func(user, policy string) *IamError {
		_, err := iama.DeleteUserPolicy(s3cfg, url.Values{"UserName": {user}, "PolicyName": {policy}})
		return err
	}
	deleteGroupPolicy := func(policy string) *IamError {
		_, err := iama.DeleteGroupPolicy(s3cfg, url.Values{"GroupName": {"group"}, "PolicyName": {policy}})
		return err
	}
	deleteAccessKey := func(user, key string) *IamError {
		_, err := iama.DeleteAccessKey(s3cfg, url.Values{"UserName": {user}, "AccessKeyId": {key}})
		return err
	}
	_, listErr := iama.ListAccessKeys(s3cfg, url.Values{"UserName": {"nobody"}})
	for name, err := range map[string]*IamError{
		"policy of a user without one":  deleteUserPolicy("alice", "p"),
		"another policy of a user":      deleteUserPolicy("bob", "q"),
		"another policy of a group":     deleteGroupPolicy("q"),
		"another access key":            deleteAccessKey("alice", "AKIATESTFAKEKEY99999"),
		"access key of another user":    deleteAccessKey("bob", "AKIATESTFAKEKEY00001"),
		"access key of no user":         deleteAccessKey("nobody", "AKIATESTFAKEKEY00001"),
		"list of access keys of nobody": listErr,
	} {
		require.NotNil(t, err, name)
		require.Equal(t, iam.ErrCodeNoSuchEntityException, err.Code, name)
	}
	require.True(t, proto.Equal(before, s3cfg), "got %v", s3cfg)

	require.Nil(t, deleteUserPolicy("bob", "p"))
	require.Nil(t, deleteGroupPolicy("p"))
	require.Nil(t, deleteAccessKey("alice", "AKIATESTFAKEKEY00001"))
	require.NotNil(t, deleteUserPolicy("bob", "p"))
	require.NotNil(t, deleteGroupPolicy("p"))
	require.NotNil(t, deleteAccessKey("alice", "AKIATESTFAKEKEY00001"))
}

func TestManagedPolicyActionsPreservedAcrossInlineMutations(t *testing.T) {
	managedPolicyDoc := policy_engine.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy_engine.PolicyStatement{
			{
				Effect:   policy_engine.PolicyEffectAllow,
				Action:   policy_engine.NewStringOrStringSlice("s3:GetObject"),
				Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::*"),
			},
		},
	}
	iama := newTestIamApiServer(Policies{
		Policies: map[string]policy_engine.PolicyDocument{"my-policy": managedPolicyDoc},
	})
	s3cfg := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}},
	}

	// Attach managed policy
	_, iamErr := iama.AttachUserPolicy(s3cfg, url.Values{
		"UserName":  []string{"alice"},
		"PolicyArn": []string{"arn:aws:iam:::policy/my-policy"},
	})
	assert.Nil(t, iamErr)
	assert.Contains(t, s3cfg.Identities[0].Actions, "Read", "Managed policy should grant Read action")

	// Add an inline policy
	inlinePolicyJSON := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket-x/*"}]}`
	_, iamErr = iama.PutUserPolicy(s3cfg, url.Values{
		"UserName":       []string{"alice"},
		"PolicyName":     []string{"inline-write"},
		"PolicyDocument": []string{inlinePolicyJSON},
	})
	assert.Nil(t, iamErr)

	// Should have both managed (Read) and inline (Write:bucket-x/*) actions
	actionSet := make(map[string]bool)
	for _, a := range s3cfg.Identities[0].Actions {
		actionSet[a] = true
	}
	assert.True(t, actionSet["Read"], "Managed policy Read action should persist after PutUserPolicy")
	assert.True(t, actionSet["Write:bucket-x/*"], "Inline policy Write action should be present")

	// Delete the inline policy
	_, iamErr = iama.DeleteUserPolicy(s3cfg, url.Values{
		"UserName":   []string{"alice"},
		"PolicyName": []string{"inline-write"},
	})
	assert.Nil(t, iamErr)

	// Managed policy actions should still be present
	assert.Contains(t, s3cfg.Identities[0].PolicyNames, "my-policy", "Managed policy should still be attached")
	assert.Contains(t, s3cfg.Identities[0].Actions, "Read", "Managed policy Read action should persist after DeleteUserPolicy")
}

// The Admin action would administer IAM as well, which s3:* does not.
func TestManagedPolicyMakesNoAdminAction(t *testing.T) {
	doc := func(resource string) policy_engine.PolicyDocument {
		return policy_engine.PolicyDocument{Version: "2012-10-17", Statement: []policy_engine.PolicyStatement{{
			Effect:   policy_engine.PolicyEffectAllow,
			Action:   policy_engine.NewStringOrStringSlice("s3:*", "s3:GetObject"),
			Resource: policy_engine.NewStringOrStringSlicePtr(resource),
		}}}
	}
	policies := Policies{
		Policies:            map[string]policy_engine.PolicyDocument{"all": doc("arn:aws:s3:::*"), "one": doc("arn:aws:s3:::one")},
		GroupInlinePolicies: map[string]map[string]policy_engine.PolicyDocument{"inline": {"p": doc("arn:aws:s3:::*")}},
	}
	s3cfg := &iam_pb.S3ApiConfiguration{Groups: []*iam_pb.Group{
		{Name: "managed", Members: []string{"bob"}, PolicyNames: []string{"all"}},
		{Name: "inline", Members: []string{"carol"}},
	}}
	iama := newTestIamApiServer(policies)
	for user, attached := range map[string][]string{"alice": {"all", "one"}, "bob": {"one"}, "carol": {"one"}} {
		actions, err := computeAllActionsForUser(iama, user, &policies, &iam_pb.Identity{Name: user, PolicyNames: attached}, s3cfg)
		assert.NoError(t, err)
		assert.ElementsMatch(t, []string{"Read", "Admin:one", "Read:one"}, actions, user)
	}
}

func TestDetachUserPolicy(t *testing.T) {
	policyDoc := policy_engine.PolicyDocument{
		Version: "2012-10-17",
		Statement: []policy_engine.PolicyStatement{
			{
				Effect:   policy_engine.PolicyEffectAllow,
				Action:   policy_engine.NewStringOrStringSlice("s3:GetObject"),
				Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::*"),
			},
		},
	}
	iama := newTestIamApiServer(Policies{
		Policies: map[string]policy_engine.PolicyDocument{"my-policy": policyDoc},
	})
	s3cfg := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice", PolicyNames: []string{"my-policy"}}},
	}

	values := url.Values{
		"UserName":  []string{"alice"},
		"PolicyArn": []string{"arn:aws:iam:::policy/my-policy"},
	}
	_, iamErr := iama.DetachUserPolicy(s3cfg, values)
	assert.Nil(t, iamErr)
	assert.Empty(t, s3cfg.Identities[0].PolicyNames)

	// Detach again should fail (not attached)
	_, iamErr = iama.DetachUserPolicy(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeNoSuchEntityException, iamErr.Code)
}

func TestListAttachedUserPolicies(t *testing.T) {
	iama := newTestIamApiServer(Policies{})
	s3cfg := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice", PolicyNames: []string{"policy-a", "policy-b"}}},
	}

	values := url.Values{"UserName": []string{"alice"}}
	resp, iamErr := iama.ListAttachedUserPolicies(s3cfg, values)
	assert.Nil(t, iamErr)
	assert.Equal(t, 2, len(resp.ListAttachedUserPoliciesResult.AttachedPolicies))
	assert.Equal(t, "policy-a", *resp.ListAttachedUserPoliciesResult.AttachedPolicies[0].PolicyName)
	assert.Equal(t, "arn:aws:iam:::policy/policy-a", *resp.ListAttachedUserPoliciesResult.AttachedPolicies[0].PolicyArn)

	// User not found
	values = url.Values{"UserName": []string{"bob"}}
	_, iamErr = iama.ListAttachedUserPolicies(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeNoSuchEntityException, iamErr.Code)
}

// TestUserArnIsValid is a regression test for issue #9786: the terraform aws
// provider (>= 6.41) reads a user back after creating it and blocks until
// GetUser returns a value that passes arn.IsARN.
func TestUserArnIsValid(t *testing.T) {
	iama := newTestIamApiServer(Policies{})
	s3cfg := &iam_pb.S3ApiConfiguration{}

	createResp := iama.CreateUser(s3cfg, url.Values{"UserName": []string{"alice"}})
	assert.True(t, arn.IsARN(aws.StringValue(createResp.CreateUserResult.User.Arn)),
		"CreateUser must return a valid ARN, got %q", aws.StringValue(createResp.CreateUserResult.User.Arn))

	getResp, iamErr := iama.GetUser(s3cfg, "alice")
	assert.Nil(t, iamErr)
	assert.True(t, arn.IsARN(aws.StringValue(getResp.GetUserResult.User.Arn)),
		"GetUser must return a valid ARN, got %q", aws.StringValue(getResp.GetUserResult.User.Arn))
}

func TestCreateAccessKeyWithCallerSuppliedKeys(t *testing.T) {
	iama := newTestIamApiServer(Policies{})
	s3cfg := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}},
	}
	values := url.Values{
		"UserName":        []string{"alice"},
		"AccessKeyId":     []string{"myappkey"},
		"SecretAccessKey": []string{"mysecret1234"},
	}
	resp, iamErr := iama.CreateAccessKey(s3cfg, values)
	assert.Nil(t, iamErr)
	assert.Equal(t, "myappkey", *resp.CreateAccessKeyResult.AccessKey.AccessKeyId)
	assert.Equal(t, "mysecret1234", *resp.CreateAccessKeyResult.AccessKey.SecretAccessKey)
	assert.Equal(t, "alice", *resp.CreateAccessKeyResult.AccessKey.UserName)
	assert.Equal(t, "myappkey", s3cfg.Identities[0].Credentials[0].AccessKey)
	assert.Equal(t, "mysecret1234", s3cfg.Identities[0].Credentials[0].SecretKey)
}

func TestCreateAccessKeyRandomGeneration(t *testing.T) {
	iama := newTestIamApiServer(Policies{})
	s3cfg := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}},
	}
	values := url.Values{
		"UserName": []string{"alice"},
	}
	resp, iamErr := iama.CreateAccessKey(s3cfg, values)
	assert.Nil(t, iamErr)
	assert.NotEmpty(t, *resp.CreateAccessKeyResult.AccessKey.AccessKeyId)
	assert.NotEmpty(t, *resp.CreateAccessKeyResult.AccessKey.SecretAccessKey)
	assert.Len(t, s3cfg.Identities[0].Credentials, 1)
}

func TestCreateAccessKeyRejectsWeakKeys(t *testing.T) {
	iama := newTestIamApiServer(Policies{})
	s3cfg := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}},
	}
	// Too short
	values := url.Values{
		"UserName":        []string{"alice"},
		"AccessKeyId":     []string{"ab"},
		"SecretAccessKey": []string{"validsecret1"},
	}
	_, iamErr := iama.CreateAccessKey(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)

	// Short secret
	values = url.Values{
		"UserName":        []string{"alice"},
		"AccessKeyId":     []string{"validkey"},
		"SecretAccessKey": []string{"short"},
	}
	_, iamErr = iama.CreateAccessKey(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)

	// SigV4 delimiters
	values = url.Values{
		"UserName":        []string{"alice"},
		"AccessKeyId":     []string{"foo/bar=baz"},
		"SecretAccessKey": []string{"validsecret1"},
	}
	_, iamErr = iama.CreateAccessKey(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)
}

func TestCreateAccessKeyRejectsCollision(t *testing.T) {
	iama := newTestIamApiServer(Policies{})
	// Use a distinctive owner name ("ownerAlpha") that shares no substring
	// with the expected error message so the leak assertion is meaningful.
	const ownerName = "ownerAlpha"

	t.Run("identity credential", func(t *testing.T) {
		s3cfg := &iam_pb.S3ApiConfiguration{
			Identities: []*iam_pb.Identity{
				{
					Name: ownerName,
					Credentials: []*iam_pb.Credential{
						{AccessKey: "takenkey", SecretKey: "existingsecret"},
					},
				},
				{Name: "newuser"},
			},
		}
		values := url.Values{
			"UserName":        []string{"newuser"},
			"AccessKeyId":     []string{"takenkey"},
			"SecretAccessKey": []string{"newsecret123"},
		}
		_, iamErr := iama.CreateAccessKey(s3cfg, values)
		assert.NotNil(t, iamErr)
		assert.Equal(t, iam.ErrCodeEntityAlreadyExistsException, iamErr.Code)
		assert.NotContains(t, iamErr.Error.Error(), ownerName, "should not leak owner name")
		assert.Len(t, s3cfg.Identities[1].Credentials, 0)
	})

	t.Run("service account credential", func(t *testing.T) {
		const saId = "svcAlpha"
		s3cfg := &iam_pb.S3ApiConfiguration{
			Identities: []*iam_pb.Identity{
				{Name: "newuser"},
			},
			ServiceAccounts: []*iam_pb.ServiceAccount{
				{
					Id:         saId,
					Credential: &iam_pb.Credential{AccessKey: "takenkey", SecretKey: "existingsecret"},
				},
			},
		}
		values := url.Values{
			"UserName":        []string{"newuser"},
			"AccessKeyId":     []string{"takenkey"},
			"SecretAccessKey": []string{"newsecret123"},
		}
		_, iamErr := iama.CreateAccessKey(s3cfg, values)
		assert.NotNil(t, iamErr)
		assert.Equal(t, iam.ErrCodeEntityAlreadyExistsException, iamErr.Code)
		assert.NotContains(t, iamErr.Error.Error(), saId, "should not leak owner id")
		// The service account's existing credential must be untouched, and
		// no new credential should be attached to the identity.
		assert.Equal(t, "takenkey", s3cfg.ServiceAccounts[0].Credential.AccessKey)
		assert.Equal(t, "existingsecret", s3cfg.ServiceAccounts[0].Credential.SecretKey)
		assert.Len(t, s3cfg.Identities[0].Credentials, 0)
	})
}

func TestCreateAccessKeyBoundary(t *testing.T) {
	iama := newTestIamApiServer(Policies{})
	s3cfg := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}},
	}
	// Exactly 4 chars - should pass
	values := url.Values{
		"UserName":        []string{"alice"},
		"AccessKeyId":     []string{"abcd"},
		"SecretAccessKey": []string{"secretkey123"},
	}
	resp, iamErr := iama.CreateAccessKey(s3cfg, values)
	assert.Nil(t, iamErr)
	assert.Equal(t, "abcd", *resp.CreateAccessKeyResult.AccessKey.AccessKeyId)

	// Exactly 3 chars - should fail
	s3cfg.Identities[0].Credentials = nil
	values = url.Values{
		"UserName":        []string{"alice"},
		"AccessKeyId":     []string{"abc"},
		"SecretAccessKey": []string{"secretkey123"},
	}
	_, iamErr = iama.CreateAccessKey(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)

	// Exactly 128 chars - should pass
	s3cfg.Identities[0].Credentials = nil
	ak128 := strings.Repeat("a", 128)
	sk128 := strings.Repeat("s", 128)
	values = url.Values{
		"UserName":        []string{"alice"},
		"AccessKeyId":     []string{ak128},
		"SecretAccessKey": []string{sk128},
	}
	resp, iamErr = iama.CreateAccessKey(s3cfg, values)
	assert.Nil(t, iamErr)
	assert.Equal(t, ak128, *resp.CreateAccessKeyResult.AccessKey.AccessKeyId)
	assert.Equal(t, sk128, *resp.CreateAccessKeyResult.AccessKey.SecretAccessKey)

	// 129 chars AccessKeyId - should fail
	s3cfg.Identities[0].Credentials = nil
	values = url.Values{
		"UserName":        []string{"alice"},
		"AccessKeyId":     []string{strings.Repeat("a", 129)},
		"SecretAccessKey": []string{sk128},
	}
	_, iamErr = iama.CreateAccessKey(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)

	// 7-char SecretAccessKey - should fail
	s3cfg.Identities[0].Credentials = nil
	values = url.Values{
		"UserName":        []string{"alice"},
		"AccessKeyId":     []string{"validkey"},
		"SecretAccessKey": []string{"1234567"},
	}
	_, iamErr = iama.CreateAccessKey(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)

	// Exactly 8-char SecretAccessKey - should pass (lower boundary)
	s3cfg.Identities[0].Credentials = nil
	values = url.Values{
		"UserName":        []string{"alice"},
		"AccessKeyId":     []string{"validkey"},
		"SecretAccessKey": []string{"12345678"},
	}
	resp, iamErr = iama.CreateAccessKey(s3cfg, values)
	assert.Nil(t, iamErr)
	assert.Equal(t, "12345678", *resp.CreateAccessKeyResult.AccessKey.SecretAccessKey)

	// 129-char SecretAccessKey - should fail
	s3cfg.Identities[0].Credentials = nil
	values = url.Values{
		"UserName":        []string{"alice"},
		"AccessKeyId":     []string{"validkey"},
		"SecretAccessKey": []string{strings.Repeat("s", 129)},
	}
	_, iamErr = iama.CreateAccessKey(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)
}

func TestCreateAccessKeyRejectsPartialSupply(t *testing.T) {
	iama := newTestIamApiServer(Policies{})
	s3cfg := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}},
	}
	// AccessKeyId supplied, SecretAccessKey omitted
	values := url.Values{
		"UserName":    []string{"alice"},
		"AccessKeyId": []string{"myappkey"},
	}
	_, iamErr := iama.CreateAccessKey(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)
	assert.Len(t, s3cfg.Identities[0].Credentials, 0)

	// SecretAccessKey supplied, AccessKeyId omitted
	values = url.Values{
		"UserName":        []string{"alice"},
		"SecretAccessKey": []string{"secretkey123"},
	}
	_, iamErr = iama.CreateAccessKey(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)
	assert.Len(t, s3cfg.Identities[0].Credentials, 0)

	// Partial supply wins over collision: only AccessKeyId supplied, and
	// it matches an existing credential. We must see InvalidInput, not
	// EntityAlreadyExists — the both-or-none rule is more fundamental.
	s3cfg = &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{
			{
				Name: "ownerAlpha",
				Credentials: []*iam_pb.Credential{
					{AccessKey: "takenkey", SecretKey: "s"},
				},
			},
			{Name: "alice"},
		},
	}
	values = url.Values{
		"UserName":    []string{"alice"},
		"AccessKeyId": []string{"takenkey"},
	}
	_, iamErr = iama.CreateAccessKey(s3cfg, values)
	assert.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code)
}

// The documents read the same with and without the URL decoding that clients of
// IAM do.
func TestPolicyDocumentsSurviveURLDecoding(t *testing.T) {
	const resource = "arn:aws:s3:::b/c++ 50%25/*"
	s3cfg := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{Name: "alice"}}, Groups: []*iam_pb.Group{{Name: "g"}}}
	iama := &IamApiServer{s3ApiConfig: &mockIamS3ApiConfig{}}
	values := url.Values{"UserName": {"alice"}, "GroupName": {"g"}, "PolicyName": {"p"},
		"PolicyDocument": {`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["` + resource + `"]}]}`}}
	_, iamErr := iama.PutUserPolicy(s3cfg, values)
	assert.Nil(t, iamErr)
	user, iamErr := iama.GetUserPolicy(s3cfg, values)
	assert.Nil(t, iamErr)
	_, iamErr = iama.PutGroupPolicy(s3cfg, values)
	assert.Nil(t, iamErr)
	group, iamErr := iama.GetGroupPolicy(s3cfg, values)
	assert.Nil(t, iamErr)

	for name, document := range map[string]string{
		"GetUserPolicy":  user.GetUserPolicyResult.PolicyDocument,
		"GetGroupPolicy": group.GetGroupPolicyResult.PolicyDocument,
	} {
		decoded, err := url.QueryUnescape(document)
		assert.NoError(t, err, name)
		for _, text := range []string{document, decoded} {
			var got policy_engine.PolicyDocument
			assert.NoError(t, json.Unmarshal([]byte(text), &got), name)
			assert.Equal(t, []string{resource}, got.Statement[0].Resource.Strings(), name)
		}
	}
}
