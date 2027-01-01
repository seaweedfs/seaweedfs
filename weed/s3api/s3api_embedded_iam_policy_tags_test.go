package s3api

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	iamlib "github.com/seaweedfs/seaweedfs/weed/iam"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const taggedPolicyArn = "arn:aws:iam::000000000000:policy/read"

// policyAction sends an action on the policy "read" to the API.
func policyAction(api *EmbeddedIamApi, action string, params ...string) (any, *iamError) {
	values := url.Values{"Action": {action}}
	if action == "CreatePolicy" {
		values.Set("PolicyName", "read")
		values.Set("PolicyDocument", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}`)
	} else {
		values.Set("PolicyArn", taggedPolicyArn)
	}
	for i := 0; i < len(params); i += 2 {
		values.Set(params[i], params[i+1])
	}
	return api.ExecuteAction(context.Background(), values, false, "")
}

func TestPolicyDescriptionAndTags(t *testing.T) {
	s3a := newTestS3ApiServerWithMemoryIAM(t, nil)
	api := NewEmbeddedIamApi(s3a.iam.credentialManager, s3a.iam, false)
	do := func(action string, params ...string) any {
		t.Helper()
		resp, iamErr := policyAction(api, action, params...)
		require.Nil(t, iamErr, "%s %v", action, iamErr)
		return resp
	}
	refused := func(code, action string, params ...string) {
		t.Helper()
		_, iamErr := policyAction(api, action, params...)
		require.NotNil(t, iamErr, action)
		assert.Equal(t, code, iamErr.Code, "%s %v", action, iamErr.Error)
	}
	tag := func(key, value string) *iamlib.IAMTag { return &iamlib.IAMTag{Key: key, Value: value} }
	// The list is sorted by key. GetPolicy has the order in which the tags were added.
	expect := func(tags iamlib.IAMTags, sorted ...*iamlib.IAMTag) {
		t.Helper()
		policy := do("GetPolicy").(*iamlib.GetPolicyResponse).GetPolicyResult.Policy
		assert.Equal(t, "may read", aws.StringValue(policy.Description))
		assert.Equal(t, tags, policy.Tags)
		assert.Equal(t, sorted, do("ListPolicyTags").(*iamlib.ListPolicyTagsResponse).ListPolicyTagsResult.Tags)
	}
	answer := func(action string, params ...string) string {
		t.Helper()
		text, err := xml.Marshal(do(action, params...))
		require.NoError(t, err)
		return string(text)
	}

	for _, action := range []string{"ListPolicyTags", "TagPolicy", "UntagPolicy"} {
		refused(iam.ErrCodeNoSuchEntityException, action, "Tags.member.1.Key", "a", "Tags.member.1.Value", "b", "TagKeys.member.1", "a")
	}

	// As in AWS, the answer to CreatePolicy has the tags, but not the description.
	created := do("CreatePolicy", "Description", "may read", "Tags.member.1.Key", "team", "Tags.member.1.Value", "a b",
		"Tags.member.2.Key", "env", "Tags.member.2.Value", "").(*iamlib.CreatePolicyResponse).CreatePolicyResult.Policy
	assert.Nil(t, created.Description)
	assert.Equal(t, iamlib.IAMTags{tag("team", "a b"), tag("env", "")}, created.Tags)
	expect(iamlib.IAMTags{tag("team", "a b"), tag("env", "")}, tag("env", ""), tag("team", "a b"))

	do("TagPolicy", "Tags.member.1.Key", "env", "Tags.member.1.Value", "prod", "Tags.member.2.Key", "owner", "Tags.member.2.Value", "x")
	expect(iamlib.IAMTags{tag("team", "a b"), tag("env", "prod"), tag("owner", "x")}, tag("env", "prod"), tag("owner", "x"), tag("team", "a b"))
	do("CreatePolicyVersion", "SetAsDefault", "true", "PolicyDocument", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*"}]}`)
	do("UntagPolicy", "TagKeys.member.1", "team", "TagKeys.member.2", "not there")
	expect(iamlib.IAMTags{tag("env", "prod"), tag("owner", "x")}, tag("env", "prod"), tag("owner", "x"))
	assert.Contains(t, answer("GetPolicyVersion", "VersionId", "v1"), "s3:PutObject")

	// As in AWS, a list of policies has neither, and a list of no tags is empty.
	assert.NotContains(t, answer("ListPolicies"), "<Tags>")
	assert.NotContains(t, answer("ListPolicies"), "<Description>")
	assert.Contains(t, answer("GetPolicy"), "<Tags><member><Key>env</Key><Value>prod</Value></member><member><Key>owner</Key><Value>x</Value></member></Tags>")
	do("UntagPolicy", "TagKeys.member.1", "env", "TagKeys.member.2", "owner")
	assert.NotContains(t, answer("GetPolicy"), "<Tags>")
	assert.Contains(t, answer("ListPolicyTags"), "<Tags></Tags>")

	// The limit counts the tags of the policy, not those of the request.
	for i := range MaxTagsPerPolicy {
		do("TagPolicy", "Tags.member.1.Key", fmt.Sprintf("key%d", i), "Tags.member.1.Value", "v")
	}
	refused(iam.ErrCodeLimitExceededException, "TagPolicy", "Tags.member.1.Key", "one more", "Tags.member.1.Value", "v")
	do("TagPolicy", "Tags.member.1.Key", "key1", "Tags.member.1.Value", "changed")
	assert.Len(t, do("ListPolicyTags").(*iamlib.ListPolicyTagsResponse).ListPolicyTagsResult.Tags, MaxTagsPerPolicy)

	// A new policy of the same name starts without them.
	do("DeletePolicy")
	do("CreatePolicy")
	assert.NotContains(t, answer("GetPolicy"), "<Tags>")
	assert.NotContains(t, answer("GetPolicy"), "<Description>")
}

func TestPolicyDescriptionAndTagsRefused(t *testing.T) {
	s3a := newTestS3ApiServerWithMemoryIAM(t, nil)
	api := NewEmbeddedIamApi(s3a.iam.credentialManager, s3a.iam, false)
	tooMany := []string{}
	for i := range MaxTagsPerPolicy + 1 {
		tooMany = append(tooMany, fmt.Sprintf("Tags.member.%d.Key", i+1), fmt.Sprintf("key%d", i), fmt.Sprintf("Tags.member.%d.Value", i+1), "v")
	}
	for _, tt := range []struct {
		name, code string
		params     []string
	}{
		{"a long description", "ValidationError", []string{"Description", strings.Repeat("é", MaxDescriptionLength+1)}},
		{"many tags", iam.ErrCodeLimitExceededException, tooMany},
		{"a tag twice", iam.ErrCodeInvalidInputException, []string{"Tags.member.1.Key", "a", "Tags.member.2.Key", "a"}},
	} {
		_, iamErr := policyAction(api, "CreatePolicy", tt.params...)
		require.NotNil(t, iamErr, tt.name)
		assert.Equal(t, tt.code, iamErr.Code, tt.name)
		_, iamErr = policyAction(api, "GetPolicy")
		require.NotNil(t, iamErr, tt.name)
		assert.Equal(t, iam.ErrCodeNoSuchEntityException, iamErr.Code, "nothing is created")
	}
	_, iamErr := policyAction(api, "CreatePolicy", "Description", strings.Repeat("é", MaxDescriptionLength))
	assert.Nil(t, iamErr, "the limit counts characters")
	for _, action := range []string{"TagPolicy", "UntagPolicy"} {
		_, iamErr = policyAction(api, action)
		require.NotNil(t, iamErr, action)
		assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code, "%s without a tag", action)
	}
}

// storeWithoutPolicyDetails hides that the memory store keeps the details of policies.
type storeWithoutPolicyDetails struct{ credential.CredentialStore }

func TestPolicyTagsWithAStoreThatDoesNotKeepThem(t *testing.T) {
	s3a := newTestS3ApiServerWithMemoryIAM(t, nil)
	s3a.iam.credentialManager.Store = storeWithoutPolicyDetails{s3a.iam.credentialManager.Store}
	api := NewEmbeddedIamApi(s3a.iam.credentialManager, s3a.iam, false)

	_, iamErr := policyAction(api, "CreatePolicy", "Description", "may read")
	require.Nil(t, iamErr)
	_, iamErr = policyAction(api, "GetPolicy")
	require.Nil(t, iamErr)
	_, iamErr = policyAction(api, "ListPolicyTags")
	require.Nil(t, iamErr)
	_, iamErr = policyAction(api, "TagPolicy", "Tags.member.1.Key", "a", "Tags.member.1.Value", "b")
	require.NotNil(t, iamErr)
	assert.ErrorIs(t, iamErr.Error, credential.ErrPolicyDetailsNotKept)

	_, iamErr = policyAction(api, "DeletePolicy")
	require.Nil(t, iamErr)
	for _, action := range []string{"ListPolicyTags", "TagPolicy"} {
		_, iamErr = policyAction(api, action, "Tags.member.1.Key", "a", "Tags.member.1.Value", "b")
		require.NotNil(t, iamErr, action)
		assert.Equal(t, iam.ErrCodeNoSuchEntityException, iamErr.Code, action)
	}
}

// Policies get and lose their tags under the conditions that there are for users and roles.
func TestAuthorizeIamActionForTagsOfPolicies(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	for name, statements := range map[string]string{
		"CreateOnly": `{"Effect":"Allow","Action":"iam:CreatePolicy","Resource":"*"}`,
		"TagButNotProd": `{"Effect":"Allow","Action":["iam:CreatePolicy","iam:TagPolicy","iam:UntagPolicy"],"Resource":"*"},` +
			`{"Effect":"Deny","Action":"iam:TagPolicy","Resource":"*","Condition":{"StringEquals":{"aws:RequestTag/env":"prod"}}},` +
			`{"Effect":"Deny","Action":"iam:UntagPolicy","Resource":"*","Condition":{"ForAnyValue:StringEquals":{"aws:TagKeys":["owner"]}}}`,
		"ReadOnly": `{"Effect":"Allow","Action":"iam:*Policy*","Resource":"arn:aws:iam::*:policy/read"}`,
		"NotRead":  `{"Effect":"Allow","Action":"iam:*","Resource":"*"},{"Effect":"Deny","Action":["iam:TagPolicy","iam:UntagPolicy","iam:ListPolicyTags"],"Resource":"arn:aws:iam::*:policy/read"}`,
	} {
		require.NoError(t, iam.PutPolicy(name, `{"Version":"2012-10-17","Statement":[`+statements+`]}`))
	}
	authorize := func(policyName, action, name, parameter, value string) s3err.ErrorCode {
		form := url.Values{"Action": {action}}
		if action == "CreatePolicy" {
			form.Set("PolicyName", name)
		} else {
			form.Set("PolicyArn", "arn:aws:iam::000000000000:policy/"+name)
		}
		if parameter == "env" {
			form.Set("Tags.member.1.Key", "env")
			form.Set("Tags.member.1.Value", value)
		} else if parameter != "" {
			form.Set("TagKeys.member.1", value)
		}
		return iam.AuthorizeIamAction(iamFormRequest(t, form), &Identity{Name: "operator", PolicyNames: []string{policyName}}, action, "")
	}

	assert.Equal(t, s3err.ErrNone, authorize("CreateOnly", "CreatePolicy", "read", "", ""))
	assert.Equal(t, s3err.ErrAccessDenied, authorize("CreateOnly", "CreatePolicy", "read", "env", "dev"), "tags need iam:TagPolicy")
	assert.Equal(t, s3err.ErrNone, authorize("TagButNotProd", "CreatePolicy", "read", "env", "dev"))
	assert.Equal(t, s3err.ErrAccessDenied, authorize("TagButNotProd", "CreatePolicy", "read", "env", "prod"))
	assert.Equal(t, s3err.ErrNone, authorize("TagButNotProd", "TagPolicy", "read", "env", "dev"))
	assert.Equal(t, s3err.ErrAccessDenied, authorize("TagButNotProd", "TagPolicy", "read", "env", "prod"))
	assert.Equal(t, s3err.ErrNone, authorize("TagButNotProd", "UntagPolicy", "read", "key", "env"))
	assert.Equal(t, s3err.ErrAccessDenied, authorize("TagButNotProd", "UntagPolicy", "read", "key", "owner"))
	// The tags of a new policy are for that one, also if the request names another.
	form := url.Values{"Action": {"CreatePolicy"}, "PolicyName": {"read"}, "PolicyArn": {"arn:aws:iam::000000000000:policy/write"}, "Tags.member.1.Key": {"env"}, "Tags.member.1.Value": {"dev"}}
	assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(iamFormRequest(t, form), &Identity{Name: "operator", PolicyNames: []string{"NotRead"}}, "CreatePolicy", ""))
	for policyName, want := range map[string]map[string]s3err.ErrorCode{
		"ReadOnly": {"read": s3err.ErrNone, "write": s3err.ErrAccessDenied},
		"NotRead":  {"read": s3err.ErrAccessDenied, "write": s3err.ErrNone},
	} {
		for name, code := range want {
			assert.Equal(t, code, authorize(policyName, "CreatePolicy", name, "env", "dev"), "%s create %s", policyName, name)
			assert.Equal(t, code, authorize(policyName, "TagPolicy", name, "env", "dev"), "%s tag %s", policyName, name)
			assert.Equal(t, code, authorize(policyName, "UntagPolicy", name, "key", "env"), "%s untag %s", policyName, name)
			assert.Equal(t, code, authorize(policyName, "ListPolicyTags", name, "", ""), "%s list %s", policyName, name)
		}
	}
}
