package s3api

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/service/iam"
	iamlib "github.com/seaweedfs/seaweedfs/weed/iam"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const spiffeTrustPolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` +
	`"Principal":{"Federated":"https://oidc.example"},"Action":["sts:AssumeRoleWithWebIdentity"],` +
	`"Condition":{"StringEquals":{"oidc:sub":"spiffe://example.org/ns/app/sa/app"}}}]}`

const readBucketDocument = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}`

func roleAction(t *testing.T, api *EmbeddedIamApiForTest, params map[string]string) (iamlib.RequestIDSetter, *iamError) {
	t.Helper()
	values := url.Values{}
	for k, v := range params {
		values.Set(k, v)
	}
	return api.ExecuteAction(context.Background(), values, true, "role-test")
}

func requireIamCode(t *testing.T, iamErr *iamError, code string) {
	t.Helper()
	require.NotNil(t, iamErr, "expected %s", code)
	assert.Equal(t, code, iamErr.Code, "error: %v", iamErr.Error)
}

func newRoleTestAPI(t *testing.T) (*EmbeddedIamApiForTest, *integration.IAMManager) {
	t.Helper()
	api, mgr := newOIDCTestAPI(t)
	doc := policy_engine.PolicyDocument{Version: "2012-10-17", Statement: []policy_engine.PolicyStatement{{
		Effect:   policy_engine.PolicyEffectAllow,
		Action:   policy_engine.NewStringOrStringSlice("s3:GetObject"),
		Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::bucket/*"),
	}}}
	// The first load of the configuration replaces what is in the store with mockConfig.
	require.NoError(t, api.GetS3ApiConfiguration(&iam_pb.S3ApiConfiguration{}))
	require.NoError(t, api.credentialManager.CreatePolicy(context.Background(), "read-bucket", doc))
	return api, mgr
}

func TestRoleLifecycle(t *testing.T) {
	api, mgr := newRoleTestAPI(t)

	resp, iamErr := roleAction(t, api, map[string]string{
		"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy,
		"Description": "app runtime", "MaxSessionDuration": "3600",
	})
	require.Nil(t, iamErr)
	created := resp.(*iamlib.CreateRoleResponse).CreateRoleResult.Role
	assert.Equal(t, "arn:aws:iam:::role/app", created.Arn)
	assert.NotEmpty(t, created.RoleId)
	assert.NotEmpty(t, created.CreateDate)
	decoded, err := url.PathUnescape(created.AssumeRolePolicyDocument)
	require.NoError(t, err)
	assert.Contains(t, decoded, "spiffe://example.org/ns/app/sa/app")

	// The role is the one STS evaluates.
	stored, err := mgr.GetRole(context.Background(), "app")
	require.NoError(t, err)
	assert.Equal(t, "https://oidc.example", stored.TrustPolicy.Statement[0].Principal.(map[string]interface{})["Federated"])

	_, iamErr = roleAction(t, api, map[string]string{"Action": actionAttachRolePolicy, "RoleName": "app", "PolicyArn": "arn:aws:iam:::policy/read-bucket"})
	require.Nil(t, iamErr)
	resp, iamErr = roleAction(t, api, map[string]string{"Action": actionListAttachedRolePolicies, "RoleName": "app"})
	require.Nil(t, iamErr)
	attached := resp.(*iamlib.ListAttachedRolePoliciesResponse).ListAttachedRolePoliciesResult.AttachedPolicies
	require.Len(t, attached, 1)
	assert.Equal(t, "read-bucket", attached[0].PolicyName)

	// terraform reads the first after creating a role and the second before deleting it
	resp, iamErr = roleAction(t, api, map[string]string{"Action": actionListRolePolicies, "RoleName": "app"})
	require.Nil(t, iamErr)
	assert.Empty(t, resp.(*iamlib.ListRolePoliciesResponse).ListRolePoliciesResult.PolicyNames)
	resp, iamErr = roleAction(t, api, map[string]string{"Action": actionListInstanceProfilesForRole, "RoleName": "app"})
	require.Nil(t, iamErr)
	assert.Empty(t, resp.(*iamlib.ListInstanceProfilesForRoleResponse).ListInstanceProfilesForRoleResult.InstanceProfiles)

	_, iamErr = roleAction(t, api, map[string]string{"Action": actionDeleteRole, "RoleName": "app"})
	requireIamCode(t, iamErr, iam.ErrCodeDeleteConflictException)

	_, iamErr = roleAction(t, api, map[string]string{"Action": actionDetachRolePolicy, "RoleName": "app", "PolicyArn": "arn:aws:iam:::policy/read-bucket"})
	require.Nil(t, iamErr)
	_, iamErr = roleAction(t, api, map[string]string{"Action": actionDeleteRole, "RoleName": "app"})
	require.Nil(t, iamErr)
	_, iamErr = roleAction(t, api, map[string]string{"Action": actionGetRole, "RoleName": "app"})
	requireIamCode(t, iamErr, iam.ErrCodeNoSuchEntityException)
}

func TestRoleInlinePolicyLifecycle(t *testing.T) {
	api, mgr := newRoleTestAPI(t)
	do := func(action string, params ...string) (iamlib.RequestIDSetter, *iamError) {
		t.Helper()
		values := map[string]string{"Action": action, "RoleName": "app"}
		for i := 0; i < len(params); i += 2 {
			values[params[i]] = params[i+1]
		}
		return roleAction(t, api, values)
	}
	names := func() []string {
		t.Helper()
		resp, iamErr := do(actionListRolePolicies)
		require.Nil(t, iamErr)
		return resp.(*iamlib.ListRolePoliciesResponse).ListRolePoliciesResult.PolicyNames
	}
	document := func(name string) string {
		t.Helper()
		resp, iamErr := do(actionGetRolePolicy, "PolicyName", name)
		require.Nil(t, iamErr)
		result := resp.(*iamlib.GetRolePolicyResponse).GetRolePolicyResult
		assert.Equal(t, "app", result.RoleName)
		assert.Equal(t, name, result.PolicyName)
		decoded, err := url.QueryUnescape(result.PolicyDocument)
		require.NoError(t, err)
		return decoded
	}
	allow := func(action, resource string) string {
		return fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":[%q],"Resource":[%q]}]}`, action, resource)
	}
	_, iamErr := do(actionCreateRole, "AssumeRolePolicyDocument", spiffeTrustPolicy)
	require.Nil(t, iamErr)
	assert.Empty(t, names())

	_, iamErr = do(actionPutRolePolicy, "PolicyName", "write", "PolicyDocument", allow("s3:PutObject", "arn:aws:s3:::bucket/*"))
	require.Nil(t, iamErr)
	_, iamErr = do(actionPutRolePolicy, "PolicyName", "read", "PolicyDocument", allow("s3:GetObject", "arn:aws:s3:::bucket/a+b 100%/*"))
	require.Nil(t, iamErr)
	assert.Equal(t, []string{"read", "write"}, names())
	assert.JSONEq(t, allow("s3:GetObject", "arn:aws:s3:::bucket/a+b 100%/*"), document("read"))

	// The role is the one that requests are evaluated with, and a policy of the
	// same name replaces the one before.
	may := func(action string) bool {
		t.Helper()
		allowed, err := mgr.IsActionAllowed(context.Background(), &integration.ActionRequest{
			Principal: "arn:aws:sts::111122223333:assumed-role/app/session", Action: action, Resource: "arn:aws:s3:::bucket/key",
		})
		require.NoError(t, err)
		return allowed
	}
	assert.True(t, may("s3:PutObject"))
	assert.False(t, may("s3:DeleteObject"))
	_, iamErr = do(actionPutRolePolicy, "PolicyName", "write", "PolicyDocument", allow("s3:DeleteObject", "*"))
	require.Nil(t, iamErr)
	assert.False(t, may("s3:PutObject"))
	assert.True(t, may("s3:DeleteObject"))

	_, iamErr = do(actionDeleteRole)
	requireIamCode(t, iamErr, iam.ErrCodeDeleteConflictException)
	for _, name := range []string{"read", "write"} {
		_, iamErr = do(actionDeleteRolePolicy, "PolicyName", name)
		require.Nil(t, iamErr)
		_, iamErr = do(actionDeleteRolePolicy, "PolicyName", name)
		requireIamCode(t, iamErr, iam.ErrCodeNoSuchEntityException)
		_, iamErr = do(actionGetRolePolicy, "PolicyName", name)
		requireIamCode(t, iamErr, iam.ErrCodeNoSuchEntityException)
	}
	assert.False(t, may("s3:DeleteObject"))
	_, iamErr = do(actionDeleteRole)
	require.Nil(t, iamErr)
}

func TestPutRolePolicyStopsAtTheSizeQuota(t *testing.T) {
	api, _ := newRoleTestAPI(t)
	_, iamErr := roleAction(t, api, map[string]string{"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy})
	require.Nil(t, iamErr)
	put := func(name string, length int) *iamError {
		document := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::` + strings.Repeat("a", length) + `"}]}`
		_, iamErr := roleAction(t, api, map[string]string{"Action": actionPutRolePolicy, "RoleName": "app", "PolicyName": name, "PolicyDocument": document})
		return iamErr
	}
	require.Nil(t, put("one", 5000))
	require.Nil(t, put("two", 5000))
	requireIamCode(t, put("three", 5000), iam.ErrCodeLimitExceededException)
	requireIamCode(t, put("two", 6000), iam.ErrCodeLimitExceededException)
	require.Nil(t, put("two", 100), "a policy counts once when it is replaced")
	require.Nil(t, put("three", 4000))
	for _, name := range []string{"one", "two", "three"} {
		_, iamErr := roleAction(t, api, map[string]string{"Action": actionDeleteRolePolicy, "RoleName": "app", "PolicyName": name})
		require.Nil(t, iamErr)
	}

	// The characters count, not the bytes that they are stored as.
	characters := func(fill string, count int) string {
		document := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/"}]}`
		return strings.Replace(document, `b/"`, "b/"+strings.Repeat(fill, count-len(document))+`"`, 1)
	}
	for _, fill := range []string{"a", "&", "<", "ü"} {
		for count, code := range map[int]string{integration.MaxInlinePolicySizePerRole: "", integration.MaxInlinePolicySizePerRole + 1: iam.ErrCodeLimitExceededException} {
			document := strings.Replace(characters(fill, count), `:[{`, ": [\n  {", 1)
			_, iamErr := roleAction(t, api, map[string]string{"Action": actionPutRolePolicy, "RoleName": "app", "PolicyName": "p", "PolicyDocument": document})
			if code == "" {
				require.Nil(t, iamErr, "%d characters with %s", count, fill)
			} else {
				requireIamCode(t, iamErr, code)
			}
		}
	}
}

func TestUpdateAssumeRolePolicyReplacesTheTrustPolicy(t *testing.T) {
	api, mgr := newRoleTestAPI(t)
	_, iamErr := roleAction(t, api, map[string]string{"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy})
	require.Nil(t, iamErr)

	updated := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Federated":"https://other.example"},"Action":["sts:AssumeRoleWithWebIdentity"]}]}`
	_, iamErr = roleAction(t, api, map[string]string{"Action": actionUpdateAssumeRolePolicy, "RoleName": "app", "PolicyDocument": updated})
	require.Nil(t, iamErr)
	stored, err := mgr.GetRole(context.Background(), "app")
	require.NoError(t, err)
	assert.Equal(t, "https://other.example", stored.TrustPolicy.Statement[0].Principal.(map[string]interface{})["Federated"])
}

func TestRoleActionsRefuseWhatTheyCannotHonour(t *testing.T) {
	api, _ := newRoleTestAPI(t)
	_, iamErr := roleAction(t, api, map[string]string{"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy})
	require.Nil(t, iamErr)

	cases := []struct {
		name   string
		params map[string]string
		code   string
	}{
		{"duplicate", map[string]string{"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy}, iam.ErrCodeEntityAlreadyExistsException},
		{"no trust policy", map[string]string{"Action": actionCreateRole, "RoleName": "b"}, iam.ErrCodeInvalidInputException},
		{"malformed trust policy", map[string]string{"Action": actionCreateRole, "RoleName": "b", "AssumeRolePolicyDocument": "{"}, iam.ErrCodeMalformedPolicyDocumentException},
		{"trust policy with a misspelt condition", map[string]string{"Action": actionCreateRole, "RoleName": "b", "AssumeRolePolicyDocument": strings.Replace(spiffeTrustPolicy, `"Condition"`, `"Conditions"`, 1)}, iam.ErrCodeMalformedPolicyDocumentException},
		{"path", map[string]string{"Action": actionCreateRole, "RoleName": "b", "Path": "/team/", "AssumeRolePolicyDocument": spiffeTrustPolicy}, iam.ErrCodeInvalidInputException},
		{"tag without a key", map[string]string{"Action": actionCreateRole, "RoleName": "b", "Tags.member.1.Value": "v", "AssumeRolePolicyDocument": spiffeTrustPolicy}, iam.ErrCodeInvalidInputException},
		{"tag key twice", map[string]string{"Action": actionTagRole, "RoleName": "app", "Tags.member.1.Key": "k", "Tags.member.2.Key": "k"}, iam.ErrCodeInvalidInputException},
		{"no tag to add", map[string]string{"Action": actionTagRole, "RoleName": "app"}, iam.ErrCodeInvalidInputException},
		{"no tag to remove", map[string]string{"Action": actionUntagRole, "RoleName": "app"}, iam.ErrCodeInvalidInputException},
		{"tag for a missing role", map[string]string{"Action": actionTagRole, "RoleName": "nope", "Tags.member.1.Key": "k"}, iam.ErrCodeNoSuchEntityException},
		{"untag a missing role", map[string]string{"Action": actionUntagRole, "RoleName": "nope", "TagKeys.member.1": "k"}, iam.ErrCodeNoSuchEntityException},
		{"tags of a missing role", map[string]string{"Action": actionListRoleTags, "RoleName": "nope"}, iam.ErrCodeNoSuchEntityException},
		{"new session out of bounds", map[string]string{"Action": actionUpdateRole, "RoleName": "app", "MaxSessionDuration": "43201"}, iam.ErrCodeInvalidInputException},
		{"new session of no time", map[string]string{"Action": actionUpdateRole, "RoleName": "app", "MaxSessionDuration": "0"}, iam.ErrCodeInvalidInputException},
		{"long description", map[string]string{"Action": actionUpdateRole, "RoleName": "app", "Description": strings.Repeat("é", MaxDescriptionLength+1)}, "ValidationError"},
		{"no new description", map[string]string{"Action": actionUpdateRoleDescription, "RoleName": "app"}, iam.ErrCodeInvalidInputException},
		{"update a missing role", map[string]string{"Action": actionUpdateRole, "RoleName": "nope", "Description": "d"}, iam.ErrCodeNoSuchEntityException},
		{"session out of bounds", map[string]string{"Action": actionCreateRole, "RoleName": "b", "MaxSessionDuration": "60", "AssumeRolePolicyDocument": spiffeTrustPolicy}, iam.ErrCodeInvalidInputException},
		{"attach missing policy", map[string]string{"Action": actionAttachRolePolicy, "RoleName": "app", "PolicyArn": "arn:aws:iam:::policy/nope"}, iam.ErrCodeNoSuchEntityException},
		{"detach unattached", map[string]string{"Action": actionDetachRolePolicy, "RoleName": "app", "PolicyArn": "arn:aws:iam:::policy/read-bucket"}, iam.ErrCodeNoSuchEntityException},
		{"missing role", map[string]string{"Action": actionDeleteRole, "RoleName": "nope"}, iam.ErrCodeNoSuchEntityException},
		{"inline policy for a missing role", map[string]string{"Action": actionPutRolePolicy, "RoleName": "nope", "PolicyName": "p", "PolicyDocument": readBucketDocument}, iam.ErrCodeNoSuchEntityException},
		{"inline policy without a name", map[string]string{"Action": actionPutRolePolicy, "RoleName": "app", "PolicyDocument": readBucketDocument}, iam.ErrCodeInvalidInputException},
		{"inline policy with a name that is none", map[string]string{"Action": actionPutRolePolicy, "RoleName": "app", "PolicyName": "a/b", "PolicyDocument": readBucketDocument}, iam.ErrCodeInvalidInputException},
		{"inline policy without a document", map[string]string{"Action": actionPutRolePolicy, "RoleName": "app", "PolicyName": "p"}, iam.ErrCodeInvalidInputException},
		{"malformed inline policy", map[string]string{"Action": actionPutRolePolicy, "RoleName": "app", "PolicyName": "p", "PolicyDocument": "{"}, iam.ErrCodeMalformedPolicyDocumentException},
		{"inline policy with a misspelt resource", map[string]string{"Action": actionPutRolePolicy, "RoleName": "app", "PolicyName": "p", "PolicyDocument": strings.Replace(readBucketDocument, `"Resource"`, `"Resources"`, 1)}, iam.ErrCodeMalformedPolicyDocumentException},
		{"inline policy with a principal", map[string]string{"Action": actionPutRolePolicy, "RoleName": "app", "PolicyName": "p", "PolicyDocument": strings.Replace(readBucketDocument, `"Resource"`, `"Principal":"*","Resource"`, 1)}, iam.ErrCodeMalformedPolicyDocumentException},
		{"inline policy with an excluded principal", map[string]string{"Action": actionPutRolePolicy, "RoleName": "app", "PolicyName": "p", "PolicyDocument": strings.Replace(readBucketDocument, `"Resource"`, `"NotPrincipal":"*","Resource"`, 1)}, iam.ErrCodeMalformedPolicyDocumentException},
		{"get a missing inline policy", map[string]string{"Action": actionGetRolePolicy, "RoleName": "app", "PolicyName": "p"}, iam.ErrCodeNoSuchEntityException},
		{"delete a missing inline policy", map[string]string{"Action": actionDeleteRolePolicy, "RoleName": "app", "PolicyName": "p"}, iam.ErrCodeNoSuchEntityException},
		{"inline policies of a missing role", map[string]string{"Action": actionListRolePolicies, "RoleName": "nope"}, iam.ErrCodeNoSuchEntityException},
		{"instance profiles of a missing role", map[string]string{"Action": actionListInstanceProfilesForRole, "RoleName": "nope"}, iam.ErrCodeNoSuchEntityException},
		{"name leaving the role store", map[string]string{"Action": actionCreateRole, "RoleName": "../identities/admin", "AssumeRolePolicyDocument": spiffeTrustPolicy}, iam.ErrCodeInvalidInputException},
		{"name too long", map[string]string{"Action": actionCreateRole, "RoleName": strings.Repeat("a", 65), "AssumeRolePolicyDocument": spiffeTrustPolicy}, iam.ErrCodeInvalidInputException},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, iamErr := roleAction(t, api, tc.params)
			requireIamCode(t, iamErr, tc.code)
		})
	}
}

// A role from the IAM config file is reloaded from it at every start, so an
// API change to it would be silently reverted; it is refused instead.
func TestConfigFileRolesAreUnmodifiable(t *testing.T) {
	api, mgr := newRoleTestAPI(t)
	trust, iamErr := parseTrustPolicy(spiffeTrustPolicy)
	require.Nil(t, iamErr)
	require.NoError(t, mgr.CreateRole(context.Background(), "", "from-file", &integration.RoleDefinition{
		RoleName: "from-file", TrustPolicy: trust, Source: integration.RoleSourceStaticConfig,
	}))

	for _, params := range []map[string]string{
		{"Action": actionDeleteRole, "RoleName": "from-file"},
		{"Action": actionUpdateAssumeRolePolicy, "RoleName": "from-file", "PolicyDocument": spiffeTrustPolicy},
		{"Action": actionAttachRolePolicy, "RoleName": "from-file", "PolicyArn": "arn:aws:iam:::policy/read-bucket"},
		{"Action": actionDetachRolePolicy, "RoleName": "from-file", "PolicyArn": "arn:aws:iam:::policy/read-bucket"},
		{"Action": actionPutRolePolicy, "RoleName": "from-file", "PolicyName": "p", "PolicyDocument": readBucketDocument},
		{"Action": actionDeleteRolePolicy, "RoleName": "from-file", "PolicyName": "p"},
		{"Action": actionUpdateRole, "RoleName": "from-file", "Description": "d"},
		{"Action": actionUpdateRoleDescription, "RoleName": "from-file", "Description": "d"},
		{"Action": actionTagRole, "RoleName": "from-file", "Tags.member.1.Key": "k"},
		{"Action": actionUntagRole, "RoleName": "from-file", "TagKeys.member.1": "k"},
	} {
		t.Run(params["Action"], func(t *testing.T) {
			_, iamErr := roleAction(t, api, params)
			requireIamCode(t, iamErr, iam.ErrCodeUnmodifiableEntityException)
		})
	}
	_, iamErr = roleAction(t, api, map[string]string{"Action": actionGetRole, "RoleName": "from-file"})
	assert.Nil(t, iamErr, "reading a config-file role is allowed")
}

func TestReadOnlyAllowsRoleReadsAndDeniesMutations(t *testing.T) {
	api, _ := newRoleTestAPI(t)
	_, iamErr := roleAction(t, api, map[string]string{"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy})
	require.Nil(t, iamErr)
	_, iamErr = roleAction(t, api, map[string]string{"Action": actionPutRolePolicy, "RoleName": "app", "PolicyName": "p", "PolicyDocument": readBucketDocument})
	require.Nil(t, iamErr)
	api.readOnly = true

	for _, action := range []string{actionGetRole, actionListRoles, actionListAttachedRolePolicies, actionListRolePolicies, actionGetRolePolicy, actionListRoleTags, actionListInstanceProfilesForRole} {
		_, iamErr := roleAction(t, api, map[string]string{"Action": action, "RoleName": "app", "PolicyName": "p"})
		assert.Nil(t, iamErr, "%s must be allowed in read-only mode", action)
	}
	for _, action := range []string{actionCreateRole, actionDeleteRole, actionUpdateAssumeRolePolicy, actionAttachRolePolicy, actionDetachRolePolicy, actionPutRolePolicy, actionDeleteRolePolicy, actionUpdateRole, actionUpdateRoleDescription, actionTagRole, actionUntagRole} {
		_, iamErr := roleAction(t, api, map[string]string{"Action": action, "RoleName": "app", "PolicyName": "p", "PolicyDocument": readBucketDocument})
		requireIamCode(t, iamErr, "AccessDenied")
	}
}

// unreadableRoleStore fails every read the way an unreachable filer does.
type unreadableRoleStore struct{ *integration.MemoryRoleStore }

func (unreadableRoleStore) GetRole(context.Context, string, string) (*integration.RoleDefinition, error) {
	return nil, errors.New("lookup role: filer unavailable")
}

// An unreadable store is not an absent role: CreateRole must not write over a
// role it could not see, and the reads must not report NoSuchEntity.
func TestRoleActionsTreatAnUnreadableStoreAsAFailureNotAnAbsence(t *testing.T) {
	api, mgr := newRoleTestAPI(t)
	store := unreadableRoleStore{integration.NewMemoryRoleStore()}
	mgr.SetRoleStore(store)

	_, iamErr := roleAction(t, api, map[string]string{"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy})
	requireIamCode(t, iamErr, iam.ErrCodeServiceFailureException)
	names, err := store.ListRoles(context.Background(), "")
	require.NoError(t, err)
	assert.Empty(t, names, "CreateRole wrote through a store it could not read")

	_, iamErr = roleAction(t, api, map[string]string{"Action": actionGetRole, "RoleName": "app"})
	requireIamCode(t, iamErr, iam.ErrCodeServiceFailureException)
}

// A policy is attached to a role by name, so deleting it while attached would
// let a policy created later under that name take effect on the role. It is
// refused, as for users and groups.
func TestDeletePolicyAttachedToARoleIsAConflict(t *testing.T) {
	api, _ := newRoleTestAPI(t)
	_, iamErr := roleAction(t, api, map[string]string{"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy})
	require.Nil(t, iamErr)
	_, iamErr = roleAction(t, api, map[string]string{"Action": actionAttachRolePolicy, "RoleName": "app", "PolicyArn": "arn:aws:iam:::policy/read-bucket"})
	require.Nil(t, iamErr)

	_, iamErr = roleAction(t, api, map[string]string{"Action": "DeletePolicy", "PolicyArn": "arn:aws:iam:::policy/read-bucket"})
	requireIamCode(t, iamErr, iam.ErrCodeDeleteConflictException)

	_, iamErr = roleAction(t, api, map[string]string{"Action": actionDetachRolePolicy, "RoleName": "app", "PolicyArn": "arn:aws:iam:::policy/read-bucket"})
	require.Nil(t, iamErr)
	_, iamErr = roleAction(t, api, map[string]string{"Action": "DeletePolicy", "PolicyArn": "arn:aws:iam:::policy/read-bucket"})
	assert.Nil(t, iamErr, "a detached policy could not be deleted")
}

func TestListEntitiesForPolicy(t *testing.T) {
	api, _ := newRoleTestAPI(t)
	api.mockConfig.Policies = append(api.mockConfig.Policies, &iam_pb.Policy{
		Name:    "read-bucket",
		Content: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"]}]}`,
	})
	const arn = "arn:aws:iam:::policy/read-bucket"
	list := func(params map[string]string) (users, groups, roles []string) {
		t.Helper()
		params["Action"], params["PolicyArn"] = "ListEntitiesForPolicy", arn
		response, iamErr := roleAction(t, api, params)
		require.Nil(t, iamErr)
		result := response.(*iamListEntitiesForPolicyResponse).ListEntitiesForPolicyResult
		for _, u := range result.PolicyUsers {
			users = append(users, *u.UserName)
		}
		for _, g := range result.PolicyGroups {
			groups = append(groups, *g.GroupName)
		}
		for _, r := range result.PolicyRoles {
			roles = append(roles, *r.RoleName)
		}
		return
	}

	users, groups, roles := list(map[string]string{})
	assert.Empty(t, users)
	assert.Empty(t, groups)
	assert.Empty(t, roles)

	for _, params := range []map[string]string{
		{"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy},
		{"Action": actionAttachRolePolicy, "RoleName": "app", "PolicyArn": arn},
	} {
		_, iamErr := roleAction(t, api, params)
		require.Nil(t, iamErr, params["Action"])
	}
	require.NoError(t, api.credentialManager.CreateUser(context.Background(), &iam_pb.Identity{Name: "alice", PolicyNames: []string{"read-bucket"}}))
	require.NoError(t, api.credentialManager.CreateGroup(context.Background(), &iam_pb.Group{Name: "devs", PolicyNames: []string{"read-bucket"}}))
	api.credentialManager.SetStaticIdentities([]*iam_pb.Identity{{Name: "backup", PolicyNames: []string{"read-bucket"}}, {Name: "root"}})

	users, groups, roles = list(map[string]string{})
	assert.ElementsMatch(t, []string{"alice", "backup"}, users)
	assert.Equal(t, []string{"devs"}, groups)
	assert.Equal(t, []string{"app"}, roles)

	users, groups, roles = list(map[string]string{"EntityFilter": "Group"})
	assert.Empty(t, users)
	assert.Equal(t, []string{"devs"}, groups)
	assert.Empty(t, roles)

	users, groups, roles = list(map[string]string{"PolicyUsageFilter": "PermissionsBoundary"})
	assert.Empty(t, users)
	assert.Empty(t, groups)
	assert.Empty(t, roles)
	users, groups, roles = list(map[string]string{"PathPrefix": "/team/"})
	assert.Empty(t, users)
	assert.Empty(t, groups)
	assert.Empty(t, roles)

	for _, refused := range []struct{ param, value, code string }{
		{"EntityFilter", "Nobody", iam.ErrCodeInvalidInputException},
		{"PolicyUsageFilter", "PermissionsBoundry", iam.ErrCodeInvalidInputException},
		{"PolicyArn", "arn:aws:iam:::policy/absent", iam.ErrCodeNoSuchEntityException},
	} {
		params := map[string]string{"Action": "ListEntitiesForPolicy", "PolicyArn": arn}
		params[refused.param] = refused.value
		_, iamErr := roleAction(t, api, params)
		requireIamCode(t, iamErr, refused.code)
	}

	api.readOnly = true
	_, groups, _ = list(map[string]string{})
	assert.Equal(t, []string{"devs"}, groups)
}

func TestAttachRolePolicyStopsAtTheRoleQuota(t *testing.T) {
	api, _ := newRoleTestAPI(t)
	_, iamErr := roleAction(t, api, map[string]string{"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy})
	require.Nil(t, iamErr)
	doc := policy_engine.PolicyDocument{Version: "2012-10-17", Statement: []policy_engine.PolicyStatement{{
		Effect: policy_engine.PolicyEffectAllow, Action: policy_engine.NewStringOrStringSlice("s3:GetObject"),
		Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::bucket/*"),
	}}}
	for i := 0; i <= integration.MaxManagedPoliciesPerRole; i++ {
		name := fmt.Sprintf("p%d", i)
		require.NoError(t, api.credentialManager.CreatePolicy(context.Background(), name, doc))
		_, iamErr = roleAction(t, api, map[string]string{"Action": actionAttachRolePolicy, "RoleName": "app", "PolicyArn": "arn:aws:iam:::policy/" + name})
		if i < integration.MaxManagedPoliciesPerRole {
			require.Nil(t, iamErr, "attach %d", i)
		}
	}
	requireIamCode(t, iamErr, iam.ErrCodeLimitExceededException)
}

// A role without a creation time omits CreateDate rather than sending it
// empty, which clients cannot parse.
func TestRoleWithoutACreationTimeOmitsCreateDate(t *testing.T) {
	out, err := xml.Marshal(toIAMRole(&integration.RoleDefinition{RoleName: "r", RoleArn: "arn:aws:iam::role/r"}))
	require.NoError(t, err)
	assert.NotContains(t, string(out), "CreateDate")
}

// Terraform creates a role with its tags, and changes them with TagRole and UntagRole.
func TestRoleTags(t *testing.T) {
	api, mgr := newRoleTestAPI(t)
	do := func(action string, params ...string) iamlib.RequestIDSetter {
		t.Helper()
		values := map[string]string{"Action": action, "RoleName": "app"}
		for i := 0; i < len(params); i += 2 {
			values[params[i]] = params[i+1]
		}
		resp, iamErr := roleAction(t, api, values)
		require.Nil(t, iamErr, "%s", action)
		return resp
	}
	tag := func(key, value string) *iamlib.IAMTag { return &iamlib.IAMTag{Key: key, Value: value} }
	// The list is sorted by key. GetRole has the order in which the tags were added.
	expect := func(tags ...*iamlib.IAMTag) {
		t.Helper()
		assert.EqualValues(t, tags, do(actionGetRole).(*iamlib.GetRoleResponse).GetRoleResult.Role.Tags)
		slices.SortFunc(tags, func(a, b *iamlib.IAMTag) int { return strings.Compare(a.Key, b.Key) })
		assert.Equal(t, tags, do(actionListRoleTags).(*iamlib.ListRoleTagsResponse).ListRoleTagsResult.Tags)
	}

	created := do(actionCreateRole, "AssumeRolePolicyDocument", spiffeTrustPolicy,
		"Tags.member.1.Key", "team", "Tags.member.1.Value", "a b", "Tags.member.2.Key", "env", "Tags.member.2.Value", "")
	assert.Equal(t, iamlib.IAMTags{tag("team", "a b"), tag("env", "")}, created.(*iamlib.CreateRoleResponse).CreateRoleResult.Role.Tags)
	expect(tag("team", "a b"), tag("env", ""))

	do(actionTagRole, "Tags.member.1.Key", "env", "Tags.member.1.Value", "prod", "Tags.member.2.Key", "owner", "Tags.member.2.Value", "x")
	do(actionUpdateAssumeRolePolicy, "PolicyDocument", spiffeTrustPolicy)
	expect(tag("team", "a b"), tag("env", "prod"), tag("owner", "x"))

	do(actionUntagRole, "TagKeys.member.1", "team", "TagKeys.member.2", "not there")
	expect(tag("env", "prod"), tag("owner", "x"))

	// As in AWS, a list of roles has no tags, and a list of no tags is empty.
	answer := func(action string) string {
		t.Helper()
		text, err := xml.Marshal(do(action))
		require.NoError(t, err)
		return string(text)
	}
	assert.NotContains(t, answer(actionListRoles), "<Tags>")
	do(actionUntagRole, "TagKeys.member.1", "env", "TagKeys.member.2", "owner")
	assert.NotContains(t, answer(actionGetRole), "<Tags>")
	assert.Contains(t, answer(actionListRoleTags), "<Tags></Tags>")
	do(actionTagRole, "Tags.member.1.Key", "env", "Tags.member.1.Value", "prod", "Tags.member.2.Key", "owner", "Tags.member.2.Value", "x")

	// The limit counts the tags of the role, not those of the request.
	for i := range MaxTagsPerRole - 2 {
		do(actionTagRole, "Tags.member.1.Key", fmt.Sprintf("key%d", i), "Tags.member.1.Value", "v")
	}
	_, iamErr := roleAction(t, api, map[string]string{"Action": actionTagRole, "RoleName": "app", "Tags.member.1.Key": "one more", "Tags.member.1.Value": "v"})
	requireIamCode(t, iamErr, iam.ErrCodeLimitExceededException)
	do(actionTagRole, "Tags.member.1.Key", "env", "Tags.member.1.Value", "test")
	role, err := mgr.GetRole(context.Background(), "app")
	require.NoError(t, err)
	assert.Len(t, role.Tags, MaxTagsPerRole)
}

// What a request for a change does not name stays, as in AWS.
func TestUpdateRole(t *testing.T) {
	api, mgr := newRoleTestAPI(t)
	do := func(params map[string]string) iamlib.RequestIDSetter {
		t.Helper()
		params["RoleName"] = "app"
		resp, iamErr := roleAction(t, api, params)
		require.Nil(t, iamErr, "%v", params)
		return resp
	}
	expect := func(description string, seconds int64) {
		t.Helper()
		role := do(map[string]string{"Action": actionGetRole}).(*iamlib.GetRoleResponse).GetRoleResult.Role
		assert.Equal(t, description, role.Description)
		assert.Equal(t, seconds, role.MaxSessionDuration)
		assert.Equal(t, iamlib.IAMTags{{Key: "team", Value: "a"}}, role.Tags)
	}
	do(map[string]string{"Action": actionCreateRole, "AssumeRolePolicyDocument": spiffeTrustPolicy, "Description": "first", "MaxSessionDuration": "7200", "Tags.member.1.Key": "team", "Tags.member.1.Value": "a"})
	before, err := mgr.GetRole(context.Background(), "app")
	require.NoError(t, err)

	do(map[string]string{"Action": actionUpdateRole, "Description": "second"})
	expect("second", 7200)
	do(map[string]string{"Action": actionUpdateRole, "MaxSessionDuration": "3600"})
	expect("second", 3600)
	updated := do(map[string]string{"Action": actionUpdateRoleDescription, "Description": "third", "MaxSessionDuration": "7200"})
	assert.Equal(t, "third", updated.(*iamlib.UpdateRoleDescriptionResponse).UpdateRoleDescriptionResult.Role.Description)
	expect("third", 3600)
	do(map[string]string{"Action": actionUpdateRole, "Description": ""})
	expect("", 3600)

	after, err := mgr.GetRole(context.Background(), "app")
	require.NoError(t, err)
	assert.Equal(t, before.RoleId, after.RoleId, "the sessions of the role go on")
	assert.Equal(t, before.TrustPolicy, after.TrustPolicy)
}

// unwritableRoleStore fails every write the way an unreachable filer does.
type unwritableRoleStore struct{ *integration.MemoryRoleStore }

func (unwritableRoleStore) UpdateRole(context.Context, string, string, integration.RoleUpdate) error {
	return errors.New("store role: filer unavailable")
}

// A store that cannot be written is a service failure, which clients retry;
// only a bad request is InvalidInput.
func TestCreateRoleReportsAFailedWriteAsAServiceFailure(t *testing.T) {
	api, mgr := newRoleTestAPI(t)
	mgr.SetRoleStore(unwritableRoleStore{integration.NewMemoryRoleStore()})

	_, iamErr := roleAction(t, api, map[string]string{"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy})
	requireIamCode(t, iamErr, iam.ErrCodeServiceFailureException)

	_, iamErr = roleAction(t, api, map[string]string{
		"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy, "MaxSessionDuration": "60",
	})
	requireIamCode(t, iamErr, iam.ErrCodeInvalidInputException)
}

// racingRoleStore reports every role absent to plain reads while the store
// holds them: the view of a server whose create raced another server's.
type racingRoleStore struct{ *integration.MemoryRoleStore }

func (racingRoleStore) GetRole(_ context.Context, _ string, name string) (*integration.RoleDefinition, error) {
	return nil, fmt.Errorf("%w: %s", integration.ErrRoleNotFound, name)
}

// Of two creates of one name, the second is told the role exists; it does
// not replace the first role.
func TestCreateRoleRacingAnotherCreateIsEntityAlreadyExists(t *testing.T) {
	api, mgr := newRoleTestAPI(t)
	store := racingRoleStore{integration.NewMemoryRoleStore()}
	require.NoError(t, store.StoreRole(context.Background(), "", "app", &integration.RoleDefinition{RoleName: "app", RoleId: "AROA-FIRST"}))
	mgr.SetRoleStore(store)

	_, iamErr := roleAction(t, api, map[string]string{"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy})
	requireIamCode(t, iamErr, iam.ErrCodeEntityAlreadyExistsException)
	role, err := store.MemoryRoleStore.GetRole(context.Background(), "", "app")
	require.NoError(t, err)
	assert.Equal(t, "AROA-FIRST", role.RoleId, "the second create replaced the first role")
}

// vanishingRoleStore lists a role that is gone by the time it is read.
type vanishingRoleStore struct{ *integration.MemoryRoleStore }

func (s vanishingRoleStore) ListRoles(ctx context.Context, filerAddress string) ([]string, error) {
	names, err := s.MemoryRoleStore.ListRoles(ctx, filerAddress)
	return append(names, "deleted-meanwhile"), err
}

func TestListRolesSkipsARoleDeletedWhileListing(t *testing.T) {
	api, mgr := newRoleTestAPI(t)
	mgr.SetRoleStore(vanishingRoleStore{integration.NewMemoryRoleStore()})
	_, iamErr := roleAction(t, api, map[string]string{"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy})
	require.Nil(t, iamErr)

	resp, iamErr := roleAction(t, api, map[string]string{"Action": actionListRoles})
	require.Nil(t, iamErr)
	roles := resp.(*iamlib.ListRolesResponse).ListRolesResult.Roles
	require.Len(t, roles, 1)
	assert.Equal(t, "app", roles[0].RoleName)
}

// A tool that deletes what it finds under its path got every role, user and group.
func TestListsUnderAnotherPathAreEmpty(t *testing.T) {
	api, _ := newRoleTestAPI(t)
	_, iamErr := roleAction(t, api, map[string]string{"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy})
	require.Nil(t, iamErr)
	config := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{Name: "user"}}, Groups: []*iam_pb.Group{{Name: "group"}}}
	for prefix, want := range map[string]int{"": 1, "/": 1, "/team/": 0} {
		resp, iamErr := roleAction(t, api, map[string]string{"Action": actionListRoles, "PathPrefix": prefix})
		require.Nil(t, iamErr)
		require.Len(t, resp.(*iamlib.ListRolesResponse).ListRolesResult.Roles, want, "roles under %q", prefix)
		require.Len(t, api.ListUsers(config, url.Values{"PathPrefix": {prefix}}).ListUsersResult.Users, want, "users under %q", prefix)
		require.Len(t, api.ListGroups(config, url.Values{"PathPrefix": {prefix}}).ListGroupsResult.Groups, want, "groups under %q", prefix)
	}
}

func TestPolicyListsUnderAnotherPathAreEmpty(t *testing.T) {
	api, _ := newRoleTestAPI(t)
	const arn = "arn:aws:iam:::policy/read-bucket"
	for _, params := range []map[string]string{
		{"Action": actionCreateRole, "RoleName": "app", "AssumeRolePolicyDocument": spiffeTrustPolicy},
		{"Action": actionAttachRolePolicy, "RoleName": "app", "PolicyArn": arn},
	} {
		_, iamErr := roleAction(t, api, params)
		require.Nil(t, iamErr, params["Action"])
	}
	require.NoError(t, api.credentialManager.CreateUser(context.Background(), &iam_pb.Identity{Name: "alice", PolicyNames: []string{"read-bucket"}}))
	config := &iam_pb.S3ApiConfiguration{Groups: []*iam_pb.Group{{Name: "devs", PolicyNames: []string{"read-bucket"}}}}
	for prefix, want := range map[string]int{"": 1, "/": 1, "/team/": 0} {
		policies, iamErr := api.ListPolicies(context.Background(), url.Values{"PathPrefix": {prefix}})
		require.Nil(t, iamErr)
		assert.Len(t, policies.ListPoliciesResult.Policies, want, "policies under %q", prefix)
		ofUser, iamErr := api.ListAttachedUserPolicies(context.Background(), url.Values{"UserName": {"alice"}, "PathPrefix": {prefix}})
		require.Nil(t, iamErr)
		assert.Len(t, ofUser.ListAttachedUserPoliciesResult.AttachedPolicies, want, "policies of the user under %q", prefix)
		ofGroup, iamErr := api.ListAttachedGroupPolicies(config, url.Values{"GroupName": {"devs"}, "PathPrefix": {prefix}})
		require.Nil(t, iamErr)
		assert.Len(t, ofGroup.ListAttachedGroupPoliciesResult.AttachedPolicies, want, "policies of the group under %q", prefix)
		ofRole, iamErr := roleAction(t, api, map[string]string{"Action": actionListAttachedRolePolicies, "RoleName": "app", "PathPrefix": prefix})
		require.Nil(t, iamErr)
		assert.Len(t, ofRole.(*iamlib.ListAttachedRolePoliciesResponse).ListAttachedRolePoliciesResult.AttachedPolicies, want, "policies of the role under %q", prefix)
	}
}

// Peer role changes are watched in the role store's own directory.
func TestRoleChangesAreWatchedInTheRoleStoresDirectory(t *testing.T) {
	api, mgr := newRoleTestAPI(t)
	s3a := &S3ApiServer{iam: api.iam}
	assert.Equal(t, rolesDir, s3a.roleStoreDir(), "a memory store falls back to the default directory")

	store, err := integration.NewGenericCachedRoleStore(map[string]interface{}{"basePath": "/custom/roles"}, func() string { return "localhost:8888" })
	require.NoError(t, err)
	mgr.SetRoleStore(store)
	assert.Equal(t, "/custom/roles", s3a.roleStoreDir())
	s3a.option = &S3ApiServerOption{BucketsPath: "/buckets"}
	assert.Contains(t, s3a.watchedDirectories(), "/custom/roles")
}

// A provider that another server deletes is not trusted any more, in whichever directory
// the store keeps its providers.
func TestOIDCProviderChangesAreWatchedInTheStoresDirectory(t *testing.T) {
	const issuer = "https://idp.example.com"
	ctx := context.Background()
	for name, tc := range map[string]struct{ basePath, dir string }{
		"default directory": {"", oidcProvidersDir},
		"own directory":     {"/custom/idp", "/custom/idp"},
		"trailing slashes":  {"/custom/idp//", "/custom/idp"},
	} {
		t.Run(name, func(t *testing.T) {
			_, port, _ := strings.Cut(s3tablestest.Start(t).Address, ":")
			address := pb.ServerAddress("127.0.0.1:1." + port)
			pb.InvalidateGrpcConnection(address.ToGrpcAddress())
			// The stores use the connection that the server has to its filer.
			insecureOption := grpc.WithTransportCredentials(insecure.NewCredentials())
			require.NoError(t, pb.WithGrpcFilerClient(false, 0, address, insecureOption, nil, func(filer_pb.SeaweedFilerClient) error { return nil }))
			filerAddress := func() string { return string(address) }
			newStore := func() *integration.FilerOIDCProviderStore {
				return integration.NewFilerOIDCProviderStore(map[string]interface{}{"basePath": tc.basePath}, filerAddress)
			}
			peer := newStore()
			record := &integration.OIDCProviderRecord{ARN: "arn:aws:iam::111122223333:oidc-provider/idp.example.com", URL: issuer, ClientIDs: []string{"app"}}
			require.NoError(t, peer.StoreProvider(ctx, "", record))

			mgr := integration.NewIAMManager()
			require.NoError(t, mgr.Initialize(&integration.IAMConfig{
				STS: &sts.STSConfig{
					TokenDuration:    sts.FlexibleDuration{Duration: time.Hour},
					MaxSessionLength: sts.FlexibleDuration{Duration: time.Hour},
					Issuer:           "test-sts",
					SigningKey:       []byte("test-signing-key-32-characters-long"),
				},
				Policy: &policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"},
				Roles:  &integration.RoleStoreConfig{StoreType: "memory"},
			}, filerAddress))
			s3a := &S3ApiServer{
				iam:    &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(mgr, "")},
				option: &S3ApiServerOption{BucketsPath: "/buckets"},
			}
			mgr.SetOIDCProviderStore(newStore())
			require.NoError(t, mgr.RefreshOIDCProvidersFromStore(ctx))
			trusted := func() bool {
				_, ok := mgr.GetSTSService().WebIdentityProvider(issuer, "")
				return ok
			}
			require.True(t, trusted())

			assert.Contains(t, s3a.watchedDirectories(), tc.dir)
			require.NoError(t, peer.DeleteProvider(ctx, "", record.ARN))
			require.NoError(t, s3a.onOIDCProviderChange(tc.dir+"-other", nil, nil))
			assert.True(t, trusted(), "a change in another directory")
			require.NoError(t, s3a.onOIDCProviderChange(tc.dir, nil, nil))
			assert.False(t, trusted())
		})
	}
}

func TestCreateRoleTakesASingleStatement(t *testing.T) {
	api, _ := newRoleTestAPI(t)
	var trust map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(spiffeTrustPolicy), &trust))
	var statements []json.RawMessage
	require.NoError(t, json.Unmarshal(trust["Statement"], &statements))
	require.Len(t, statements, 1)
	trust["Statement"] = statements[0]
	single, err := json.Marshal(trust)
	require.NoError(t, err)

	documents := map[string]string{}
	for name, document := range map[string]string{"list": spiffeTrustPolicy, "single": string(single)} {
		_, iamErr := roleAction(t, api, map[string]string{"Action": actionCreateRole, "RoleName": name, "AssumeRolePolicyDocument": document})
		require.Nil(t, iamErr, name)
		resp, iamErr := roleAction(t, api, map[string]string{"Action": actionGetRole, "RoleName": name})
		require.Nil(t, iamErr, name)
		documents[name] = resp.(*iamlib.GetRoleResponse).GetRoleResult.Role.AssumeRolePolicyDocument
	}
	assert.Equal(t, documents["list"], documents["single"])
}

// Clients decode the trust policy as a query string, which reads a "+" as a
// space.
func TestTrustPolicyKeepsAPlus(t *testing.T) {
	api, _ := newRoleTestAPI(t)
	resp, iamErr := roleAction(t, api, map[string]string{"Action": actionCreateRole, "RoleName": "app",
		"AssumeRolePolicyDocument": strings.Replace(spiffeTrustPolicy, "sa/app", "sa/a+b", 1)})
	require.Nil(t, iamErr)
	decoded, err := url.QueryUnescape(resp.(*iamlib.CreateRoleResponse).CreateRoleResult.Role.AssumeRolePolicyDocument)
	require.NoError(t, err)
	var doc map[string]any
	require.NoError(t, json.Unmarshal([]byte(decoded), &doc))
	assert.Contains(t, fmt.Sprint(doc), "sa/a+b")
}
