package s3api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

const (
	dataPlanePolicy        = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`
	iamAdminPolicy         = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"*"}]}`
	iamCreateSvcAcctPolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["iam:CreateServiceAccount"],"Resource":["*"]}]}`
	// The wildcard ARN shape this authorization always used; it must keep
	// matching any parent so existing grants survive.
	iamCreateSvcAcctWildcardArnPolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["iam:CreateServiceAccount"],"Resource":["arn:aws:iam:::*"]}]}`
	// Scoped to one parent identity.
	iamCreateSvcAcctZonePolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["iam:CreateServiceAccount"],"Resource":["arn:aws:iam:::user/team-parent"]}]}`
)

func newIamAuthzTestIam(t *testing.T) *IdentityAccessManagement {
	t.Helper()
	iam := &IdentityAccessManagement{}
	require.NoError(t, iam.PutPolicy("PowerUserPolicy", dataPlanePolicy))
	require.NoError(t, iam.PutPolicy("IamAdminPolicy", iamAdminPolicy))
	return iam
}

func iamPostRequest(rawQuery string) *http.Request {
	url := "http://s3.example.com/"
	if rawQuery != "" {
		url += "?" + rawQuery
	}
	return httptest.NewRequest(http.MethodPost, url, nil)
}

// A policy granting the S3 data plane must not reach IAM management, including
// when the request carries an S3 query parameter — the action resolver used to
// read the request shape even for an iam: action.
func TestAuthorizeIamActionDeniesDataPlanePolicy(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	identity := &Identity{Name: "power_user", PolicyNames: []string{"PowerUserPolicy"}}

	for _, rawQuery := range []string{"", "delete", "acl", "tagging", "policy", "versions"} {
		t.Run("query="+rawQuery, func(t *testing.T) {
			assert.Equal(t, s3err.ErrAccessDenied,
				iam.AuthorizeIamAction(iamPostRequest(rawQuery), identity, "CreateUser", "victim"))
			assert.Equal(t, s3err.ErrAccessDenied,
				iam.AuthorizeIamAction(iamPostRequest(rawQuery), identity, "CreateAccessKey", "victim"))
		})
	}
}

func TestAuthorizeIamActionAllowsIamPolicy(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	identity := &Identity{Name: "iam_operator", PolicyNames: []string{"IamAdminPolicy"}}

	for _, rawQuery := range []string{"", "delete"} {
		t.Run("query="+rawQuery, func(t *testing.T) {
			assert.Equal(t, s3err.ErrNone,
				iam.AuthorizeIamAction(iamPostRequest(rawQuery), identity, "CreateUser", "victim"))
		})
	}
}

func TestAuthorizeIamActionSelfServiceAndAdmin(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	powerUser := &Identity{Name: "power_user", PolicyNames: []string{"PowerUserPolicy"}}
	admin := &Identity{Name: "admin", Actions: []Action{s3_constants.ACTION_ADMIN}}

	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), powerUser, "CreateAccessKey", ""))
	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), powerUser, "CreateAccessKey", "power_user"))
	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), admin, "CreateUser", "victim"))
	assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(iamPostRequest(""), nil, "CreateUser", "victim"))
}

// An identity with no grant at all is the negative control: the route itself
// was never open, so a denial here has to come from the policy check.
func TestAuthorizeIamActionDeniesUngrantedIdentity(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	identity := &Identity{Name: "nobody"}

	assert.Equal(t, s3err.ErrAccessDenied,
		iam.AuthorizeIamAction(iamPostRequest(""), identity, "CreateUser", "victim"))
}

// GetAccessKeyLastUsed names no user, only a key that may belong to anyone, so it is
// not self-service: it reveals a key's owner only to admins and explicit grantees.
func TestAuthorizeIamActionGetAccessKeyLastUsedNeedsGrant(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	powerUser := &Identity{Name: "power_user", PolicyNames: []string{"PowerUserPolicy"}}
	iamOperator := &Identity{Name: "iam_operator", PolicyNames: []string{"IamAdminPolicy"}}
	admin := &Identity{Name: "admin", Actions: []Action{s3_constants.ACTION_ADMIN}}

	assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(iamPostRequest(""), powerUser, "GetAccessKeyLastUsed", ""))
	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), iamOperator, "GetAccessKeyLastUsed", ""))
	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), admin, "GetAccessKeyLastUsed", ""))
}

// A configured anonymous identity must not slip in through the self-service
// carve-out, which would otherwise hand it the caller-implied user name.
func TestAuthorizeIamActionDeniesAnonymous(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	anonymous := &Identity{Name: s3_constants.AccountAnonymousId, PolicyNames: []string{"IamAdminPolicy"}}

	assert.Equal(t, s3err.ErrAccessDenied,
		iam.AuthorizeIamAction(iamPostRequest(""), anonymous, "CreateAccessKey", ""))
	assert.Equal(t, s3err.ErrAccessDenied,
		iam.AuthorizeIamAction(iamPostRequest(""), anonymous, "CreateUser", "victim"))
}

// CreateServiceAccount takes its target from the ParentUser parameter. A
// non-admin holding iam:CreateServiceAccount targets the identities its
// policy resource covers: a wildcard resource allows any target, a scoped
// resource confines the grant to the named parent identity.
func TestAuthorizeIamActionCreateServiceAccountScopedByPolicyResource(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	require.NoError(t, iam.PutPolicy("CreateSvcAcctPolicy", iamCreateSvcAcctPolicy))
	require.NoError(t, iam.PutPolicy("CreateSvcAcctWildcardArnPolicy", iamCreateSvcAcctWildcardArnPolicy))
	require.NoError(t, iam.PutPolicy("CreateSvcAcctZonePolicy", iamCreateSvcAcctZonePolicy))
	dev := &Identity{Name: "dev", PolicyNames: []string{"CreateSvcAcctPolicy"}}
	wildcardArn := &Identity{Name: "wildcard-arn", PolicyNames: []string{"CreateSvcAcctWildcardArnPolicy"}}
	keymaker := &Identity{Name: "keymaker", PolicyNames: []string{"CreateSvcAcctZonePolicy"}}
	admin := &Identity{Name: "admin", Actions: []Action{s3_constants.ACTION_ADMIN}}

	// Wildcard resource: any target, including the caller itself.
	assert.Equal(t, s3err.ErrNone,
		iam.AuthorizeIamAction(iamPostRequest(""), dev, "CreateServiceAccount", "dev"))
	assert.Equal(t, s3err.ErrNone,
		iam.AuthorizeIamAction(iamPostRequest(""), dev, "CreateServiceAccount", ""))
	assert.Equal(t, s3err.ErrNone,
		iam.AuthorizeIamAction(iamPostRequest(""), dev, "CreateServiceAccount", "admin"))

	// Wildcard ARN: any target.
	assert.Equal(t, s3err.ErrNone,
		iam.AuthorizeIamAction(iamPostRequest(""), wildcardArn, "CreateServiceAccount", "team-parent"))
	assert.Equal(t, s3err.ErrNone,
		iam.AuthorizeIamAction(iamPostRequest(""), wildcardArn, "CreateServiceAccount", "admin"))

	// Scoped resource: the named parent only. IAM resource matching is
	// case-sensitive, so a case variant is a different identity.
	assert.Equal(t, s3err.ErrNone,
		iam.AuthorizeIamAction(iamPostRequest(""), keymaker, "CreateServiceAccount", "team-parent"))
	assert.Equal(t, s3err.ErrAccessDenied,
		iam.AuthorizeIamAction(iamPostRequest(""), keymaker, "CreateServiceAccount", "Team-Parent"))
	assert.Equal(t, s3err.ErrAccessDenied,
		iam.AuthorizeIamAction(iamPostRequest(""), keymaker, "CreateServiceAccount", "admin"))
	assert.Equal(t, s3err.ErrAccessDenied,
		iam.AuthorizeIamAction(iamPostRequest(""), keymaker, "CreateServiceAccount", "keymaker"))
	assert.Equal(t, s3err.ErrAccessDenied,
		iam.AuthorizeIamAction(iamPostRequest(""), keymaker, "CreateServiceAccount", ""))

	// Admins remain unrestricted.
	assert.Equal(t, s3err.ErrNone,
		iam.AuthorizeIamAction(iamPostRequest(""), admin, "CreateServiceAccount", "victim"))
}

var iamSelfServiceActionNames = []string{"CreateAccessKey", "DeleteAccessKey", "UpdateAccessKey", "ListAccessKeys", "GetUser"}

func ownKeysPolicy(resource string) string {
	return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["iam:CreateAccessKey","iam:DeleteAccessKey","iam:UpdateAccessKey","iam:ListAccessKeys","iam:GetUser"],"Resource":["` + resource + `"]}]}`
}

// With selfServiceRequiresGrant, an identity holding only data-plane rights may
// no longer manage its own access keys: a leaked key cannot mint further keys
// that outlive its own revocation, nor deactivate the keys it was issued.
func TestAuthorizeIamActionSelfServiceRequiresGrantWhenConfigured(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	iam.selfServiceRequiresGrant = true
	powerUser := &Identity{Name: "power_user", PolicyNames: []string{"PowerUserPolicy"}}
	bare := &Identity{Name: "bare_user"}

	for _, action := range iamSelfServiceActionNames {
		for _, identity := range []*Identity{powerUser, bare} {
			for _, target := range []string{"", identity.Name, "victim"} {
				assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(iamPostRequest(""), identity, action, target),
					"%s by %s on %q", action, identity.Name, target)
			}
		}
	}
}

// The grant is authorized against the target user's ARN, the caller's own when
// UserName is empty, so a policy can confine it to the caller's own keys.
func TestAuthorizeIamActionSelfServiceGrantIsScopedByResource(t *testing.T) {
	for _, resource := range []string{"arn:aws:iam:::user/key_owner", "arn:aws:iam:::user/${aws:username}"} {
		t.Run(resource, func(t *testing.T) {
			iam := newIamAuthzTestIam(t)
			iam.selfServiceRequiresGrant = true
			require.NoError(t, iam.PutPolicy("OwnKeysPolicy", ownKeysPolicy(resource)))
			owner := &Identity{Name: "key_owner", PolicyNames: []string{"OwnKeysPolicy"}}

			for _, action := range iamSelfServiceActionNames {
				assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), owner, action, ""), "%s on itself, implicit", action)
				assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), owner, action, "key_owner"), "%s on itself", action)
				assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(iamPostRequest(""), owner, action, "victim"), "%s on another user", action)
			}
			assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(iamPostRequest(""), owner, "CreateUser", "victim"))
		})
	}
}

// The setting changes nothing for the admin, nor for an iam:* grant.
func TestAuthorizeIamActionSelfServiceRequiresGrantKeepsAdmin(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	iam.selfServiceRequiresGrant = true
	admin := &Identity{Name: "admin", Actions: []Action{s3_constants.ACTION_ADMIN}}
	operator := &Identity{Name: "iam_operator", PolicyNames: []string{"IamAdminPolicy"}}

	for _, action := range iamSelfServiceActionNames {
		for _, identity := range []*Identity{admin, operator} {
			for _, target := range []string{"", identity.Name, "victim"} {
				assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), identity, action, target),
					"%s by %s on %q", action, identity.Name, target)
			}
		}
	}
}

// Off by default: self-service stays allowed without a grant.
func TestAuthorizeIamActionSelfServiceDefaultUnchanged(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	powerUser := &Identity{Name: "power_user", PolicyNames: []string{"PowerUserPolicy"}}
	for _, action := range iamSelfServiceActionNames {
		assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), powerUser, action, ""), action)
		assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), powerUser, action, "power_user"), action)
	}
}

// A federated or STS session caller is not the local user its name matches, so
// it needs an iam:<Action> grant even for its own name.
func TestAuthorizeIamActionSelfServiceExcludesSessionCallers(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	federated := &Identity{Name: "admin"}
	granted := &Identity{Name: "iam_operator", PolicyNames: []string{"IamAdminPolicy"}}

	sessionRequests := map[string]func() *http.Request{
		"jwt": func() *http.Request {
			r := iamPostRequest("")
			r.Header.Set(s3_constants.SeaweedFSSessionTokenHeader, "token")
			return r
		},
		"sigv4": func() *http.Request {
			r := iamPostRequest("")
			r.Header.Set("X-Amz-Security-Token", "token")
			return r
		},
	}
	for name, newRequest := range sessionRequests {
		t.Run(name, func(t *testing.T) {
			for _, action := range iamSelfServiceActionNames {
				for _, target := range []string{"", federated.Name} {
					assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(newRequest(), federated, action, target),
						"%s on %q", action, target)
				}
				assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(newRequest(), granted, action, ""), action)
			}
		})
	}
}

// A session caller's grant scoped to its own user ARN covers its self-service
// actions, as it does with selfServiceRequiresGrant set.
func TestAuthorizeIamActionSelfServiceSessionScopedGrant(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	require.NoError(t, iam.PutPolicy("OwnKeysPolicy", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["iam:CreateAccessKey"],"Resource":["arn:aws:iam:::user/fed_user"]}]}`))
	caller := &Identity{Name: "fed_user", PolicyNames: []string{"OwnKeysPolicy"}}
	newRequest := func() *http.Request {
		r := iamPostRequest("")
		r.Header.Set("X-Amz-Security-Token", "token")
		return r
	}

	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(newRequest(), caller, "CreateAccessKey", ""))
	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(newRequest(), caller, "CreateAccessKey", "fed_user"))
	assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(newRequest(), caller, "CreateAccessKey", "someone_else"))
	assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(newRequest(), caller, "DeleteAccessKey", ""))
}

func denyOwnKeysPolicy(resource string) string {
	return `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":["iam:CreateAccessKey","iam:DeleteAccessKey","iam:UpdateAccessKey","iam:ListAccessKeys","iam:GetUser"],"Resource":["` + resource + `"]}]}`
}

// An explicit Deny on a self-service action wins over the default carve-out.
func TestAuthorizeIamActionSelfServiceHonorsExplicitDeny(t *testing.T) {
	for _, resource := range []string{"*", "arn:aws:iam:::*", "arn:aws:iam:::user/key_owner", "arn:aws:iam:::user/${aws:username}"} {
		t.Run(resource, func(t *testing.T) {
			iam := newIamAuthzTestIam(t)
			require.NoError(t, iam.PutPolicy("DenyOwnKeysPolicy", denyOwnKeysPolicy(resource)))
			owner := &Identity{Name: "key_owner", PolicyNames: []string{"PowerUserPolicy", "DenyOwnKeysPolicy"}}

			for _, action := range iamSelfServiceActionNames {
				assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(iamPostRequest(""), owner, action, ""), "%s on itself, implicit", action)
				assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(iamPostRequest(""), owner, action, "key_owner"), "%s on itself", action)
			}
		})
	}

	iam := newIamAuthzTestIam(t)
	require.NoError(t, iam.PutPolicy("DenyOtherKeysPolicy", denyOwnKeysPolicy("arn:aws:iam:::user/someone_else")))
	owner := &Identity{Name: "key_owner", PolicyNames: []string{"PowerUserPolicy", "DenyOtherKeysPolicy"}}
	for _, action := range iamSelfServiceActionNames {
		assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), owner, action, ""), action)
	}
}

func TestAuthorizeIamActionSelfServiceHonorsIAMManagerDeny(t *testing.T) {
	for _, resource := range []string{"arn:aws:iam:::user/key_owner", "arn:aws:iam:::user/${aws:username}", "arn:aws:iam::000000000000:user/key_owner"} {
		t.Run(resource, func(t *testing.T) {
			manager := newTestSTSIntegrationManager(t)
			require.NoError(t, manager.CreatePolicy(context.Background(), "", "DenyOwnKeys", &policy.PolicyDocument{
				Version: "2012-10-17",
				Statement: []policy.Statement{{
					Effect:   "Deny",
					Action:   []string{"iam:CreateAccessKey"},
					Resource: []string{resource},
				}},
			}))
			iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(manager, "")}
			owner := &Identity{Name: "key_owner", PolicyNames: []string{"DenyOwnKeys"}}

			assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(iamPostRequest(""), owner, "CreateAccessKey", ""))
			assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(iamPostRequest(""), owner, "CreateAccessKey", "key_owner"))
			assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), owner, "ListAccessKeys", ""))
		})
	}
}

func TestAuthorizeIamActionTaggedCreateUserNeedsTagUser(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	require.NoError(t, iam.PutPolicy("CreateUserOnly", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["iam:CreateUser"],"Resource":["*"]}]}`))
	require.NoError(t, iam.PutPolicy("CreateAndTagUser", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["iam:CreateUser","iam:TagUser"],"Resource":["*"]}]}`))
	createOnly := &Identity{Name: "creator", PolicyNames: []string{"CreateUserOnly"}}
	createAndTag := &Identity{Name: "tagger", PolicyNames: []string{"CreateAndTagUser"}}
	admin := &Identity{Name: "admin", Actions: []Action{s3_constants.ACTION_ADMIN}}
	createUser := func(tagged bool) *http.Request {
		form := url.Values{"Action": {"CreateUser"}, "UserName": {"carol"}}
		if tagged {
			form.Set("Tags.member.1.Key", "team")
			form.Set("Tags.member.1.Value", "storage")
		}
		r := httptest.NewRequest(http.MethodPost, "http://s3.example.com/", strings.NewReader(form.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		require.NoError(t, r.ParseForm())
		return r
	}

	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(createUser(false), createOnly, "CreateUser", "carol"))
	assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(createUser(true), createOnly, "CreateUser", "carol"))
	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(createUser(true), createAndTag, "CreateUser", "carol"))
	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(createUser(true), admin, "CreateUser", "carol"))
}

func TestAuthorizeIamActionTagUserMatchesUserScopedDeny(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	require.NoError(t, iam.PutPolicy("TagAllButCarol", `{"Version":"2012-10-17","Statement":[`+
		`{"Effect":"Allow","Action":["iam:CreateUser","iam:TagUser"],"Resource":["*"]},`+
		`{"Effect":"Deny","Action":["iam:TagUser"],"Resource":["arn:aws:iam:::user/carol"]}]}`))
	identity := &Identity{Name: "tagger", PolicyNames: []string{"TagAllButCarol"}}
	createTagged := func(userName string) *http.Request {
		form := url.Values{"Action": {"CreateUser"}, "UserName": {userName}, "Tags.member.1.Key": {"team"}, "Tags.member.1.Value": {"storage"}}
		r := httptest.NewRequest(http.MethodPost, "http://s3.example.com/", strings.NewReader(form.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		require.NoError(t, r.ParseForm())
		return r
	}

	assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(createTagged("carol"), identity, "CreateUser", "carol"))
	assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(iamPostRequest(""), identity, "TagUser", "carol"))
	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(createTagged("dave"), identity, "CreateUser", "dave"))
	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), identity, "TagUser", "dave"))
}

// A policy for one user, group or policy grants and denies the actions on that one
// alone, and one for any of them covers them all. The ARN may have the account that
// GetUser returns.
func TestAuthorizeIamActionMatchesWhatTheActionNames(t *testing.T) {
	for _, account := range []string{"", "000000000000"} {
		t.Run("account "+account, func(t *testing.T) { testIamActionsMatchWhatTheyName(t, account) })
	}
}

func testIamActionsMatchWhatTheyName(t *testing.T, account string) {
	iam := newIamAuthzTestIam(t)
	for _, kind := range []string{"user", "group", "role", "policy"} {
		alice := "arn:aws:iam::" + account + ":" + kind + "/alice"
		require.NoError(t, iam.PutPolicy(kind+"-only", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"`+alice+`"}]}`))
		require.NoError(t, iam.PutPolicy(kind+"-not", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"*"},{"Effect":"Deny","Action":"iam:*","Resource":"`+alice+`"}]}`))
	}
	require.NoError(t, iam.PutPolicy("any", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"arn:aws:iam:::*"}]}`))

	for _, c := range []struct {
		kind, param, actions string
	}{
		{"user", "UserName", "CreateUser GetUser UpdateUser DeleteUser SetUserStatus TagUser UntagUser ListUserTags " +
			"CreateAccessKey UpdateAccessKey DeleteAccessKey ListAccessKeys PutUserPolicy GetUserPolicy DeleteUserPolicy ListUserPolicies " +
			"AttachUserPolicy DetachUserPolicy ListAttachedUserPolicies ListGroupsForUser"},
		{"user", "ParentUser", "CreateServiceAccount ListServiceAccounts"},
		{"group", "GroupName", "CreateGroup GetGroup UpdateGroup DeleteGroup AddUserToGroup RemoveUserFromGroup " +
			"PutGroupPolicy GetGroupPolicy DeleteGroupPolicy ListGroupPolicies AttachGroupPolicy DetachGroupPolicy ListAttachedGroupPolicies"},
		{"role", "RoleName", "CreateRole GetRole DeleteRole UpdateAssumeRolePolicy UpdateRole UpdateRoleDescription AttachRolePolicy DetachRolePolicy ListAttachedRolePolicies " +
			"PutRolePolicy GetRolePolicy DeleteRolePolicy ListRolePolicies TagRole UntagRole ListRoleTags ListInstanceProfilesForRole"},
		{"policy", "PolicyName", "CreatePolicy"},
		{"policy", "PolicyArn", "GetPolicy DeletePolicy ListEntitiesForPolicy CreatePolicyVersion GetPolicyVersion DeletePolicyVersion ListPolicyVersions"},
	} {
		for _, action := range strings.Fields(c.actions) {
			authorize := func(policyName, target string) s3err.ErrorCode {
				if c.param == "PolicyArn" {
					target = "arn:aws:iam::000000000000:policy/" + target
				}
				r := iamFormRequest(t, url.Values{"Action": {action}, c.param: {target}})
				return iam.AuthorizeIamAction(r, &Identity{Name: "operator", PolicyNames: []string{policyName}}, action, iamTargetUserName(action, r))
			}
			assert.Equal(t, s3err.ErrNone, authorize(c.kind+"-only", "alice"), action)
			assert.Equal(t, s3err.ErrAccessDenied, authorize(c.kind+"-only", "bob"), action)
			assert.Equal(t, s3err.ErrAccessDenied, authorize(c.kind+"-not", "alice"), action)
			assert.Equal(t, s3err.ErrNone, authorize(c.kind+"-not", "bob"), action)
			assert.Equal(t, s3err.ErrNone, authorize("any", "alice"), action)
		}
	}
}

// configStore is a store that loads s3cfg, or fails without one.
type configStore struct {
	credential.CredentialStore
	s3cfg *iam_pb.S3ApiConfiguration
}

func (s *configStore) GetName() credential.CredentialStoreTypeName { return credential.StoreTypeMemory }

func (s *configStore) LoadConfiguration(context.Context) (*iam_pb.S3ApiConfiguration, error) {
	if s.s3cfg == nil {
		return nil, errors.New("not available")
	}
	return s.s3cfg, nil
}

// An action on an access key or a service account is for the user that has it,
// whatever user the request names besides.
func TestAuthorizeIamActionMatchesTheOwnerOfAKey(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	s3cfg := &iam_pb.S3ApiConfiguration{}
	for _, name := range []string{"alice", "bob"} {
		s3cfg.Identities = append(s3cfg.Identities, &iam_pb.Identity{Name: name, Credentials: []*iam_pb.Credential{{AccessKey: "key-" + name}}})
		// the id keeps the name that the parent had when the account was made
		s3cfg.ServiceAccounts = append(s3cfg.ServiceAccounts, &iam_pb.ServiceAccount{Id: "sa:before:" + name, ParentUser: name,
			Credential: &iam_pb.Credential{AccessKey: "sa-key-" + name}})
	}
	iam.credentialManager = &credential.CredentialManager{Store: &configStore{s3cfg: s3cfg}}
	require.NoError(t, iam.PutPolicy("only", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"arn:aws:iam:::user/alice"}]}`))
	require.NoError(t, iam.PutPolicy("not", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"*"},{"Effect":"Deny","Action":"iam:*","Resource":"arn:aws:iam:::user/alice"}]}`))
	require.NoError(t, iam.PutPolicy("any", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"arn:aws:iam:::*"}]}`))

	for _, c := range []struct{ action, param, prefix string }{
		{"GetAccessKeyLastUsed", "AccessKeyId", "key-"},
		{"GetAccessKeyLastUsed", "AccessKeyId", "sa-key-"},
		{"GetServiceAccount", "ServiceAccountId", "sa:before:"},
		{"UpdateServiceAccount", "ServiceAccountId", "sa:before:"},
		{"DeleteServiceAccount", "ServiceAccountId", "sa:before:"},
	} {
		authorize := func(policyName, owner, userName string) s3err.ErrorCode {
			r := iamFormRequest(t, url.Values{"Action": {c.action}, c.param: {c.prefix + owner}, "UserName": {userName}})
			return iam.AuthorizeIamAction(r, &Identity{Name: "operator", PolicyNames: []string{policyName}}, c.action, iamTargetUserName(c.action, r))
		}
		assert.Equal(t, s3err.ErrNone, authorize("only", "alice", "bob"), c.action)
		assert.Equal(t, s3err.ErrAccessDenied, authorize("only", "bob", "alice"), c.action)
		assert.Equal(t, s3err.ErrAccessDenied, authorize("not", "alice", "bob"), c.action)
		assert.Equal(t, s3err.ErrNone, authorize("not", "bob", "alice"), c.action)
		assert.Equal(t, s3err.ErrNone, authorize("any", "alice", ""), c.action)
		// one that is not there is left to the action, which answers NoSuchEntity
		assert.Equal(t, s3err.ErrNone, authorize("not", "nobody", ""), c.action)
	}

	iam.credentialManager.Store = &configStore{}
	r := iamFormRequest(t, url.Values{"Action": {"GetServiceAccount"}, "ServiceAccountId": {"sa:before:bob"}})
	assert.Equal(t, s3err.ErrInternalError, iam.AuthorizeIamAction(r, &Identity{Name: "operator", PolicyNames: []string{"any"}}, "GetServiceAccount", ""))
}

// A user that is renamed after the authorization takes its keys and service accounts
// along, and the action must not go on for the new name.
func TestIamActionOnAKeyIsForTheAuthorizedOwner(t *testing.T) {
	for action, param := range map[string]url.Values{
		"GetAccessKeyLastUsed": {"AccessKeyId": {"sa-key"}},
		"GetServiceAccount":    {"ServiceAccountId": {"sa:alice:1"}},
		"UpdateServiceAccount": {"ServiceAccountId": {"sa:alice:1"}, "Status": {"Inactive"}},
		"DeleteServiceAccount": {"ServiceAccountId": {"sa:alice:1"}},
	} {
		for _, renamed := range []bool{false, true} {
			s3cfg := &iam_pb.S3ApiConfiguration{
				Identities:      []*iam_pb.Identity{{Name: "alice"}},
				ServiceAccounts: []*iam_pb.ServiceAccount{{Id: "sa:alice:1", ParentUser: "alice", Credential: &iam_pb.Credential{AccessKey: "sa-key"}}},
			}
			api := NewEmbeddedIamApiForTest()
			api.iam.credentialManager = &credential.CredentialManager{Store: &configStore{s3cfg: s3cfg}}
			require.NoError(t, api.iam.PutPolicy("alice-only", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"arn:aws:iam:::user/alice"}]}`))
			api.getS3ApiConfigurationFunc = func(loaded *iam_pb.S3ApiConfiguration) error {
				proto.Merge(loaded, s3cfg)
				return nil
			}
			api.reloadConfigurationFunc = func() error { return nil }

			form := url.Values{"Action": {action}, iamAuthorizedOwner: {"bob"}} // what a client sends there does not count
			for name, value := range param {
				form[name] = value
			}
			r := iamFormRequest(t, form)
			require.Equal(t, s3err.ErrNone, api.iam.AuthorizeIamAction(r, &Identity{Name: "operator", PolicyNames: []string{"alice-only"}}, action, ""), action)
			if renamed {
				s3cfg.Identities[0].Name, s3cfg.ServiceAccounts[0].ParentUser = "bob", "bob"
			}
			_, iamErr := api.ExecuteAction(context.Background(), r.PostForm, true, "")
			if renamed {
				require.NotNil(t, iamErr, action)
				assert.Equal(t, "ConcurrentModification", iamErr.Code, action)
			} else {
				assert.Nil(t, iamErr, action)
			}
		}
	}
}

// The role actions leave out white space around the name, which must not hide the
// role from a denial.
func TestAuthorizeIamActionOnARoleNameWithSpace(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	require.NoError(t, iam.PutPolicy("not-admin", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"*"},{"Effect":"Deny","Action":"iam:*","Resource":"arn:aws:iam:::role/admin"}]}`))
	for _, name := range []string{"admin", " admin", "admin\n"} {
		r := iamFormRequest(t, url.Values{"Action": {"PutRolePolicy"}, "RoleName": {name}})
		assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(r, &Identity{Name: "operator", PolicyNames: []string{"not-admin"}}, "PutRolePolicy", ""), "%q", name)
	}
}

// A rename takes the grant for both names, as in AWS.
func TestAuthorizeIamActionRenameNeedsBothNames(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	require.NoError(t, iam.PutPolicy("Team", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["iam:UpdateUser","iam:UpdateGroup"],"Resource":["arn:aws:iam:::user/team-*","arn:aws:iam:::group/team-*"]}]}`))
	identity := &Identity{Name: "operator", PolicyNames: []string{"Team"}}

	for action, param := range map[string]string{"UpdateUser": "UserName", "UpdateGroup": "GroupName"} {
		for newName, want := range map[string]s3err.ErrorCode{"": s3err.ErrNone, "team-b": s3err.ErrNone, "admin": s3err.ErrAccessDenied} {
			r := iamFormRequest(t, url.Values{"Action": {action}, param: {"team-a"}, "New" + param: {newName}})
			assert.Equal(t, want, iam.AuthorizeIamAction(r, identity, action, iamTargetUserName(action, r)), "%s to %q", action, newName)
		}
	}
}

// The S3 gateway takes policy/team/read for the policy "read", and weed iam for
// "team/read". A grant or a denial for one of them must not pass for the other.
func TestAuthorizeIamActionOnAPolicyWithAPath(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	for _, name := range []string{"read", "team/read"} {
		arn := "arn:aws:iam:::policy/" + name
		require.NoError(t, iam.PutPolicy("only "+name, `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"`+arn+`"}]}`))
		require.NoError(t, iam.PutPolicy("not "+name, `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"*"},{"Effect":"Deny","Action":"iam:*","Resource":"`+arn+`"}]}`))
	}
	for _, policyName := range []string{"only read", "only team/read", "not read", "not team/read"} {
		r := iamFormRequest(t, url.Values{"Action": {"CreatePolicyVersion"}, "PolicyArn": {"arn:aws:iam:::policy/team/read"}})
		assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(r, &Identity{Name: "operator", PolicyNames: []string{policyName}}, "CreatePolicyVersion", ""), policyName)
	}
}

// ListUserPolicies without a user name lists the caller's, so a policy for the caller covers it.
func TestAuthorizeIamActionOnTheCallerWithoutAName(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	require.NoError(t, iam.PutPolicy("Own", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:ListUserPolicies","Resource":"arn:aws:iam:::user/${aws:username}"}]}`))
	identity := &Identity{Name: "alice", PolicyNames: []string{"Own"}}

	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), identity, "ListUserPolicies", ""))
	assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(iamPostRequest(""), identity, "ListUserPolicies", "bob"))
}

func iamFormRequest(t *testing.T, form url.Values) *http.Request {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, "http://s3.example.com/", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	require.NoError(t, r.ParseForm())
	return r
}

func TestAuthorizeIamActionMatchesRequestTagConditions(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	require.NoError(t, iam.PutPolicy("TagButNotProd", `{"Version":"2012-10-17","Statement":[`+
		`{"Effect":"Allow","Action":["iam:CreateUser","iam:TagUser","iam:UntagUser"],"Resource":["*"]},`+
		`{"Effect":"Deny","Action":["iam:TagUser"],"Resource":["*"],"Condition":{"StringEquals":{"aws:RequestTag/env":"prod"}}},`+
		`{"Effect":"Deny","Action":["iam:UntagUser"],"Resource":["*"],"Condition":{"ForAnyValue:StringEquals":{"aws:TagKeys":["owner"]}}}]}`))
	identity := &Identity{Name: "tagger", PolicyNames: []string{"TagButNotProd"}}
	tagged := func(action, env string) *http.Request {
		return iamFormRequest(t, url.Values{"Action": {action}, "UserName": {"carol"}, "Tags.member.1.Key": {"env"}, "Tags.member.1.Value": {env}})
	}
	untag := func(key string) *http.Request {
		return iamFormRequest(t, url.Values{"Action": {"UntagUser"}, "UserName": {"carol"}, "TagKeys.member.1": {key}})
	}

	assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(tagged("CreateUser", "prod"), identity, "CreateUser", "carol"))
	assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(tagged("TagUser", "prod"), identity, "TagUser", "carol"))
	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(tagged("CreateUser", "dev"), identity, "CreateUser", "carol"))
	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(tagged("TagUser", "dev"), identity, "TagUser", "carol"))
	assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(untag("owner"), identity, "UntagUser", "carol"))
	assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(untag("env"), identity, "UntagUser", "carol"))
}

// Roles get and lose their tags under the conditions that there are for users.
func TestAuthorizeIamActionForTagsOfRoles(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	require.NoError(t, iam.PutPolicy("CreateOnly", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:CreateRole","Resource":"*"}]}`))
	require.NoError(t, iam.PutPolicy("TagButNotProd", `{"Version":"2012-10-17","Statement":[`+
		`{"Effect":"Allow","Action":["iam:CreateRole","iam:TagRole","iam:UntagRole"],"Resource":"*"},`+
		`{"Effect":"Deny","Action":"iam:TagRole","Resource":"*","Condition":{"StringEquals":{"aws:RequestTag/env":"prod"}}},`+
		`{"Effect":"Deny","Action":"iam:UntagRole","Resource":"*","Condition":{"ForAnyValue:StringEquals":{"aws:TagKeys":["owner"]}}}]}`))
	authorize := func(policyName, action, parameter, value string) s3err.ErrorCode {
		form := url.Values{"Action": {action}, "RoleName": {"app"}}
		if parameter == "env" {
			form.Set("Tags.member.1.Key", "env")
			form.Set("Tags.member.1.Value", value)
		} else if parameter != "" {
			form.Set("TagKeys.member.1", value)
		}
		return iam.AuthorizeIamAction(iamFormRequest(t, form), &Identity{Name: "operator", PolicyNames: []string{policyName}}, action, "")
	}

	assert.Equal(t, s3err.ErrNone, authorize("CreateOnly", "CreateRole", "", ""))
	assert.Equal(t, s3err.ErrAccessDenied, authorize("CreateOnly", "CreateRole", "env", "dev"), "tags need iam:TagRole")
	assert.Equal(t, s3err.ErrNone, authorize("TagButNotProd", "CreateRole", "env", "dev"))
	assert.Equal(t, s3err.ErrAccessDenied, authorize("TagButNotProd", "CreateRole", "env", "prod"))
	assert.Equal(t, s3err.ErrNone, authorize("TagButNotProd", "TagRole", "env", "dev"))
	assert.Equal(t, s3err.ErrAccessDenied, authorize("TagButNotProd", "TagRole", "env", "prod"))
	assert.Equal(t, s3err.ErrNone, authorize("TagButNotProd", "UntagRole", "key", "env"))
	assert.Equal(t, s3err.ErrAccessDenied, authorize("TagButNotProd", "UntagRole", "key", "owner"))
}

func TestAuthorizeIamActionTagConditionsComeFromTheActionsOwnFields(t *testing.T) {
	iam := newIamAuthzTestIam(t)
	require.NoError(t, iam.PutPolicy("TagOnlyTeam", `{"Version":"2012-10-17","Statement":[`+
		`{"Effect":"Allow","Action":["iam:TagUser","iam:UntagUser"],"Resource":["*"],"Condition":{"ForAnyValue:StringEquals":{"aws:TagKeys":["team"]}}}]}`))
	identity := &Identity{Name: "tagger", PolicyNames: []string{"TagOnlyTeam"}}

	tagWithUnusedRemoval := iamFormRequest(t, url.Values{"Action": {"TagUser"}, "UserName": {"carol"},
		"Tags.member.1.Key": {"env"}, "Tags.member.1.Value": {"prod"}, "TagKeys.member.1": {"team"}})
	assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(tagWithUnusedRemoval, identity, "TagUser", "carol"))
	untagWithUnusedTags := iamFormRequest(t, url.Values{"Action": {"UntagUser"}, "UserName": {"carol"},
		"TagKeys.member.1": {"env"}, "Tags.member.1.Key": {"team"}, "Tags.member.1.Value": {"x"}})
	assert.Equal(t, s3err.ErrAccessDenied, iam.AuthorizeIamAction(untagWithUnusedTags, identity, "UntagUser", "carol"))
}

// Admin on some buckets is not Admin of the users, also when the pattern for
// the bucket names happens to match an ARN.
func TestAuthorizeIamActionIgnoresAdminOfBuckets(t *testing.T) {
	iam := &IdentityAccessManagement{}
	for action, want := range map[Action]s3err.ErrorCode{
		"Admin":          s3err.ErrNone,
		"Admin:*":        s3err.ErrNone,
		"iam:CreateUser": s3err.ErrNone,
		"iam:Create*":    s3err.ErrNone,
		"Admin:a*":       s3err.ErrAccessDenied,
		"Admin:?*":       s3err.ErrAccessDenied,
		"Admin:*a*":      s3err.ErrAccessDenied,
		"Admin:archive":  s3err.ErrAccessDenied,
		"Admin:*-prod":   s3err.ErrAccessDenied,
		"Admin:*user*":   s3err.ErrAccessDenied,
		"*":              s3err.ErrNone,
		"*:*":            s3err.ErrNone,
		"*:a*":           s3err.ErrAccessDenied,
		"*:*-prod":       s3err.ErrAccessDenied,
		"*:*user*":       s3err.ErrAccessDenied,
		"Adm*:a*":        s3err.ErrAccessDenied,

		"iam:*":                                 s3err.ErrNone,
		"iam:*:arn:aws:iam:::user/*-prod":       s3err.ErrNone,
		"iam:CreateUser:arn:aws:iam:::user/new": s3err.ErrAccessDenied,
		"*:arn:aws:iam:::user/*-prod":           s3err.ErrNone,
	} {
		identity := &Identity{Name: "dev", Account: &AccountAdmin, Actions: []Action{action}}
		assert.Equal(t, want, iam.AuthorizeIamAction(iamPostRequest(""), identity, "CreateUser", "new-prod"), action)
		serviceAccount := &Identity{Name: "root", Account: &AccountAdmin, Actions: []Action{s3_constants.ACTION_ADMIN}, permissionBoundary: []Action{action}}
		assert.Equal(t, want, iam.AuthorizeIamAction(iamPostRequest(""), serviceAccount, "CreateUser", "new-prod"), "service account limited to %s", action)
	}
	for _, action := range []Action{"Admin:a*", "*:a*"} {
		identity := &Identity{Name: "dev", Account: &AccountAdmin, Actions: []Action{action}}
		assert.True(t, identity.CanDo(s3_constants.ACTION_WRITE, "archive", "key"), "%s: the buckets themselves", action)
		assert.False(t, identity.CanDo(s3_constants.ACTION_WRITE, "backup", "key"), "%s: other buckets", action)
	}
}

// PutUserPolicy stores s3:* on every resource as the Admin action. An inline
// policy still allows what the same document allows when it is attached.
func TestAuthorizeIamActionReadsInlinePolicies(t *testing.T) {
	const s3AndIamPolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:*","iam:*"],"Resource":"*"}]}`
	tests := []struct {
		name     string
		actions  []string // granted after the policy was put, as s3.configure does
		document string
		want     s3err.ErrorCode
	}{
		{"s3 on any resource", nil, dataPlanePolicy, s3err.ErrAccessDenied},
		{"s3 on any bucket", nil, strings.ReplaceAll(dataPlanePolicy, `"Resource":"*"`, `"Resource":"arn:aws:s3:::*"`), s3err.ErrAccessDenied},
		{"s3 on any bucket of a region", nil, strings.ReplaceAll(dataPlanePolicy, `"Resource":"*"`, `"Resource":"arn:aws:s3:us-east-1::*"`), s3err.ErrAccessDenied},
		{"s3 and iam", nil, s3AndIamPolicy, s3err.ErrNone},
		{"own Admin action besides a narrower policy", []string{"Admin"}, strings.ReplaceAll(dataPlanePolicy, "s3:*", "s3:GetObject"), s3err.ErrNone},
	}
	for _, tt := range tests {
		for _, integrated := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s integrated=%v", tt.name, integrated), func(t *testing.T) {
				ctx := context.Background()
				iam := newTestS3ApiServerWithMemoryIAM(t, []*iam_pb.Identity{{Name: "dev"}, {Name: "victim"}}).iam
				if integrated {
					iam.SetIAMIntegration(NewS3IAMIntegration(newTestIAMManager(t), ""))
				}
				api := NewEmbeddedIamApi(iam.credentialManager, iam, false)
				_, iamErr := api.ExecuteAction(ctx, url.Values{"Action": {"PutUserPolicy"}, "UserName": {"dev"}, "PolicyName": {"p"}, "PolicyDocument": {tt.document}}, false, "")
				require.Nil(t, iamErr)
				if tt.actions != nil {
					user, err := iam.credentialManager.GetUser(ctx, "dev")
					require.NoError(t, err)
					user.Actions = append(user.Actions, tt.actions...)
					require.NoError(t, iam.credentialManager.UpdateUser(ctx, "dev", user))
				}
				require.NoError(t, iam.LoadS3ApiConfigurationFromCredentialManager())

				dev := iam.lookupByIdentityName("dev")
				require.NotNil(t, dev)
				require.True(t, dev.isAdmin())
				for _, action := range []string{"CreateUser", "CreateAccessKey"} {
					assert.Equal(t, tt.want, iam.AuthorizeIamAction(iamPostRequest(""), dev, action, "victim"), action)
				}
				assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), dev, "CreateAccessKey", "dev"), "own keys")
				assert.Equal(t, s3err.ErrNone, iam.VerifyActionPermission(httptest.NewRequest(http.MethodPut, "/bucket/key", nil), dev, s3_constants.ACTION_WRITE, "bucket", "key"), "s3")
			})
		}
	}
}

// Inline policies of a user take effect as they are written, like attached ones.
func TestInlineUserPolicyIsKeptAsWritten(t *testing.T) {
	policy := func(statements ...string) string {
		return `{"Version":"2012-10-17","Statement":[` + strings.Join(statements, ",") + `]}`
	}
	const (
		allowS3     = `{"Effect":"Allow","Action":"s3:*","Resource":"*"}`
		allowAll    = `{"Effect":"Allow","Action":"*","Resource":"*"}`
		denyDelete  = `{"Effect":"Deny","Action":"s3:DeleteObject","Resource":"*"}`
		denySecrets = `{"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/secret/*"}`
		allowRole   = `{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"arn:aws:iam:::role/deploy"}`
		allowCreate = `{"Effect":"Allow","Action":["s3:CreateBucket","s3:GetBucketLocation"],"Resource":"arn:aws:s3:::app-*"}`
		allowUsers  = `{"Effect":"Allow","Action":"iam:CreateUser","Resource":"*"}`
		allowRead   = `{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}`
		readOthers  = `{"Effect":"Allow","Action":"s3:GetObject","NotResource":"arn:aws:s3:::bucket/secret/*"}`
	)
	type check struct {
		name           string
		method         string
		action         Action
		bucket, object string
	}
	read := check{"read", http.MethodGet, s3_constants.ACTION_READ, "bucket", "key"}
	readSecret := check{"read a secret", http.MethodGet, s3_constants.ACTION_READ, "bucket", "secret/key"}
	write := check{"write", http.MethodPut, s3_constants.ACTION_WRITE, "bucket", "key"}
	remove := check{"delete", http.MethodDelete, s3_constants.ACTION_WRITE, "bucket", "key"}
	create := check{"create a bucket", http.MethodPut, s3_constants.ACTION_ADMIN, "app-1", ""}
	createOther := check{"create another bucket", http.MethodPut, s3_constants.ACTION_ADMIN, "other", ""}
	assume := check{"assume the role", http.MethodPost, Action("sts:AssumeRole"), "arn:aws:iam:::role/deploy", ""}
	all := []check{read, readSecret, write, remove, create, createOther, assume}

	for _, tt := range []struct {
		name         string
		policies     []string
		allowed      []check
		createsUsers bool
	}{
		{"all of S3 but deletes", []string{policy(allowS3, denyDelete)}, []check{read, readSecret, write, create, createOther}, false},
		{"all but deletes", []string{policy(allowAll, denyDelete)}, []check{read, readSecret, write, create, createOther, assume}, true},
		{"the denial first", []string{policy(denySecrets, allowS3)}, []check{read, write, remove, create, createOther}, false},
		// s3:* alone is the Admin action, too, and that answers for roles here
		{"the denial in another policy", []string{policy(allowS3), policy(denyDelete)}, []check{read, readSecret, write, create, createOther, assume}, false},
		{"a denial alone", []string{policy(denyDelete)}, nil, false},
		{"a role", []string{policy(allowRole)}, []check{assume}, false},
		{"reads and a role", []string{policy(allowRead, allowRole)}, []check{read, readSecret, assume}, false},
		{"some buckets to create", []string{policy(allowCreate)}, []check{create}, false},
		{"users", []string{policy(allowUsers)}, nil, true},
		{"all objects but some", []string{policy(readOthers)}, []check{read}, false},
	} {
		for _, integrated := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s integrated=%v", tt.name, integrated), func(t *testing.T) {
				ctx := context.Background()
				iam := newTestS3ApiServerWithMemoryIAM(t, []*iam_pb.Identity{{Name: "dev"}}).iam
				if integrated {
					iam.SetIAMIntegration(NewS3IAMIntegration(newTestIAMManager(t), ""))
				}
				api := NewEmbeddedIamApi(iam.credentialManager, iam, false)
				// What a policy allowed before goes when it is replaced.
				for i, document := range append([]string{policy(allowS3)}, tt.policies...) {
					_, iamErr := api.ExecuteAction(ctx, url.Values{"Action": {"PutUserPolicy"}, "UserName": {"dev"},
						"PolicyName": {fmt.Sprint("p", max(i, 1))}, "PolicyDocument": {document}}, false, "")
					require.Nil(t, iamErr)
				}
				require.NoError(t, iam.LoadS3ApiConfigurationFromCredentialManager())

				dev := iam.lookupByIdentityName("dev")
				require.NotNil(t, dev)
				for _, c := range all {
					want := s3err.ErrAccessDenied
					if slices.Contains(tt.allowed, c) {
						want = s3err.ErrNone
					}
					r := httptest.NewRequest(c.method, "/"+c.bucket+"/"+c.object, nil)
					assert.Equal(t, want, iam.VerifyActionPermission(r, dev, c.action, c.bucket, c.object), c.name)
				}
				want := s3err.ErrAccessDenied
				if tt.createsUsers {
					want = s3err.ErrNone
				}
				assert.Equal(t, want, iam.AuthorizeIamAction(iamPostRequest(""), dev, "CreateUser", "new"), "create a user")

				resp, iamErr := api.ExecuteAction(ctx, url.Values{"Action": {"GetUserPolicy"}, "UserName": {"dev"}, "PolicyName": {"p1"}}, false, "")
				require.Nil(t, iamErr)
				assert.JSONEq(t, tt.policies[0], resp.(*iamGetUserPolicyResponse).GetUserPolicyResult.PolicyDocument)
			})
		}
	}
}
