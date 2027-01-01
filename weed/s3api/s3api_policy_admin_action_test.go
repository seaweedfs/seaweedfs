package s3api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func everyBucketPolicy(resource, cidr string) string {
	condition := ""
	if cidr != "" {
		condition = `,"Condition":{"IpAddress":{"aws:SourceIp":"` + cidr + `"}}`
	}
	return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"` + resource + `"` + condition + `}]}`
}

// The Admin action made of an s3:* policy on every bucket has lost the
// condition of the policy, so the policy decides.
func TestConditionOfPolicyOnEveryBucketHolds(t *testing.T) {
	const elsewhere, loopback = "10.99.99.0/24", "127.0.0.0/8"
	ctx := context.Background()
	for _, tt := range []struct {
		name  string
		cidrs []string
		want  s3err.ErrorCode
	}{
		{"false", []string{elsewhere}, s3err.ErrAccessDenied},
		{"true", []string{loopback}, s3err.ErrNone},
		{"false and none", []string{elsewhere, ""}, s3err.ErrNone},
	} {
		for _, via := range []string{"inline", "managed", "group"} {
			for _, integrated := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s via=%s integrated=%v", tt.name, via, integrated), func(t *testing.T) {
					iam := newTestS3ApiServerWithMemoryIAM(t, []*iam_pb.Identity{{Name: "dev"}}).iam
					if integrated {
						iam.SetIAMIntegration(NewS3IAMIntegration(newTestIAMManager(t), ""))
					}
					cm := iam.credentialManager
					user, err := cm.GetUser(ctx, "dev")
					require.NoError(t, err)
					user.Actions = []string{"Admin"}
					group := &iam_pb.Group{Name: "devs", Members: []string{"dev"}}
					for i, cidr := range tt.cidrs {
						name := fmt.Sprintf("p%d", i)
						doc, err := policy_engine.ParsePolicy(everyBucketPolicy("arn:aws:s3:::*", cidr))
						require.NoError(t, err)
						switch via {
						case "inline":
							require.NoError(t, cm.PutUserInlinePolicy(ctx, "dev", name, *doc))
						case "managed":
							require.NoError(t, cm.PutPolicy(ctx, name, *doc))
							user.PolicyNames = append(user.PolicyNames, name)
						case "group":
							require.NoError(t, cm.PutPolicy(ctx, name, *doc))
							group.PolicyNames = append(group.PolicyNames, name)
						}
					}
					require.NoError(t, cm.UpdateUser(ctx, "dev", user))
					require.NoError(t, cm.CreateGroup(ctx, group))

					check := func(t *testing.T) {
						dev := iam.lookupByIdentityName("dev")
						require.NotNil(t, dev)
						request := func(method string) *http.Request {
							r := httptest.NewRequest(method, "/bucket/key", nil)
							r.RemoteAddr = "127.0.0.1:54321"
							return r
						}
						assert.Equal(t, tt.want, iam.VerifyActionPermission(request(http.MethodPut), dev, s3_constants.ACTION_WRITE, "bucket", "key"), "write")
						assert.Equal(t, tt.want, iam.AuthorizeCopySource(request(http.MethodPut), dev, "other", "key", ""), "copy source")
						assert.Equal(t, tt.want, iam.AuthorizeObjectDelete(request(http.MethodPost), dev, "other", "key", ""), "delete by key")
					}
					require.NoError(t, iam.LoadS3ApiConfigurationFromCredentialManager())
					t.Run("loaded", check)
					pushed, err := cm.GetUser(ctx, "dev")
					require.NoError(t, err)
					require.NoError(t, storeAndUpsertIdentity(iam, pushed))
					t.Run("pushed", check)
				})
			}
		}
	}
}

// A policy or group that changes without its users has the same effect on them.
func TestConditionPutOnPolicyLaterHolds(t *testing.T) {
	const cidr = "10.99.99.0/24"
	limited, open := everyBucketPolicy("arn:aws:s3:::*", cidr), everyBucketPolicy("arn:aws:s3:::*", "")
	group := func(policies ...string) *iam_pb.Group {
		return &iam_pb.Group{Name: "devs", Members: []string{"dev"}, PolicyNames: policies}
	}
	for _, tt := range []struct {
		name     string
		attached []string
		policies map[string]string
		groups   []*iam_pb.Group
		change   func(iam *IdentityAccessManagement) error
	}{
		{"policy changed", []string{"p"}, map[string]string{"p": open}, nil,
			func(iam *IdentityAccessManagement) error { return iam.PutPolicy("p", limited) }},
		{"policy deleted", []string{"p", "q"}, map[string]string{"p": limited, "q": open}, nil,
			func(iam *IdentityAccessManagement) error { return iam.DeletePolicy("q") }},
		{"policy of group changed", nil, map[string]string{"p": open}, []*iam_pb.Group{group("p")},
			func(iam *IdentityAccessManagement) error { return iam.PutPolicy("p", limited) }},
		{"group changed", nil, map[string]string{"p": limited, "q": open}, []*iam_pb.Group{group("q")},
			func(iam *IdentityAccessManagement) error { return storeAndPutGroup(iam, group("p")) }},
		{"group removed", []string{"p"}, map[string]string{"p": limited, "q": open}, []*iam_pb.Group{group("q")},
			func(iam *IdentityAccessManagement) error { iam.RemoveGroup("devs"); return nil }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			iam := newTestS3ApiServerWithMemoryIAM(t, nil).iam
			config := &iam_pb.S3ApiConfiguration{
				Identities: []*iam_pb.Identity{{
					Name: "dev", Actions: []string{"Admin"}, PolicyNames: tt.attached,
					Credentials: []*iam_pb.Credential{{AccessKey: "devkey", SecretKey: "devsecret"}},
				}},
				ServiceAccounts: []*iam_pb.ServiceAccount{{
					Id: "sa", ParentUser: "dev", Actions: []string{"Admin"},
					Credential: &iam_pb.Credential{AccessKey: "sakey", SecretKey: "sasecret"},
				}},
				Groups: tt.groups,
			}
			for name, content := range tt.policies {
				config.Policies = append(config.Policies, &iam_pb.Policy{Name: name, Content: content})
			}
			require.NoError(t, iam.ReplaceS3ApiConfiguration(config))

			check := func(want s3err.ErrorCode) {
				for _, key := range []string{"devkey", "sakey"} {
					identity, _, found := iam.lookupByAccessKey(key)
					require.True(t, found)
					assert.Equal(t, want, iam.VerifyActionPermission(putObjectRequest(), identity, s3_constants.ACTION_WRITE, "mybucket", "file.txt"), key)
				}
			}
			held, _, _ := iam.lookupByAccessKey("devkey")
			check(s3err.ErrNone)
			require.NoError(t, tt.change(iam))
			check(s3err.ErrAccessDenied)
			assert.True(t, held.isAdmin(), "an identity in use is not modified")
			iam.RemoveIdentity("dev")
			_, _, found := iam.lookupByAccessKey("sakey")
			assert.False(t, found, "the keys go with the user")
		})
	}
}

// The stored Admin action counts again once no such policy applies.
func TestAdminActionReturnsWithoutConditionalPolicy(t *testing.T) {
	limited := everyBucketPolicy("arn:aws:s3:::*", "10.99.99.0/24")
	narrower := strings.ReplaceAll(limited, "s3:*", "s3:GetObject")
	group := func(member string, policies ...string) *iam_pb.Group {
		return &iam_pb.Group{Name: "devs", Members: []string{member}, PolicyNames: policies}
	}
	for _, tt := range []struct {
		name           string
		restrict, lift func(iam *IdentityAccessManagement) error
	}{
		{"member removed",
			func(iam *IdentityAccessManagement) error { return storeAndPutGroup(iam, group("dev", "p")) },
			func(iam *IdentityAccessManagement) error { return storeAndPutGroup(iam, group("other", "p")) }},
		{"policy detached from group",
			func(iam *IdentityAccessManagement) error { return storeAndPutGroup(iam, group("dev", "p")) },
			func(iam *IdentityAccessManagement) error { return storeAndPutGroup(iam, group("dev")) }},
		{"group removed",
			func(iam *IdentityAccessManagement) error { return storeAndPutGroup(iam, group("dev", "p")) },
			func(iam *IdentityAccessManagement) error { iam.RemoveGroup("devs"); return nil }},
		{"policy changed",
			func(iam *IdentityAccessManagement) error { return storeAndPutGroup(iam, group("dev", "p")) },
			func(iam *IdentityAccessManagement) error { return iam.PutPolicy("p", narrower) }},
		{"policy deleted",
			func(iam *IdentityAccessManagement) error { return storeAndPutGroup(iam, group("dev", "p")) },
			func(iam *IdentityAccessManagement) error { return iam.DeletePolicy("p") }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			iam := newTestS3ApiServerWithMemoryIAM(t, nil).iam
			identity := func(name string, actions ...string) *iam_pb.Identity {
				return &iam_pb.Identity{Name: name, Actions: actions,
					Credentials: []*iam_pb.Credential{{AccessKey: name + "key", SecretKey: "secret"}}}
			}
			require.NoError(t, iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
				Identities: []*iam_pb.Identity{identity("dev", "Read", "Admin"), identity("reader", "Read")},
				ServiceAccounts: []*iam_pb.ServiceAccount{{
					Id: "sa", ParentUser: "dev", Actions: []string{"Admin"},
					Credential: &iam_pb.Credential{AccessKey: "sakey", SecretKey: "secret"},
				}},
				Policies: []*iam_pb.Policy{{Name: "p", Content: limited}},
			}))
			admin := func(accessKey string) bool {
				identity, _, found := iam.lookupByAccessKey(accessKey)
				require.True(t, found)
				return identity.isAdmin()
			}
			for range 2 {
				require.NoError(t, tt.restrict(iam))
				require.NoError(t, iam.PutPolicy("p", limited))
				assert.False(t, admin("devkey"))
				assert.False(t, admin("sakey"))
				held, _, _ := iam.lookupByAccessKey("devkey")
				require.NoError(t, tt.lift(iam))
				assert.True(t, admin("devkey"))
				assert.True(t, admin("sakey"))
				assert.True(t, iam.lookupByIdentityName("dev").isAdmin())
				assert.False(t, held.isAdmin(), "an identity in use is not modified")
				assert.False(t, admin("readerkey"), "no action that is not stored")
			}

			// A user pushed without the action does not get it back.
			require.NoError(t, tt.restrict(iam))
			require.NoError(t, iam.PutPolicy("p", limited))
			require.NoError(t, storeAndUpsertIdentity(iam, identity("dev", "Read")))
			require.NoError(t, tt.lift(iam))
			assert.False(t, admin("devkey"))
		})
	}
}

// What a config file grants is no action made of a policy.
func TestStaticAdminKeepsActionBesidesPolicies(t *testing.T) {
	iam := newTestS3ApiServerWithMemoryIAM(t, nil).iam
	for _, cidr := range []string{"", "10.99.99.0/24"} {
		require.NoError(t, iam.MergeS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
			Identities: []*iam_pb.Identity{{Name: "root", Actions: []string{"Admin"}, PolicyNames: []string{"p"}}},
			Policies:   []*iam_pb.Policy{{Name: "p", Content: everyBucketPolicy("arn:aws:s3:::*", cidr)}},
		}, true, false))
		root := iam.lookupByIdentityName("root")
		require.NotNil(t, root)
		assert.Equal(t, s3err.ErrNone, iam.VerifyActionPermission(putObjectRequest(), root, s3_constants.ACTION_WRITE, "mybucket", "file.txt"))
		assert.Equal(t, s3err.ErrNone, iam.AuthorizeIamAction(iamPostRequest(""), root, "CreateUser", "new"))
	}
}

// `weed iam` stored the Admin action for managed and group policies too.
func TestAuthorizeIamActionReadsManagedPolicies(t *testing.T) {
	ctx := context.Background()
	s3AndIam := strings.ReplaceAll(everyBucketPolicy("arn:aws:s3:::*", ""), `"Resource"`, `"Sid":"s3","Resource"`)
	s3AndIam = strings.Replace(s3AndIam, `"Statement":[`, `"Statement":[{"Effect":"Allow","Action":"iam:*","Resource":"*"},`, 1)
	for _, tt := range []struct {
		name, document string
		want           s3err.ErrorCode
	}{
		{"s3 on any bucket", everyBucketPolicy("arn:aws:s3:::*", ""), s3err.ErrAccessDenied},
		{"s3 and iam", s3AndIam, s3err.ErrNone},
		{"s3 on any resource, which it made no action of", everyBucketPolicy("*", ""), s3err.ErrNone},
		{"narrower policy", strings.ReplaceAll(everyBucketPolicy("arn:aws:s3:::*", ""), "s3:*", "s3:GetObject"), s3err.ErrNone},
	} {
		for _, via := range []string{"user", "group", "group inline"} {
			t.Run(tt.name+" via "+via, func(t *testing.T) {
				iam := newTestS3ApiServerWithMemoryIAM(t, []*iam_pb.Identity{{Name: "dev"}, {Name: "victim"}}).iam
				cm := iam.credentialManager
				doc, err := policy_engine.ParsePolicy(tt.document)
				require.NoError(t, err)
				require.NoError(t, cm.PutPolicy(ctx, "p", *doc))
				user, err := cm.GetUser(ctx, "dev")
				require.NoError(t, err)
				user.Actions = []string{"Admin"}
				group := &iam_pb.Group{Name: "devs", Members: []string{"dev"}}
				switch via {
				case "user":
					user.PolicyNames = []string{"p"}
				case "group":
					group.PolicyNames = []string{"p"}
				}
				require.NoError(t, cm.UpdateUser(ctx, "dev", user))
				require.NoError(t, cm.CreateGroup(ctx, group))
				if via == "group inline" {
					_, iamErr := NewEmbeddedIamApi(cm, iam, false).ExecuteAction(ctx, url.Values{
						"Action": {"PutGroupPolicy"}, "GroupName": {"devs"}, "PolicyName": {"p"}, "PolicyDocument": {tt.document},
					}, false, "")
					require.Nil(t, iamErr)
				}
				require.NoError(t, iam.LoadS3ApiConfigurationFromCredentialManager())

				dev := iam.lookupByIdentityName("dev")
				require.NotNil(t, dev)
				for _, action := range []string{"CreateUser", "CreateAccessKey"} {
					assert.Equal(t, tt.want, iam.AuthorizeIamAction(iamPostRequest(""), dev, action, "victim"), action)
				}
				assert.Equal(t, s3err.ErrNone, iam.VerifyActionPermission(putObjectRequest(), dev, s3_constants.ACTION_WRITE, "mybucket", "file.txt"), "s3")
			})
		}
	}
}

// No action of an identity stands for "Action":"*", so PutUserPolicy refused such a
// policy. The document decides, as that of a managed policy does.
func TestInlinePolicyOfEveryAction(t *testing.T) {
	policyOn := func(resource, cidr string) string {
		return strings.Replace(everyBucketPolicy(resource, cidr), "s3:*", "*", 1)
	}
	const allowed, denied = s3err.ErrNone, s3err.ErrAccessDenied
	for _, tt := range []struct {
		name, document           string
		inBucket, elsewhere, iam s3err.ErrorCode
	}{
		{"on everything", policyOn("*", ""), allowed, allowed, allowed},
		{"on one bucket", policyOn("arn:aws:s3:::mybucket/*", ""), allowed, denied, denied},
		{"under a condition that is false", policyOn("*", "10.99.99.0/24"), denied, denied, denied},
	} {
		for _, action := range []string{"PutUserPolicy", "PutGroupPolicy"} {
			t.Run(tt.name+" by "+action, func(t *testing.T) {
				ctx := context.Background()
				iam := newTestS3ApiServerWithMemoryIAM(t, []*iam_pb.Identity{{Name: "dev"}, {Name: "victim"}}).iam
				require.NoError(t, iam.credentialManager.CreateGroup(ctx, &iam_pb.Group{Name: "devs", Members: []string{"dev"}}))
				_, iamErr := NewEmbeddedIamApi(iam.credentialManager, iam, false).ExecuteAction(ctx, url.Values{
					"Action": {action}, "UserName": {"dev"}, "GroupName": {"devs"}, "PolicyName": {"p"}, "PolicyDocument": {tt.document},
				}, false, "")
				require.Nil(t, iamErr)
				require.NoError(t, iam.LoadS3ApiConfigurationFromCredentialManager())

				dev := iam.lookupByIdentityName("dev")
				require.NotNil(t, dev)
				assert.Equal(t, tt.inBucket, iam.VerifyActionPermission(putObjectRequest(), dev, s3_constants.ACTION_WRITE, "mybucket", "file.txt"), "mybucket")
				assert.Equal(t, tt.elsewhere, iam.VerifyActionPermission(putObjectRequest(), dev, s3_constants.ACTION_WRITE, "other", "file.txt"), "other")
				assert.Equal(t, tt.iam, iam.AuthorizeIamAction(iamPostRequest(""), dev, "CreateUser", "victim"), "CreateUser")
			})
		}
	}
}
