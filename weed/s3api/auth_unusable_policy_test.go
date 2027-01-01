package s3api

import (
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
)

// Who has a policy that cannot be used is refused, whatever else is attached. The
// other policies and those who have only them are not affected.
func TestUnusableAttachedPolicy(t *testing.T) {
	for name, document := range map[string]string{
		"not JSON":     `{`,
		"empty":        ``,
		"no version":   `{"Statement":[{"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::docs/*"}]}`,
		"no statement": `{"Version":"2012-10-17","Statement":[]}`,
		"no action":    `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Resource":"arn:aws:s3:::docs/*"}]}`,
	} {
		for _, withManager := range []bool{true, false} {
			iam := &IdentityAccessManagement{groups: map[string]*iam_pb.Group{}, userGroups: map[string][]string{}}
			step := name + ", no IAM manager"
			if withManager {
				step = name + ", IAM manager"
				iam.SetIAMIntegration(NewS3IAMIntegration(newTestIAMManager(t), ""))
			}
			require.NoError(t, iam.PutPolicy("read", readDocsDocument))
			require.NoError(t, iam.PutPolicy("unusable", readDocsDocument))
			require.NoError(t, storeAndPutGroup(iam, &iam_pb.Group{Name: "team", Members: []string{"member"}, PolicyNames: []string{"unusable"}}))

			requireRead := func(want s3err.ErrorCode, when, user string, policies ...string) {
				t.Helper()
				r := httptest.NewRequest("GET", "/docs/key", nil)
				identity := &Identity{Name: user, Account: &AccountAdmin, PrincipalArn: generatePrincipalArn(user), PolicyNames: policies}
				require.Equal(t, want, iam.VerifyActionPermission(r, identity, s3_constants.ACTION_READ, "docs", "key"), "%s: %s", step, when)
				require.Equal(t, want == s3err.ErrNone, iam.evaluateAttachedIAMPolicies(r, identity, s3_constants.ACTION_READ, "docs", "key") == attachedIAMPolicyAllow, "%s: %s, gateway's engine", step, when)
			}
			requireRead(s3err.ErrNone, "before", "test", "read", "unusable")

			require.NoError(t, iam.PutPolicy("unusable", document))
			for _, when := range []string{"put", "loaded"} {
				requireRead(s3err.ErrAccessDenied, when, "test", "read", "unusable")
				requireRead(s3err.ErrAccessDenied, when+", through a group", "member", "read")
				requireRead(s3err.ErrNone, when+", not attached", "test", "read")
				iam.m.Lock()
				iam.rebuildIAMPolicyEngineLocked()
				iam.m.Unlock()
				iam.resyncIAMManagerPolicies()
			}

			require.NoError(t, iam.PutPolicy("unusable", readPicsDocument))
			requireRead(s3err.ErrNone, "replaced", "test", "read", "unusable")
		}
	}
}

// The gateway's own engine has no NotAction. The IAM manager has, and decides.
func TestPolicyOnlyTheIAMManagerCanUse(t *testing.T) {
	iam := &IdentityAccessManagement{}
	// Loaded before the manager is known.
	require.NoError(t, iam.PutPolicy("read", readDocsDocument))
	require.NoError(t, iam.PutPolicy("keep", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","NotAction":"s3:GetObject","Resource":"*"}]}`))
	iam.SetIAMIntegration(NewS3IAMIntegration(newTestIAMManager(t), ""))

	identity := &Identity{Name: "test", Account: &AccountAdmin, PrincipalArn: generatePrincipalArn("test"), PolicyNames: []string{"read", "keep"}}
	r := httptest.NewRequest("GET", "/docs/key", nil)
	require.Equal(t, s3err.ErrNone, iam.VerifyActionPermission(r, identity, s3_constants.ACTION_READ, "docs", "key"))
}
