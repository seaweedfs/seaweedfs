package s3tables

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
)

// Policies stored before these elements were refused are still evaluated. A Deny applies
// to what NotPrincipal and NotAction do not name, and an Allow with one of them or with
// NotResource does not grant.
func TestStoredPolicyWithNegatedElements(t *testing.T) {
	const (
		bucket   = "arn:aws:s3tables:us-east-1:000000000000:bucket/b"
		table    = bucket + "/table/t"
		ownerArn = "arn:aws:iam::000000000000:user/owner"
		role     = "arn:aws:iam::000000000000:role/app"
		session  = "arn:aws:sts::000000000000:assumed-role/app/s"
		allow    = `{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"},`
	)
	// An OIDC user has no identity but the id, which is also what the user owns tables under.
	oidcUser := sts.ComputeParentUser("alice-sub", "corp-idp")
	arns := map[string][]string{"owner": {ownerArn}, "session-id": {session, role}, oidcUser: {session, role}}
	for _, tc := range []struct {
		statements, principal, operation string
		want                             bool
	}{
		{allow + `{"Effect":"Deny","Principal":"bob","NotAction":"s3tables:Get*","Resource":"*"}`, "bob", "DeleteTable", false},
		{allow + `{"Effect":"Deny","Principal":"bob","NotAction":"s3tables:Get*","Resource":"*"}`, "bob", "GetTable", true},
		{allow + `{"Effect":"Deny","Principal":"bob","NotAction":"s3tables:Get*","Resource":"*"}`, "alice", "DeleteTable", true},
		{allow + `{"Effect":"Deny","Principal":"bob","notaction":["s3tables:Get*"],"Resource":"*"}`, "bob", "DeleteTable", false},
		{allow + `{"Effect":"Deny","Principal":"bob","Action":[],"NotAction":"s3tables:Get*","Resource":"*"}`, "bob", "DeleteTable", false},
		{allow + `{"Effect":"Deny","Principal":"bob","NotAction":"s3tables:Get*","Resource":"arn:aws:s3tables:::other"}`, "bob", "DeleteTable", true},
		{allow + `{"Effect":"Deny","NotPrincipal":"owner","Action":"s3tables:*","Resource":"*"}`, "bob", "DeleteTable", false},
		{allow + `{"Effect":"Deny","NotPrincipal":"owner","Action":"s3tables:*","Resource":"*"}`, "owner", "DeleteTable", true},
		{allow + `{"Effect":"Deny","NotPrincipal":{"AWS":["` + ownerArn + `"]},"Action":"s3tables:*","Resource":"*"}`, "bob", "DeleteTable", false},
		{allow + `{"Effect":"Deny","NotPrincipal":{"AWS":["` + ownerArn + `"]},"Action":"s3tables:*","Resource":"*"}`, "owner", "DeleteTable", true},
		// The name of a user in another account does not except the user.
		{allow + `{"Effect":"Deny","NotPrincipal":"arn:aws:iam::111111111111:user/bob","Action":"s3tables:*","Resource":"*"}`, "bob", "DeleteTable", false},
		// As in bucket policies, a session has to be named itself.
		{allow + `{"Effect":"Deny","NotPrincipal":"` + role + `","Action":"s3tables:*","Resource":"*"}`, "session-id", "DeleteTable", false},
		{allow + `{"Effect":"Deny","NotPrincipal":["` + role + `","` + session + `"],"Action":"s3tables:*","Resource":"*"}`, "session-id", "DeleteTable", true},
		{allow + `{"Effect":"Deny","NotPrincipal":"` + role + `","Action":"s3tables:*","Resource":"*"}`, oidcUser, "DeleteTable", false},
		// Patterns as well.
		{allow + `{"Effect":"Deny","NotPrincipal":"arn:aws:iam::000000000000:user/own*","Action":"s3tables:*","Resource":"*"}`, "owner", "DeleteTable", true},
		{allow + `{"Effect":"Deny","NotPrincipal":"arn:aws:iam::000000000000:user/oth*","Action":"s3tables:*","Resource":"*"}`, "owner", "DeleteTable", false},
		{allow + `{"Effect":"Deny","NotPrincipal":"arn:aws:sts::000000000000:assumed-role/app/*","Action":"s3tables:*","Resource":"*"}`, "session-id", "DeleteTable", true},
		{allow + `{"Effect":"Deny","NotPrincipal":"arn:aws:iam::000000000000:role/*","Action":"s3tables:*","Resource":"*"}`, "session-id", "DeleteTable", false},
		{allow + `{"Effect":"Deny","NotPrincipal":"` + oidcUser + `","Action":"s3tables:*","Resource":"*"}`, oidcUser, "DeleteTable", true},
		{allow + `{"Effect":"Deny","NotPrincipal":"owner","NotAction":"s3tables:Get*","Resource":"*"}`, "bob", "DeleteTable", false},
		{allow + `{"Effect":"Deny","NotPrincipal":"owner","NotAction":"s3tables:Get*","Resource":"*"}`, "bob", "GetTable", true},
		{allow + `{"Effect":"Deny","Principal":"bob","Action":"s3tables:*","NotResource":"` + table + `"}`, "bob", "DeleteTable", false},
		// Null is the same as no element.
		{allow + `{"Effect":"Deny","Principal":"bob","NotPrincipal":null,"Action":"s3tables:*","Resource":"*"}`, "alice", "DeleteTable", true},
		{`{"Effect":"Allow","Principal":"bob","Action":"s3tables:*","Resource":"*","NotResource":null}`, "bob", "DeleteTable", true},
		{`{"Effect":"Allow","Principal":"bob","Action":"s3tables:*","NotResource":"` + table + `"}`, "bob", "DeleteTable", false},
		{`{"Effect":"Allow","Principal":"bob","Action":"s3tables:*","notresource":["` + table + `"]}`, "bob", "DeleteTable", false},
		{`{"Effect":"Allow","Principal":"bob","Action":"s3tables:*","NotAction":"s3tables:DeleteTable","Resource":"*"}`, "bob", "DeleteTable", false},
		{`{"Effect":"Allow","Principal":"*","NotPrincipal":"bob","Action":"s3tables:*","Resource":"*"}`, "bob", "DeleteTable", false},
	} {
		ctx := &PolicyContext{CallerArns: arns[tc.principal]}
		policy := `{"Statement":[` + tc.statements + `]}`
		if got := CheckPermissionWithContext(tc.operation, tc.principal, "owner", policy, table, ctx); got != tc.want {
			t.Errorf("%s by %s with %s: got %v, want %v", tc.operation, tc.principal, policy, got, tc.want)
		}
		// The same with the policy on the table's bucket.
		if got := CheckTableOrBucketPermission(tc.operation, tc.principal, "owner", "", table, "owner", policy, bucket, ctx); got != tc.want {
			t.Errorf("%s by %s with bucket policy %s: got %v, want %v", tc.operation, tc.principal, policy, got, tc.want)
		}
	}
}
