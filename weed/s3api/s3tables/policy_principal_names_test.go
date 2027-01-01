package s3tables

import (
	"encoding/json"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/iam/utils"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
)

const principalNamesBucket = "arn:aws:s3tables:us-east-1:000000000000:bucket/b"

// allowedBy and deniedBy have a policy with one statement for the principal decide.
func allowedBy(t *testing.T, named interface{}, principal string, ctx *PolicyContext) bool {
	return CheckPermissionWithContext("GetTable", principal, "owner", statementFor(t, "Allow", named), principalNamesBucket, ctx)
}

func deniedBy(t *testing.T, named interface{}, principal string, ctx *PolicyContext) bool {
	granted := *ctx
	granted.IdentityActions = []string{"s3tables:GetTable"}
	return !CheckPermissionWithContext("GetTable", principal, "owner", statementFor(t, "Deny", named), principalNamesBucket, &granted)
}

func statementFor(t *testing.T, effect string, named interface{}) string {
	principal, err := json.Marshal(named)
	if err != nil {
		t.Fatal(err)
	}
	return `{"Version":"2012-10-17","Statement":[{"Effect":"` + effect + `","Principal":` + string(principal) + `,"Action":"s3tables:GetTable","Resource":"*"}]}`
}

// An ARN or an account as the principal is for the same callers as in a bucket policy.
func TestPrincipalNamesCallersAsInBucketPolicy(t *testing.T) {
	const account = "000123456789"
	callers := []struct {
		name, principal string
		arns            []string
	}{
		{"user with an account", account, []string{"arn:aws:iam::000000000000:user/mallory"}},
		{"session of a role", "session-id", []string{"arn:aws:sts::000000000000:assumed-role/Contractor/s1",
			"arn:aws:iam:::role/Contractor", "arn:aws:iam::role/Contractor", "arn:aws:iam::000000000000:role/Contractor"}},
		{"session without an account in its ARN", "session-id", []string{"arn:aws:sts::assumed-role/Contractor/s1", "arn:aws:iam::000000000000:role/Contractor"}},
		{"session of a user", "session-id", []string{"arn:aws:sts::000000000000:assumed-role/mallory/s1", "arn:aws:iam::000000000000:user/mallory"}},
		{"session in another account", "session-id", []string{"arn:aws:sts::111122223333:assumed-role/Contractor/s1", "arn:aws:iam::111122223333:role/Contractor"}},
	}
	for _, named := range []string{
		"arn:aws:iam::000000000000:user/mallory",
		"arn:aws:iam::000000000000:user/mal*",
		"arn:aws:iam::*:user/mallory",
		"arn:aws:iam::000000000000:user/trudy",
		"arn:aws:iam::111122223333:user/mallory",
		"arn:aws:iam::role/Contractor",
		"arn:aws:iam::000000000000:role/Contractor",
		"arn:aws:iam::000000000000:role/Contr*",
		"arn:aws:iam::*:role/Contractor",
		"arn:aws:iam::000000000000:role/Other",
		"arn:aws:sts::000000000000:assumed-role/Contractor/s1",
		"arn:aws:sts::assumed-role/Contractor/s?",
		"arn:aws:sts::000000000000:assumed-role/Contractor/s?",
		"arn:aws:sts::000000000000:assumed-role/Contractor/s2",
		"000000000000",
		"arn:aws:iam::000000000000:root",
		"111122223333",
		"arn:aws:iam::111122223333:root",
		"arn:aws:iam::444455556666:root",
	} {
		for _, caller := range callers {
			ctx := &PolicyContext{CallerArns: caller.arns}
			for effect, got := range map[string]bool{"Allow": allowedBy(t, named, caller.principal, ctx), "Deny": deniedBy(t, named, caller.principal, ctx)} {
				var doc policy_engine.PolicyDocument
				if err := json.Unmarshal([]byte(statementFor(t, effect, named)), &doc); err != nil {
					t.Fatal(err)
				}
				compiled, err := policy_engine.CompilePolicy(&doc)
				if err != nil {
					t.Fatal(err)
				}
				want := compiled.Statements[0].EvaluateStatement(&policy_engine.PolicyEvaluationArgs{
					Action: "s3tables:GetTable", Resource: principalNamesBucket, Principal: caller.arns[0], SessionOwners: caller.arns[1:],
					Accounts: utils.AccountNames(caller.arns[0], DefaultAccountID),
				})
				if got != want {
					t.Errorf("%s for %s, %s: applies %v, in a bucket policy %v", effect, named, caller.name, got, want)
				}
				if list := map[string]interface{}{"AWS": []string{"arn:aws:iam::000000000000:user/x", named}}; effect == "Deny" && deniedBy(t, list, caller.principal, ctx) != want {
					t.Errorf("%s for %v, %s: want %v", effect, list, caller.name, want)
				}
			}
		}
	}

	// The account that a user has in the configuration is named in both ways, too.
	ctx := &PolicyContext{CallerArns: callers[0].arns}
	for _, named := range []string{account, "arn:aws:iam::" + account + ":root"} {
		if !deniedBy(t, named, account, ctx) {
			t.Errorf("Deny for %s does not apply to a user in the account", named)
		}
	}
	if allowedBy(t, "arn:aws:iam::"+account+":root", account, ctx) {
		t.Error("an Allow for the account grants a user in it")
	}
}

// A name without an ARN is for the user or the OIDC subject with that name.
func TestDenyForBareName(t *testing.T) {
	user := &PolicyContext{CallerArns: []string{"arn:aws:iam::000000000000:user/mallory"}}
	role := &PolicyContext{CallerArns: []string{"arn:aws:sts::000000000000:assumed-role/Contractor/mallory", "arn:aws:iam::000000000000:role/Contractor"}}
	userSession := &PolicyContext{CallerArns: []string{"arn:aws:sts::000000000000:assumed-role/mallory/s1", "arn:aws:iam::000000000000:user/mallory"}}
	for _, named := range []string{"mallory", "mal*"} {
		if !deniedBy(t, named, "000123456789", user) || !deniedBy(t, named, "session-id", userSession) {
			t.Errorf("Deny for %s does not apply to a user with an account", named)
		}
		// The caller picks the name of a session.
		if deniedBy(t, named, "session-id", role) {
			t.Errorf("Deny for %s applies to a session with that name", named)
		}
		if allowedBy(t, named, "000123456789", user) {
			t.Errorf("Allow for %s is for a user who has an account with another name", named)
		}
	}
	// A pattern for names is none for ARNs.
	if deniedBy(t, "a*", "000123456789", user) || allowedBy(t, "a*", "000123456789", user) || allowedBy(t, "*mallory", "000123456789", user) {
		t.Error("a pattern without an ARN matches the ARN of the caller")
	}

	principal := sts.ComputeParentUser("eve", "corp-idp")
	for _, issuers := range [][]string{nil, {"corp-idp"}, {"corp-idp", "partner-idp"}} {
		ctx := &PolicyContext{TrustedIssuers: issuers, Subject: "eve", IsLocalAccountID: func(id string) bool { return id == "bob" }}
		for _, named := range []string{"eve", "ev*"} {
			if !deniedBy(t, named, principal, ctx) {
				t.Errorf("with the issuers %v, Deny for %s does not apply to the subject", issuers, named)
			}
			if got, want := allowedBy(t, named, principal, ctx), len(issuers) == 1; got != want {
				t.Errorf("with the issuers %v, Allow for %s: got %v, want %v", issuers, named, got, want)
			}
		}
		if deniedBy(t, "adam", principal, ctx) {
			t.Errorf("with the issuers %v, a Deny for another subject applies", issuers)
		}
		ctx.Subject = "bob"
		if deniedBy(t, "bob", sts.ComputeParentUser("bob", "corp-idp"), ctx) {
			t.Errorf("with the issuers %v, a Deny for a local account applies to the subject", issuers)
		}
	}
}
