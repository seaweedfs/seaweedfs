package integration

import "testing"

// aws:PrincipalType comes from the principal, never from a claim of the same name.
func TestSetPrincipalContextDerivesPrincipalType(t *testing.T) {
	for principal, want := range map[string]interface{}{
		"arn:aws:sts::000000000000:assumed-role/r/s": "AssumedRole",
		"arn:aws:iam::000000000000:user/alice":       "IAMUser",
		"anonymous":                                  nil,
	} {
		ctx := map[string]interface{}{"aws:principaltype": "IAMUser"}
		setPrincipalContext(ctx, principal, nil)
		if got := ctx["aws:principaltype"]; got != want {
			t.Errorf("%s: aws:principaltype = %v, want %v", principal, got, want)
		}
	}
}

// aws:PrincipalAccount is the account in the principal's ARN, of a user as of
// a role session.
func TestPrincipalAccountComesFromThePrincipal(t *testing.T) {
	for principal, want := range map[string]interface{}{
		"arn:aws:iam::111122223333:user/dev":                    "111122223333",
		"arn:aws:iam::111122223333:role/worker":                 "111122223333",
		"arn:aws:sts::111122223333:assumed-role/worker/session": "111122223333",
		"arn:aws:iam:::user/dev":                                nil,
		"arn:aws:sts::assumed-role/worker/session":              nil,
	} {
		ctx := map[string]interface{}{}
		setPrincipalContext(ctx, principal, nil)
		if got := ctx["aws:PrincipalAccount"]; got != want {
			t.Errorf("%s: aws:PrincipalAccount = %v, want %v", principal, got, want)
		}
	}
}
