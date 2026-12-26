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

// A role session reports its role as aws:PrincipalArn.
func TestSetPrincipalContextPrincipalArn(t *testing.T) {
	for principal, want := range map[string]string{
		"arn:aws:sts::000000000000:assumed-role/r/s":   "arn:aws:iam::000000000000:role/r",
		"arn:aws:sts::000000000000:federated-user/bob": "arn:aws:sts::000000000000:federated-user/bob",
		"arn:aws:iam::000000000000:user/alice":         "arn:aws:iam::000000000000:user/alice",
	} {
		ctx := map[string]interface{}{"aws:PrincipalArn": "stale"}
		setPrincipalContext(ctx, principal, nil)
		if got := ctx["aws:PrincipalArn"]; got != want {
			t.Errorf("%s: aws:PrincipalArn = %v, want %v", principal, got, want)
		}
	}
}
