package sts

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSessionOwners(t *testing.T) {
	service := func(accountID string) *STSService { return &STSService{Config: &STSConfig{AccountId: accountID}} }
	app := []string{"arn:aws:iam:::role/app", "arn:aws:iam::role/app", "arn:aws:iam::000000000000:role/app"}
	for issuedFor, want := range map[string][]string{
		"arn:aws:iam:::role/app":                             app,
		"arn:aws:iam::role/app":                              app,
		"arn:aws:iam::000000000000:role/app":                 app,
		"arn:aws:iam::999999999999:role/app":                 app, // the account is what the caller wrote
		"arn:aws:iam::000000000000:user/app":                 {"arn:aws:iam::000000000000:user/app"},
		"arn:aws:sts::000000000000:assumed-role/app/session": nil,
		"arn:aws:sts::000000000000:federated-user/app":       nil,
		ClaimBasedPolicyRoleArn:                              nil,
		"":                                                   nil,
	} {
		// The principal is the same for a role and a user of that name.
		session := &SessionInfo{RoleArn: issuedFor, Principal: "arn:aws:sts::000000000000:assumed-role/app/session"}
		require.Equal(t, want, service("").SessionOwners(session), issuedFor)
	}
	require.Equal(t, append(app, "arn:aws:iam::111122223333:role/app"), service("111122223333").SessionOwners(&SessionInfo{RoleArn: "arn:aws:iam:::role/app"}))
	require.Nil(t, service("").SessionOwners(nil))
	ofRole := &SessionInfo{RoleArn: ClaimBasedPolicyRoleArn, RoleId: "AROA"}
	require.Equal(t, service("").RoleARNs(ClaimBasedPolicyRoleArn), service("").SessionOwners(ofRole), "a real role of that name")
}
