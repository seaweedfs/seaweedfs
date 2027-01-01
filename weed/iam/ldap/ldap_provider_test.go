package ldap

import (
	"context"
	"strings"
	"testing"

	"github.com/go-ldap/ldap/v3"
	"github.com/seaweedfs/seaweedfs/weed/iam/ldap/ldaptest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIdentityIsNamedAfterTheEntry(t *testing.T) {
	p := NewLDAPProvider("directory")
	require.NoError(t, p.Initialize(&LDAPConfig{Server: ldaptest.StartDirectory(t), BaseDN: "dc=example,dc=org", UserFilter: "(uid=%s)"}))
	defer p.Close()

	for _, typed := range []string{"alice", "Alice", "alice "} {
		identity, err := p.Authenticate(context.Background(), typed+":password")
		require.NoError(t, err)
		assert.Equal(t, "alice", identity.UserID, "Authenticate(%q)", typed)

		claims, err := p.ValidateToken(context.Background(), typed+":password")
		require.NoError(t, err)
		assert.Equal(t, "alice", claims.Subject, "ValidateToken(%q)", typed)

		identity, err = p.GetUserInfo(context.Background(), typed)
		require.NoError(t, err)
		assert.Equal(t, "alice", identity.UserID, "GetUserInfo(%q)", typed)
	}
}

func TestUIDAttributeDefaultsToTheSearchedOne(t *testing.T) {
	tests := []struct {
		filter     string
		configured string
		want       string
	}{
		{"", "", "cn"},
		{"(uid=%s)", "", "uid"},
		{"(&(objectClass=user)(sAMAccountName=%s))", "", "sAMAccountName"},
		{"(|(uid=%[1]s)(mail=%[1]s))", "", "uid"},
		{"(cn:caseExactMatch:=%s)", "", "cn"},
		{"(mail=%s@example.org)", "", "uid"},
		{"(mail=%s)", "uid", "uid"},
	}
	for _, tt := range tests {
		t.Run(tt.filter, func(t *testing.T) {
			p := NewLDAPProvider("directory")
			require.NoError(t, p.Initialize(&LDAPConfig{
				Server:     "ldap://127.0.0.1:389",
				BaseDN:     "dc=example,dc=org",
				UserFilter: tt.filter,
				Attributes: LDAPAttributes{UID: tt.configured},
			}))
			assert.Equal(t, tt.want, p.config.Attributes.UID)
		})
	}
}

func TestEntryUserID(t *testing.T) {
	const dn = "cn=Alice A,dc=example,dc=org"
	tests := []struct {
		name   string
		stored string
		values []string
		want   string // empty: refused
	}{
		{"one value", "uid", []string{"alice"}, "alice"},
		{"attribute name in another case", "UID", []string{"alice"}, "alice"},
		{"no value", "uid", nil, ""},
		{"empty value", "uid", []string{""}, ""},
		{"several values, none in the DN", "uid", []string{"alice", "al"}, ""},
		{"several values, one in the DN", "cn", []string{"al", "Alice A"}, "Alice A"},
		{"the DN has another case", "cn", []string{"al", "alice a"}, "alice a"},
		{"exact value last", "cn", []string{"alice a", "Alice A"}, "Alice A"},
		{"exact value first", "cn", []string{"Alice A", "alice a"}, "Alice A"},
		{"two values differ from the DN in case", "cn", []string{"alice a", "ALICE A"}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			entry := ldap.NewEntry(dn, map[string][]string{tt.stored: tt.values})
			userID, err := entryUserID(entry, strings.ToLower(tt.stored))
			assert.Equal(t, tt.want, userID)
			assert.Equal(t, tt.want == "", err != nil, "error: %v", err)
		})
	}
}
