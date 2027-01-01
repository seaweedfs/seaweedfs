package ldap

import (
	"context"
	"encoding/asn1"
	"net"
	"testing"

	"github.com/go-ldap/ldap/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// startDirectory runs a directory that accepts every bind and answers every
// search with the entry uid=alice, as a loose matching rule does.
func startDirectory(t *testing.T) string {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { listener.Close() })

	type attribute struct {
		Type   []byte
		Values [][]byte `asn1:"set"`
	}
	entry, err := asn1.MarshalWithParams(struct {
		DN         []byte
		Attributes []attribute
	}{[]byte("uid=alice,dc=example,dc=org"), []attribute{{[]byte("uid"), [][]byte{[]byte("alice")}}}}, "application,tag:4")
	require.NoError(t, err)

	type message struct {
		ID int
		Op asn1.RawValue
	}
	serve := func(conn net.Conn) {
		defer conn.Close()
		reply := func(id int, op asn1.RawValue) {
			data, _ := asn1.Marshal(message{id, op})
			conn.Write(data)
		}
		success := func(tag int) asn1.RawValue {
			return asn1.RawValue{Class: asn1.ClassApplication, Tag: tag, IsCompound: true,
				Bytes: []byte{0x0a, 0x01, 0x00, 0x04, 0x00, 0x04, 0x00}}
		}
		var pending []byte
		buf := make([]byte, 4096)
		for {
			n, err := conn.Read(buf)
			if err != nil {
				return
			}
			pending = append(pending, buf[:n]...)
			var request message
			rest, err := asn1.Unmarshal(pending, &request)
			if err != nil {
				continue // the rest of the request is still to come
			}
			pending = rest
			switch request.Op.Tag {
			case ldap.ApplicationSearchRequest:
				reply(request.ID, asn1.RawValue{FullBytes: entry})
				reply(request.ID, success(ldap.ApplicationSearchResultDone))
			case ldap.ApplicationBindRequest:
				reply(request.ID, success(ldap.ApplicationBindResponse))
			}
		}
	}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go serve(conn)
		}
	}()
	return "ldap://" + listener.Addr().String()
}

func TestIdentityIsNamedAfterTheEntry(t *testing.T) {
	p := NewLDAPProvider("directory")
	require.NoError(t, p.Initialize(&LDAPConfig{Server: startDirectory(t), BaseDN: "dc=example,dc=org", UserFilter: "(uid=%s)"}))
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
	entry := ldap.NewEntry("cn=Alice A,dc=example,dc=org", map[string][]string{
		"sAMAccountName": {"alice"},
		"cn":             {"al", "Alice A"},
		"mail":           {"alice@example.org", "al@example.org"},
		"description":    {""},
	})

	for attribute, want := range map[string]string{"samaccountname": "alice", "cn": "Alice A"} {
		userID, err := entryUserID(entry, attribute)
		require.NoError(t, err, attribute)
		assert.Equal(t, want, userID, attribute)
	}
	for _, attribute := range []string{"uid", "mail", "description"} {
		_, err := entryUserID(entry, attribute)
		assert.Error(t, err, attribute)
	}
}
