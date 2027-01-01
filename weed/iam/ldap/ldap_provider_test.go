package ldap

import (
	"context"
	"crypto/tls"
	"encoding/asn1"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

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

func TestAuthenticateGivesUpOnASilentServer(t *testing.T) {
	// the kernel takes the connection, and nobody answers
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()

	p := NewLDAPProvider("test")
	if err := p.Initialize(&LDAPConfig{
		Server:            "ldap://" + lis.Addr().String(),
		BindDN:            "cn=admin",
		BindPassword:      "admin",
		BaseDN:            "dc=example",
		ConnectionTimeout: 100 * time.Millisecond,
	}); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := p.Authenticate(context.Background(), "alice:secret")
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Error("authenticated without an answer")
		}
	case <-time.After(5 * time.Second):
		t.Error("still waits for the server")
	}
}

// startTLSDone is the answer that the directory is ready for the handshake.
var startTLSDone = []byte{0x30, 0x0c, 0x02, 0x01, 0x01, 0x78, 0x07, 0x0a, 0x01, 0x00, 0x04, 0x00, 0x04, 0x00}

func TestStartTLSChecksTheNameOfTheServer(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()
	asked := make(chan string, 1)
	go func() {
		conn, err := lis.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		conn.Read(make([]byte, 4096))
		conn.Write(startTLSDone)
		tls.Server(conn, &tls.Config{GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			asked <- hello.ServerName
			return nil, errors.New("no certificate")
		}}).Handshake()
	}()

	p := NewLDAPProvider("test")
	_, port, _ := net.SplitHostPort(lis.Addr().String())
	require.NoError(t, p.Initialize(&LDAPConfig{Server: "ldap://localhost:" + port, BaseDN: "dc=example", UseTLS: true}))
	_, err = p.Authenticate(context.Background(), "alice:secret")
	require.Error(t, err)
	select {
	case name := <-asked:
		assert.Equal(t, "localhost", name)
	default:
		t.Fatalf("no handshake: %v", err)
	}
}

func TestStartTLSGivesUpOnASilentServer(t *testing.T) {
	for name, answer := range map[string][]byte{"no answer": nil, "no handshake": startTLSDone} {
		t.Run(name, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			defer lis.Close()
			go func() {
				conn, err := lis.Accept()
				if err != nil {
					return
				}
				defer conn.Close()
				buf := make([]byte, 4096)
				conn.Read(buf)
				conn.Write(answer)
				for err == nil {
					_, err = conn.Read(buf)
				}
			}()

			p := NewLDAPProvider("test")
			require.NoError(t, p.Initialize(&LDAPConfig{
				Server:             "ldap://" + lis.Addr().String(),
				BaseDN:             "dc=example",
				UseTLS:             true,
				InsecureSkipVerify: true,
				ConnectionTimeout:  100 * time.Millisecond,
			}))

			done := make(chan error, 1)
			go func() {
				_, err := p.Authenticate(context.Background(), "alice:secret")
				done <- err
			}()
			select {
			case err := <-done:
				require.ErrorContains(t, err, "failed to start TLS")
			case <-time.After(5 * time.Second):
				t.Fatal("still waits for the server")
			}
		})
	}
}

func TestTimedOutConnectionLeavesThePool(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	p := NewLDAPProvider("test")
	require.NoError(t, p.Initialize(&LDAPConfig{
		Server:            "ldap://" + lis.Addr().String(),
		BaseDN:            "dc=example",
		GroupFilter:       "(member=%s)",
		ConnectionTimeout: 100 * time.Millisecond,
	}))

	_, err = p.GetUserInfo(context.Background(), "alice")
	require.Error(t, err)
	assert.Empty(t, p.pool.conns, "after a user search")

	conn, err := p.getConnection()
	require.NoError(t, err)
	_, err = p.searchUserGroups(conn, "uid=alice,dc=example", p.config)
	require.Error(t, err)
	p.returnConnection(conn)
	assert.Empty(t, p.pool.conns, "after a group search")
}
