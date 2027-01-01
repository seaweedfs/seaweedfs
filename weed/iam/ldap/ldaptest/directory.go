// Package ldaptest has an LDAP directory for tests.
package ldaptest

import (
	"encoding/asn1"
	"net"
	"testing"

	"github.com/go-ldap/ldap/v3"
	"github.com/stretchr/testify/require"
)

// StartDirectory runs a directory that accepts every bind and answers every
// search with the entry uid=alice, as a loose matching rule does. onSearch
// gets the name that the connection of a search is bound as, "" for none.
func StartDirectory(t *testing.T, onSearch ...func(boundAs string)) string {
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
		boundAs := ""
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
				for _, f := range onSearch {
					f(boundAs)
				}
				reply(request.ID, asn1.RawValue{FullBytes: entry})
				reply(request.ID, success(ldap.ApplicationSearchResultDone))
			case ldap.ApplicationBindRequest:
				var version int
				var name []byte
				if rest, err := asn1.Unmarshal(request.Op.Bytes, &version); err == nil {
					asn1.Unmarshal(rest, &name)
				}
				boundAs = string(name)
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
