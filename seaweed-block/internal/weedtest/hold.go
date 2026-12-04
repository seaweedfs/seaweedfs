package weedtest

import (
	"net"
	"strconv"
	"testing"
)

// HoldWithoutListening takes port as the source port of an open loopback
// connection, as any outgoing connection on the host can: a server then
// cannot bind it ("address already in use"), and nothing answers on it.
// The hold ends when t ends.
func HoldWithoutListening(t testing.TB, port int) {
	t.Helper()
	ln, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		accepted <- c
	}()
	d := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(host), Port: port}}
	conn, err := d.Dial("tcp", ln.Addr().String())
	if err != nil {
		ln.Close()
		t.Fatalf("hold port %s: %v", strconv.Itoa(port), err)
	}
	t.Cleanup(func() {
		conn.Close()
		ln.Close()
		if c := <-accepted; c != nil {
			c.Close()
		}
	})
}
