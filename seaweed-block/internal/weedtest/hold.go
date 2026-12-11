package weedtest

import (
	"fmt"
	"net"
	"testing"
)

// HoldWithoutListening takes port as the source port of an open loopback
// connection, as any outgoing connection on the host can: a server then
// cannot bind it ("address already in use"), and nothing answers on it.
// The hold ends when t ends.
func HoldWithoutListening(t testing.TB, port int) {
	t.Helper()
	release, err := TryHoldWithoutListening(port)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(release)
}

// TryHoldWithoutListening is HoldWithoutListening for a caller that handles
// a port it cannot take (another process on the host holds it): it returns
// the hold's release, or why the port could not be held.
func TryHoldWithoutListening(port int) (release func(), err error) {
	ln, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if err != nil {
		return nil, err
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
		<-accepted
		return nil, fmt.Errorf("hold port %d: %w", port, err)
	}
	return func() {
		conn.Close()
		ln.Close()
		if c := <-accepted; c != nil {
			c.Close()
		}
	}, nil
}
