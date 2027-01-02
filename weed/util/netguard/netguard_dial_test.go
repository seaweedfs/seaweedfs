package netguard

import (
	"context"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

// The address that refuses the connection must not hide the one that works.
func TestDialContextTriesEveryAddress(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	_, port, _ := net.SplitHostPort(listener.Addr().String())

	saved := LookupIPAddr
	defer func() { LookupIPAddr = saved }()
	resolveTo := func(ips ...string) {
		LookupIPAddr = func(context.Context, string) (addrs []net.IPAddr, err error) {
			for _, ip := range ips {
				addrs = append(addrs, net.IPAddr{IP: net.ParseIP(ip)})
			}
			return addrs, nil
		}
	}
	dial := DialContext("http://storage.test", Local)

	resolveTo("127.0.0.2", "127.0.0.1")
	conn, err := dial(context.Background(), "tcp", net.JoinHostPort("storage.test", port))
	if err != nil {
		t.Fatalf("one address of two is down: %v", err)
	}
	conn.Close()

	resolveTo("169.254.169.254", "127.0.0.2")
	if conn, err = dial(context.Background(), "tcp", net.JoinHostPort("storage.test", port)); err == nil {
		conn.Close()
		t.Fatal("connected although no address works")
	}
}

// One that does not answer leaves time for the others, whoever set the limit.
func TestDialContextSharesTheTimeOfTheRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		savedLookup, savedDial := LookupIPAddr, dialAddress
		defer func() { LookupIPAddr, dialAddress = savedLookup, savedDial }()
		LookupIPAddr = func(context.Context, string) ([]net.IPAddr, error) {
			return []net.IPAddr{{IP: net.ParseIP("192.0.2.1")}, {IP: net.ParseIP("192.0.2.2")}}, nil
		}
		dialAddress = func(ctx context.Context, _, address string) (net.Conn, error) {
			if address == "192.0.2.1:80" {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			client, _ := net.Pipe()
			return client, ctx.Err()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		conn, err := DialContext("http://storage.test", Local)(ctx, "tcp", "storage.test:80")
		if err != nil {
			t.Fatalf("the second address answers: %v", err)
		}
		conn.Close()
	})
}
