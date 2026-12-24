package util

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
)

func TestInProcessListenerServesDialsToItsAddress(t *testing.T) {
	const address = "127.0.0.1:1"
	l := NewInProcessListener(address, nil)
	var remote string
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		remote = r.RemoteAddr
		_, _ = io.Copy(w, r.Body)
	})}
	go server.Serve(l)
	defer server.Close()

	client := &http.Client{Transport: &http.Transport{DialContext: OutboundDialContext}}
	resp, err := client.Post("http://"+address+"/x", "text/plain", strings.NewReader("hello"))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "hello" {
		t.Fatalf("body = %q", body)
	}
	if remote != address {
		t.Fatalf("RemoteAddr = %q, want %q", remote, address)
	}

	l.Close()
	if _, ok, _ := DialInProcess(context.Background(), address); ok {
		t.Fatal("a closed listener still took dials")
	}
}

func TestDialInProcessWithoutListener(t *testing.T) {
	if _, ok, err := DialInProcess(context.Background(), "127.0.0.1:2"); ok || err != nil {
		t.Fatalf("ok=%v err=%v, want no in-process listener", ok, err)
	}
}

func TestDialInProcessHonorsContext(t *testing.T) {
	const address = "127.0.0.1:3"
	l := NewInProcessListener(address, nil)
	defer l.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		if c, err := l.Accept(); err == nil {
			accepted <- c
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for range 100 {
		if _, ok, err := DialInProcess(ctx, address); !ok || err == nil {
			t.Fatalf("ok=%v err=%v, want the context's error", ok, err)
		}
	}
	select {
	case c := <-accepted:
		c.Close()
		t.Fatal("a cancelled dial delivered a connection")
	default:
	}
}

func TestDialInProcessAsksWhetherTheHostIsAdmitted(t *testing.T) {
	const address = "127.0.0.1:4"
	admitted := false
	var asked string
	l := NewInProcessListener(address, func(host string) bool {
		asked = host
		return admitted
	})
	defer l.Close()
	if _, ok, _ := DialInProcess(context.Background(), address); ok {
		t.Fatal("dialed in process for a host the listener does not admit")
	}
	if asked != "127.0.0.1" {
		t.Fatalf("asked about %q, want 127.0.0.1", asked)
	}
	admitted = true
	go func() {
		if c, err := l.Accept(); err == nil {
			c.Close()
		}
	}()
	c, ok, err := DialInProcess(context.Background(), address)
	if !ok || err != nil {
		t.Fatalf("ok=%v err=%v once the host is admitted", ok, err)
	}
	c.Close()
}

func TestInProcessAddrResolvesAHostname(t *testing.T) {
	if got := inProcessAddr("localhost:8080"); !got.IP.IsLoopback() || got.Port != 8080 {
		t.Fatalf("inProcessAddr(localhost:8080) = %v", got)
	}
}
