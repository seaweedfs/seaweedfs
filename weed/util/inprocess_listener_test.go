package util

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestInProcessListenerServesDialsToItsAddress(t *testing.T) {
	const address = "127.0.0.1:1"
	l := NewInProcessListener(address, 0, nil)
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
	if _, ok, _ := DialInProcess(context.Background(), address, nil); ok {
		t.Fatal("a closed listener still took dials")
	}
}

func TestInProcessServerClosesIdleConnections(t *testing.T) {
	const address = "127.0.0.1:6"
	l := NewInProcessListener(address, 50*time.Millisecond, nil)
	server := &http.Server{Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})}
	go server.Serve(l)
	defer server.Close()

	c, ok, err := DialInProcess(context.Background(), address, nil)
	if !ok || err != nil {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	defer c.Close()
	if _, err := io.WriteString(c, "GET / HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(c)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := br.ReadByte(); err != io.EOF {
		t.Fatalf("idle connection read %v, want io.EOF once the server closed it", err)
	}
}

func TestInProcessServerEndsAResponseNobodyReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const address = "127.0.0.1:8"
		const timeout = time.Second
		l := NewInProcessListener(address, timeout, nil)
		defer l.Close()
		written := make(chan error, 1)
		server := &http.Server{Handler: PauseIdleTimeoutWhileHandling(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, err := w.Write(make([]byte, 8<<20))
			written <- err
		})), ConnContext: ConnContext}
		go server.Serve(l)
		defer server.Close()

		c, ok, err := DialInProcess(context.Background(), address, nil)
		if !ok || err != nil {
			t.Fatalf("ok=%v err=%v", ok, err)
		}
		defer c.Close()
		if _, err := io.WriteString(c, "GET / HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 4<<10)
		for range 12 {
			time.Sleep(timeout / 4)
			if _, err := io.ReadFull(resp.Body, buf); err != nil {
				t.Fatalf("a slow reader that keeps reading was cut off: %v", err)
			}
		}
		time.Sleep(3 * timeout)
		synctest.Wait()
		select {
		case err := <-written:
			if err == nil {
				t.Fatal("the response write succeeded with nobody reading it")
			}
		default:
			t.Fatal("a response nobody reads still waits after the idle timeout")
		}
	})
}

func TestInProcessServerFinishesAResponseItsClientReadsLater(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const address = "127.0.0.1:11"
		const timeout = time.Second
		l := NewInProcessListener(address, timeout, nil)
		defer l.Close()
		want := make([]byte, 3<<20)
		for i := range want {
			want[i] = byte(i % 251)
		}
		written := make(chan error, 1)
		server := &http.Server{Handler: PauseIdleTimeoutWhileHandling(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, err := w.Write(want)
			written <- err
		})), ConnContext: ConnContext}
		go server.Serve(l)
		defer server.Close()

		c, ok, err := DialInProcess(context.Background(), address, nil)
		if !ok || err != nil {
			t.Fatalf("ok=%v err=%v", ok, err)
		}
		defer c.Close()
		if _, err := io.WriteString(c, "GET / HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * timeout)
		synctest.Wait()
		select {
		case err := <-written:
			if err != nil {
				t.Fatalf("the response write failed while its client had not read it yet: %v", err)
			}
		default:
			t.Fatal("a response that TCP buffers would hold still waits for its client")
		}
		got, err := io.ReadAll(resp.Body)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("read %d bytes, err %v, want the %d bytes written", len(got), err, len(want))
		}
	})
}

func TestInProcessSpilledConnectionDeliversMoreThanItsBuffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const address = "127.0.0.1:13"
		const timeout = time.Second
		l := NewInProcessListener(address, timeout, nil)
		defer l.Close()
		want := make([]byte, spillLimit+spillLimit/2+12345)
		for i := range want {
			want[i] = byte(i % 251)
		}
		written := make(chan error, 1)
		go func() {
			c, err := l.Accept()
			if err != nil {
				written <- err
				return
			}
			defer c.Close()
			_, err = c.Write(want)
			written <- err
		}()
		c, ok, err := DialInProcess(context.Background(), address, nil)
		if !ok || err != nil {
			t.Fatalf("ok=%v err=%v", ok, err)
		}
		defer c.Close()
		time.Sleep(timeout + timeout/2)
		synctest.Wait()
		got := make([]byte, 0, len(want))
		buf := make([]byte, 100<<10)
		for len(got) < len(want) {
			n, err := c.Read(buf)
			got = append(got, buf[:n]...)
			if err != nil {
				break
			}
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("read %d bytes, want the %d written, in order", len(got), len(want))
		}
		if err := <-written; err != nil {
			t.Fatalf("write: %v", err)
		}
	})
}

func TestInProcessSpilledConnectionKeepsItsReadDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const address = "127.0.0.1:12"
		const timeout = time.Second
		l := NewInProcessListener(address, timeout, nil)
		defer l.Close()
		release := make(chan struct{})
		defer close(release)
		go func() {
			if c, err := l.Accept(); err == nil {
				_, _ = c.Write([]byte("spilled"))
				<-release
				c.Close()
			}
		}()
		c, ok, err := DialInProcess(context.Background(), address, nil)
		if !ok || err != nil {
			t.Fatalf("ok=%v err=%v", ok, err)
		}
		defer c.Close()
		time.Sleep(2 * timeout)
		synctest.Wait()
		_ = c.SetReadDeadline(time.Now().Add(-time.Second))
		if _, err := c.Read(make([]byte, 7)); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("read past the deadline: %v, want os.ErrDeadlineExceeded", err)
		}
		_ = c.SetReadDeadline(time.Now().Add(timeout))
		got := make([]byte, 7)
		if _, err := io.ReadFull(c, got); err != nil || string(got) != "spilled" {
			t.Fatalf("read %q, %v after extending the deadline", got, err)
		}
		if _, err := c.Read(got); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("waiting past the deadline: %v, want os.ErrDeadlineExceeded", err)
		}
		c.Close()
		if _, err := c.Read(got); err != io.ErrClosedPipe {
			t.Fatalf("read after Close: %v, want io.ErrClosedPipe", err)
		}
	})
}

func TestInProcessServerAnswersAHandlerSlowerThanTheTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const address = "127.0.0.1:9"
		const timeout = time.Second
		l := NewInProcessListener(address, timeout, nil)
		defer l.Close()
		server := &http.Server{Handler: PauseIdleTimeoutWhileHandling(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.ReadAll(r.Body)
			time.Sleep(3 * timeout)
			_, _ = io.WriteString(w, "done")
		})), ConnContext: ConnContext}
		go server.Serve(l)
		defer server.Close()

		c, ok, err := DialInProcess(context.Background(), address, nil)
		if !ok || err != nil {
			t.Fatalf("ok=%v err=%v", ok, err)
		}
		defer c.Close()
		if _, err := io.WriteString(c, "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello"); err != nil {
			t.Fatal(err)
		}
		br := bufio.NewReader(c)
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			t.Fatalf("a handler slower than the idle timeout lost its connection: %v", err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || string(body) != "done" {
			t.Fatalf("body = %q, err = %v", body, err)
		}

		time.Sleep(2 * timeout)
		synctest.Wait()
		if _, err := br.ReadByte(); err != io.EOF {
			t.Fatalf("idle connection read %v after the handler returned, want io.EOF", err)
		}
	})
}

func TestDialInProcessWithoutListener(t *testing.T) {
	if _, ok, err := DialInProcess(context.Background(), "127.0.0.1:2", nil); ok || err != nil {
		t.Fatalf("ok=%v err=%v, want no in-process listener", ok, err)
	}
}

func TestDialInProcessHonorsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const address = "127.0.0.1:3"
		l := NewInProcessListener(address, 0, nil)
		defer l.Close()
		accepted := make(chan net.Conn, 1)
		go func() {
			if c, err := l.Accept(); err == nil {
				accepted <- c
			}
		}()
		synctest.Wait()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		for range 100 {
			if _, ok, err := DialInProcess(ctx, address, nil); !ok || err == nil {
				t.Fatalf("ok=%v err=%v, want the context's error", ok, err)
			}
		}
		select {
		case c := <-accepted:
			c.Close()
			t.Fatal("a cancelled dial delivered a connection")
		default:
		}
	})
}

func TestDialInProcessAsksWhetherTheHostIsAdmitted(t *testing.T) {
	const address = "127.0.0.1:4"
	admitted := false
	var asked string
	l := NewInProcessListener(address, 0, func(host string) bool {
		asked = host
		return admitted
	})
	defer l.Close()
	if _, ok, _ := DialInProcess(context.Background(), address, nil); ok {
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
	c, ok, err := DialInProcess(context.Background(), address, nil)
	if !ok || err != nil {
		t.Fatalf("ok=%v err=%v once the host is admitted", ok, err)
	}
	c.Close()
}

func TestDialInProcessComesFromTheBindAddress(t *testing.T) {
	t.Cleanup(resetOutbound)
	SetOutboundLocalIP("10.0.0.2")
	const address = "10.0.0.1:5"
	l := NewInProcessListener(address, 0, func(host string) bool { return host == "10.0.0.2" })
	defer l.Close()
	if _, ok, _ := DialInProcess(context.Background(), address, nil); ok {
		t.Fatal("a dial that leaves its source to the OS does not come from the admitted 10.0.0.2")
	}
	accepted := make(chan net.Conn, 1)
	go func() {
		if c, err := l.Accept(); err == nil {
			accepted <- c
		}
	}()
	c, ok, err := DialInProcess(context.Background(), address, outboundLocalAddrForDial("tcp", address))
	if !ok || err != nil {
		t.Fatalf("ok=%v err=%v for a dial bound to the admitted 10.0.0.2", ok, err)
	}
	defer c.Close()
	server := <-accepted
	defer server.Close()
	if got := server.RemoteAddr().(*net.TCPAddr).IP.String(); got != "10.0.0.2" {
		t.Fatalf("server sees the client at %s, want the bind address 10.0.0.2", got)
	}
	if got := c.LocalAddr().(*net.TCPAddr).IP.String(); got != "10.0.0.2" {
		t.Fatalf("client is at %s, want the bind address 10.0.0.2", got)
	}
}

func TestDialInProcessComesFromWhereATCPDialDoes(t *testing.T) {
	for _, ip := range []string{"127.0.0.1", "127.0.0.2"} {
		tcp, err := net.Listen("tcp", ip+":0")
		if err != nil {
			t.Logf("listen on %s: %v", ip, err)
			continue
		}
		address := tcp.Addr().String()
		accepted := make(chan net.Conn, 1)
		go func() {
			if c, err := tcp.Accept(); err == nil {
				accepted <- c
			}
		}()
		c, err := net.Dial("tcp", address)
		if err != nil {
			t.Fatalf("dial %s: %v", address, err)
		}
		server := <-accepted
		want := server.RemoteAddr().(*net.TCPAddr).IP.String()
		server.Close()
		c.Close()
		tcp.Close()

		l := NewInProcessListener(address, 0, nil)
		go func() {
			if c, err := l.Accept(); err == nil {
				accepted <- c
			}
		}()
		c, ok, err := DialInProcess(context.Background(), address, nil)
		if !ok || err != nil {
			t.Fatalf("dial %s in process: ok=%v err=%v", address, ok, err)
		}
		server = <-accepted
		if got := server.RemoteAddr().(*net.TCPAddr).IP.String(); got != want {
			t.Errorf("in process, the server at %s sees the client at %s; over TCP at %s", address, got, want)
		}
		server.Close()
		c.Close()
		l.Close()
	}
}

func TestInProcessAddrServesAHostWithOneIP(t *testing.T) {
	defer func(lookup func(context.Context, string, string) ([]net.IP, error)) { lookupInProcessIP = lookup }(lookupInProcessIP)
	answers := map[string][]net.IP{
		"one":  {net.ParseIP("10.0.0.7")},
		"both": {net.ParseIP("fd00::7"), net.ParseIP("10.0.0.7")},
	}
	lookupInProcessIP = func(_ context.Context, _, host string) ([]net.IP, error) { return answers[host], nil }
	if got, resolved := inProcessAddr(context.Background(), "one:8080"); !resolved || got.String() != "10.0.0.7:8080" {
		t.Fatalf("inProcessAddr(one:8080) = %v, %v", got, resolved)
	}
	if got, resolved := inProcessAddr(context.Background(), "both:8080"); resolved {
		t.Fatalf("inProcessAddr(both:8080) = %v for a host whose TCP dial may reach either IP", got)
	}
}

func TestDialInProcessFollowsTheHostToItsCurrentIP(t *testing.T) {
	defer func(lookup func(context.Context, string, string) ([]net.IP, error)) { lookupInProcessIP = lookup }(lookupInProcessIP)
	answer := []net.IP{net.ParseIP("127.0.0.1")}
	lookupInProcessIP = func(context.Context, string, string) ([]net.IP, error) { return answer, nil }
	const address = "moved:10"
	l := NewInProcessListener(address, 0, nil)
	defer l.Close()
	go func() {
		if c, err := l.Accept(); err == nil {
			c.Close()
		}
	}()
	c, ok, err := DialInProcess(context.Background(), address, nil)
	if !ok || err != nil {
		t.Fatalf("ok=%v err=%v while the host resolves to the listener's IP", ok, err)
	}
	c.Close()
	for _, ips := range [][]net.IP{{net.ParseIP("10.0.0.8")}, {net.ParseIP("127.0.0.1"), net.ParseIP("10.0.0.8")}, nil} {
		answer = ips
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, ok, err := DialInProcess(ctx, address, nil)
		cancel()
		if ok || err != nil {
			t.Fatalf("ok=%v err=%v with the host resolving to %v, want the network dialed", ok, err, ips)
		}
	}
}

func TestInProcessListenerForAnUnresolvedHostServesNoDials(t *testing.T) {
	const address = "no-such-host.invalid:8080"
	l := NewInProcessListener(address, 0, nil)
	defer l.Close()
	if _, ok, err := DialInProcess(context.Background(), address, nil); ok || err != nil {
		t.Fatalf("ok=%v err=%v, want the network dialed for a host that does not resolve", ok, err)
	}
}
