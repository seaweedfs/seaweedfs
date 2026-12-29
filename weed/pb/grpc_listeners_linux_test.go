//go:build linux

package pb

import (
	"context"
	"errors"
	"net"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// acceptFrom returns the two ends of a connection to a gRPC listener: what the
// server gets and what a client dials. A zero ackTimeout leaves the listener's.
func acceptFrom(t *testing.T, ackTimeout time.Duration) (server, client *net.TCPConn) {
	listener, _, err := NewGrpcListeners("127.0.0.1", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	if ackTimeout > 0 {
		listener.(*util.Listener).AckTimeout = ackTimeout
	}
	dialed, err := dialGrpcTcp(context.Background(), listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dialed.Close() })
	accepted, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { accepted.Close() })
	return accepted.(*util.Conn).Conn.(*net.TCPConn), dialed.(*net.TCPConn)
}

func tcpOption(t *testing.T, conn *net.TCPConn, option int) (value int) {
	raw, err := conn.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var optErr error
	if err = raw.Control(func(fd uintptr) {
		value, optErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, option)
	}); err != nil || optErr != nil {
		t.Fatal(err, optErr)
	}
	return value
}

// gRPC sets the timeout itself on a bare TCP connection only, so the listeners
// have to.
func TestGrpcListenersSetTheAckTimeout(t *testing.T) {
	server, _ := acceptFrom(t, 0)
	if got, want := tcpOption(t, server, unix.TCP_USER_TIMEOUT), int(GrpcKeepAliveTimeout/time.Millisecond); got != want {
		t.Fatalf("TCP_USER_TIMEOUT is %d ms, want %d", got, want)
	}
}

// With the timeout set, the kernel ends an idle connection at the first probe
// that is due after it while another is unanswered. Several have to fit in
// before that, or one lost packet ends the connection.
func TestGrpcConnectionsOutliveALostProbe(t *testing.T) {
	server, client := acceptFrom(t, 0)
	for name, conn := range map[string]*net.TCPConn{"accepted": server, "dialed": client} {
		idle, interval := tcpOption(t, conn, unix.TCP_KEEPIDLE), tcpOption(t, conn, unix.TCP_KEEPINTVL)
		if probes := (int(GrpcKeepAliveTimeout/time.Second) - idle) / interval; probes < 3 {
			t.Errorf("%s connection: %d probes fit into the timeout, the first after %d s, then every %d s", name, probes, idle, interval)
		}
	}
}

// A client that takes nothing more stands in for one whose host is gone: either
// way nothing that is sent gets acknowledged.
func TestGrpcListenersEndAConnectionThatAcknowledgesNothing(t *testing.T) {
	server, client := acceptFrom(t, 300*time.Millisecond)
	if err := client.SetReadBuffer(4096); err != nil {
		t.Fatal(err)
	}
	if err := server.SetWriteDeadline(time.Now().Add(20 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var err error
	for buf := make([]byte, 64<<10); err == nil; {
		_, err = server.Write(buf)
	}
	if !errors.Is(err, syscall.ETIMEDOUT) {
		t.Fatalf("the connection ended with %v, want %v", err, syscall.ETIMEDOUT)
	}
}
