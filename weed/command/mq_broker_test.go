package command

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
)

func testBrokerOptions(port int) *MessageQueueBrokerOptions {
	bind := "127.0.0.1"
	empty := ""
	noLocalhost := false
	flushInterval := 5
	return &MessageQueueBrokerOptions{
		// Nothing listens here; the broker keeps retrying until stopped.
		masters:           map[string]pb.ServerAddress{"127.0.0.1:1": "127.0.0.1:1"},
		filerGroup:        &empty,
		ip:                &bind,
		ipBind:            &bind,
		listenOnLocalhost: &noLocalhost,
		port:              &port,
		dataCenter:        &empty,
		rack:              &empty,
		logFlushInterval:  &flushInterval,
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return port
}

func TestQueueServerReturnsErrorOnOccupiedPort(t *testing.T) {
	opt := testBrokerOptions(holdPort(t))
	errCh := make(chan error, 1)
	go func() { errCh <- opt.startQueueServer() }()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("startQueueServer on an occupied port returned nil")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("startQueueServer did not return for an occupied port")
	}
}

func TestQueueServerStopsOnShutdownCtx(t *testing.T) {
	port := freePort(t)
	opt := testBrokerOptions(port)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	opt.shutdownCtx = ctx
	errCh := make(chan error, 1)
	go func() { errCh <- opt.startQueueServer() }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		conn, err := net.Dial("tcp", pb.NewServerAddress("127.0.0.1", port, 0).String())
		if err == nil {
			conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("broker never listened on %d: %v", port, err)
		}
		time.Sleep(20 * time.Millisecond)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("startQueueServer = %v after a clean stop", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("broker did not stop when shutdownCtx was cancelled")
	}
}
