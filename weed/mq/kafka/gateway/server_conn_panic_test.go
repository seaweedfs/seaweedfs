package gateway

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/protocol"
)

func TestConnPanicClosesOnlyThatConnection(t *testing.T) {
	srv := NewTestServerForUnitTests(Options{Listen: "127.0.0.1:0"})
	// a handler without a backend panics as soon as it serves a connection
	srv.handler = &protocol.Handler{}
	if err := srv.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer srv.Close()

	for i := 0; i < 2; i++ {
		conn, err := net.Dial("tcp", srv.Addr())
		if err != nil {
			t.Fatalf("dial %d: %v", i, err)
		}
		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, err := conn.Read(make([]byte, 1)); err != io.EOF {
			t.Fatalf("conn %d: expected the server to close the connection, got %v", i, err)
		}
		conn.Close()
	}
}
