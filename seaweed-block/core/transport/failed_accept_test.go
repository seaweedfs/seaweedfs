package transport

import (
	"io"
	"net"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// noDescriptor is a listener whose first Accept fails, as it does in a process
// that has no file descriptor left.
type noDescriptor struct {
	net.Listener
	failed atomic.Bool
}

func (l *noDescriptor) Accept() (net.Conn, error) {
	if !l.failed.Swap(true) {
		return nil, syscall.EMFILE
	}
	return l.Listener.Accept()
}

func TestTheReplicaListenerGoesOnAfterAFailedAccept(t *testing.T) {
	ln := waits.Listen(t)
	r := &ReplicaListener{store: storage.NewBlockStore(8, 4096), listener: &noDescriptor{Listener: ln}, stopCh: make(chan struct{}), conns: map[net.Conn]struct{}{}}
	r.Serve()
	defer r.Stop()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// The kernel takes the connection in any case. Only the listener ends it, when it
	// reads that nothing comes.
	_ = conn.(*net.TCPConn).CloseWrite()
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.ReadAll(conn); err != nil {
		t.Fatalf("nobody serves the connection: %v", err)
	}
}
