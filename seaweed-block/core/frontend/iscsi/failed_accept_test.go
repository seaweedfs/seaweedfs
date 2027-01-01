package iscsi

import (
	"io"
	"net"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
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

func TestTheTargetGoesOnAfterAFailedAccept(t *testing.T) {
	target := NewTarget(TargetConfig{VolumeID: "v1", Provider: testback.NewStaticProvider(testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}))})
	target.ln = waits.Listen(t)
	defer target.Close()
	go target.acceptLoop(&noDescriptor{Listener: target.ln})
	conn, err := net.Dial("tcp", target.ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// The kernel takes the connection in any case. Only the target ends it, when it
	// reads that nothing comes.
	_ = conn.(*net.TCPConn).CloseWrite()
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.ReadAll(conn); err != nil {
		t.Fatalf("nobody serves the connection: %v", err)
	}
}
