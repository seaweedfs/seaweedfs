package nvme

import (
	"io"
	"log"
	"net"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

// lateConn is a listener with one connection, which its first Accept returns,
// and that connection.
type lateConn struct {
	net.Conn
	accepted atomic.Bool
	reads    atomic.Int32
	closed   atomic.Bool
}

func (c *lateConn) Accept() (net.Conn, error) {
	if c.accepted.Swap(true) {
		return nil, net.ErrClosed
	}
	return c, nil
}

func (c *lateConn) Addr() net.Addr { return c.LocalAddr() }

func (c *lateConn) Read(p []byte) (int, error) {
	c.reads.Add(1)
	return c.Conn.Read(p)
}

func (c *lateConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

// The listener can return a connection while the target closes. Close waits for
// the sessions, so none may begin after it.
func TestNoSessionBeginsAfterClose(t *testing.T) {
	tg := NewTarget(TargetConfig{SubsysNQN: "nqn.2026-04.example.v3:subsys", VolumeID: "v1", Logger: log.New(io.Discard, "", 0),
		Provider: testback.NewStaticProvider(testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1", ReplicaID: "r1"}))})
	if err := tg.Close(); err != nil {
		t.Fatal(err)
	}
	end, host := net.Pipe()
	defer host.Close()
	conn := &lateConn{Conn: end}
	tg.acceptLoop(conn)
	tg.sessions.Wait()
	if reads := conn.reads.Load(); reads != 0 || !conn.closed.Load() {
		t.Fatalf("after Close, the target read %d times from a new connection; closed %t; want only closed", reads, conn.closed.Load())
	}
}
