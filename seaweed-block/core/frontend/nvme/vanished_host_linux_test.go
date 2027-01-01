//go:build linux

package nvme_test

import (
	"context"
	"io"
	"log"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
	"golang.org/x/sys/unix"
)

// acceptedConns hands the connections that the target accepts to the test too.
type acceptedConns struct {
	net.Listener
	conns chan net.Conn
}

func (l acceptedConns) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.conns <- c
	}
	return c, err
}

// A host that lost its power answers nothing more, and no other host gets in
// until its connections have ended. Linux waits 15 minutes for the answer to a
// segment if the connection does not say how long.
func TestAVanishedHostKeepsItsPlaceFor30Seconds(t *testing.T) {
	ln := acceptedConns{waits.Listen(t), make(chan net.Conn, 1)}
	tg := nvme.NewTarget(nvme.TargetConfig{SubsysNQN: refusalSubNQN, VolumeID: "v1", Logger: log.New(io.Discard, "", 0),
		ListenerFactory: func(nvme.Transport, string) (net.Listener, error) { return ln, nil },
		Provider:        testback.NewStaticProvider(testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1", ReplicaID: "r1"}))})
	addr, err := tg.Start()
	if err != nil {
		t.Fatal(err)
	}
	defer tg.Close()
	host, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()

	ctx, cancel := waits.Deadline(t, t.Context(), 5*time.Second)
	defer cancel()
	conn, err := waits.Recv(ctx, "the target's end of the connection", ln.conns)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := conn.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var ms int
	if err := waits.Poll(ctx, "a limit for a silent host", time.Millisecond, func(context.Context) (bool, error) {
		var got error
		if err := raw.Control(func(fd uintptr) { ms, got = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT) }); err != nil {
			return false, err
		}
		return ms == 30_000, got
	}); err != nil {
		t.Errorf("the target waits %d ms for an answer of the host (0: what Linux does by default), want 30000: %v", ms, err)
	}
}
