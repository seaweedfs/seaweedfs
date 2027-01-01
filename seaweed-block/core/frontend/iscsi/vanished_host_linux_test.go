//go:build linux

package iscsi

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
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

// A host that lost its power answers nothing more, and it counts as connected
// until its connection ends. Linux waits 15 minutes for the answer to a segment
// if the connection does not say how long.
func TestAVanishedHostIsConnectedFor30Seconds(t *testing.T) {
	tg := NewTarget(TargetConfig{IQN: "iqn.2026-04.example.v3:v1", VolumeID: "v1", Logger: log.New(io.Discard, "", 0),
		Provider: testback.NewStaticProvider(testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1", ReplicaID: "r1"}))})
	defer tg.Close()
	ln := acceptedConns{waits.Listen(t), make(chan net.Conn, 1)}
	tg.ln = ln
	tg.sessions.Add(1) // Close then does not race with the start of the session
	go func() {
		defer tg.sessions.Done()
		tg.acceptLoop(ln)
	}()
	host, err := net.Dial("tcp", ln.Addr().String())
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
	// Four probes go out before the limit: a lost one does not end an idle
	// connection.
	var got [3]int
	want := [3]int{30_000, 10, 5}
	if err := waits.Poll(ctx, "a limit for a silent host", time.Millisecond, func(context.Context) (bool, error) {
		var failed error
		err := raw.Control(func(fd uintptr) {
			for i, option := range []int{unix.TCP_USER_TIMEOUT, unix.TCP_KEEPIDLE, unix.TCP_KEEPINTVL} {
				value, err := unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, option)
				got[i], failed = value, errors.Join(failed, err)
			}
		})
		return got == want, errors.Join(err, failed)
	}); err != nil {
		t.Errorf("limit in ms, first probe and interval in s: %v, want %v: %v", got, want, err)
	}
}
