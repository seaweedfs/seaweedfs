package nvme_test

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// hungReads never ends a read, not for its context either: a thread in a disk
// call is so.
type hungReads struct {
	frontend.Backend
	hang *waits.Gate
}

func (h hungReads) Read(context.Context, int64, []byte) (int, error) {
	h.hang.Arrive()
	return 0, errors.New("the disk failed")
}

// Close waits for its sessions, and a session for its worker. The way out after
// a disk fault cannot: it cuts every connection and takes no new one, while a
// worker hangs, and returns.
func TestCutConnectionsWaitsForNobody(t *testing.T) {
	ctx, cancel := waits.Deadline(t, t.Context(), 15*time.Second)
	defer cancel()
	hang := waits.NewGate(t)
	rec := testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})
	tg := nvme.NewTarget(nvme.TargetConfig{ListenerFactory: func(nvme.Transport, string) (net.Listener, error) { return waits.Listen(t), nil }, SubsysNQN: "nqn.2026-04.example.v3:subsys", VolumeID: "v1",
		Provider: testback.NewStaticProvider(hungReads{rec, hang})})
	addr, err := tg.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { hang.Release(); _ = tg.Close() })
	c := dialAndConnect(t, addr)
	read := nvme.CapsuleCommand{OpCode: 0x02, NSID: 1, CID: 77}
	if err := c.ioW.SendHeaderOnly(0x4, &read, 64); err != nil {
		t.Fatal(err)
	}
	if err := hang.Arrived(ctx, "the read is in the disk call"); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() { tg.CutConnections(); close(done) }()
	if err := waits.Closed(ctx, "CutConnections returns while a worker hangs", done); err != nil {
		t.Fatal(err)
	}
	for name, conn := range map[string]net.Conn{"the admin queue": c.admin, "the I/O queue": c.io} {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		if n, err := conn.Read(make([]byte, 1)); n != 0 || errors.Is(err, os.ErrDeadlineExceeded) || err == nil {
			t.Errorf("%s after the cut: %d bytes, %v; want the end of the connection", name, n, err)
		}
	}
	if conn, err := net.DialTimeout("tcp", addr, 2*time.Second); err == nil {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := conn.Read(make([]byte, 1)); err != io.EOF && errors.Is(err, os.ErrDeadlineExceeded) {
			t.Error("a new connection stays open after the cut")
		}
		_ = conn.Close()
	}
}
