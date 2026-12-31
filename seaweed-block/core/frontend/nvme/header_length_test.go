package nvme_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// headerOnlyPDU is a header-only PDU of type typ declaring header length
// hlen (PDO 0, PLEN = hlen), followed by hlen-8 specific-header bytes.
func headerOnlyPDU(typ uint8, hlen int) []byte {
	b := []byte{typ, 0, byte(hlen), 0, 0, 0, 0, 0}
	binary.LittleEndian.PutUint32(b[4:], uint32(byte(hlen)))
	if hlen > 8 {
		b = append(b, bytes.Repeat([]byte{0xA5}, hlen-8)...)
	}
	return b
}

// decodeOne reads one PDU through the target's reader into pdu; a panic is
// returned as an error naming it (the product must never panic on peer
// input; the test catches it only to report it).
func decodeOne(raw []byte, pdu nvme.PDU) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("PANIC: %v", p)
		}
	}()
	r := nvme.NewReader(bytes.NewReader(raw))
	if _, err := r.Dequeue(); err != nil {
		return err
	}
	return r.Receive(pdu)
}

// A header length of 8 or more that is not the type's own is refused with
// ErrHeaderLength: a short and a long one.
func TestNVMeRefusedHeaderIsTyped(t *testing.T) {
	for _, hlen := range []int{9, 127} {
		if err := decodeOne(headerOnlyPDU(0x0, hlen), &nvme.ICRequest{}); !errors.Is(err, nvme.ErrHeaderLength) {
			t.Fatalf("an ICReq with HeaderLength %d: %v; want ErrHeaderLength", hlen, err)
		}
	}
}

func newHeaderTarget(t *testing.T, b frontend.Backend) string {
	t.Helper()
	return newHeaderTargetWith(t, testback.NewStaticProvider(b))
}

func newHeaderTargetWith(t *testing.T, p frontend.Provider) string {
	t.Helper()
	ln := waits.Listen(t)
	tg := nvme.NewTarget(nvme.TargetConfig{
		Listen:          ln.Addr().String(),
		ListenerFactory: func(nvme.Transport, string) (net.Listener, error) { return ln, nil },
		SubsysNQN:       "nqn.2026-04.example.v3:subsys",
		VolumeID:        "v1",
		Provider:        p,
	})
	addr, err := tg.Start()
	if err != nil {
		t.Fatalf("Target.Start: %v", err)
	}
	t.Cleanup(func() { _ = tg.Close() })
	return addr
}

// closedByPeer requires that the target closes conn: a read returns EOF or
// a reset within the bound, with no PDU before it.
func closedByPeer(t *testing.T, conn net.Conn, what string) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	var b [256]byte
	for {
		n, err := conn.Read(b[:])
		if err == nil && n > 0 {
			t.Fatalf("%s: the target answered %d bytes; want the connection closed", what, n)
		}
		if err == nil {
			continue
		}
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			t.Fatalf("%s: the connection is still open after 10 s; want it closed by the target", what)
		}
		return // EOF or a reset: closed
	}
}

// ioRoundTrip writes one block (the test backend's 512 bytes) through c and reads it back.
func ioRoundTrip(t *testing.T, c *nvmeClient, lba uint64, fill byte, what string) {
	t.Helper()
	block := bytes.Repeat([]byte{fill}, 512)
	if st := c.writeCmd(t, lba, 1, block); st != 0 {
		t.Fatalf("%s: write status 0x%04x", what, st)
	}
	st, got := c.readCmd(t, lba, 1, 512)
	if st != 0 || !bytes.Equal(got, block) {
		t.Fatalf("%s: read status 0x%04x, %d bytes, equal %t", what, st, len(got), bytes.Equal(got, block))
	}
}

// openIOQueue opens I/O queue qid of the login of c.
func openIOQueue(t *testing.T, addr string, c *nvmeClient, qid uint16) (net.Conn, *nvme.Reader, *nvme.Writer) {
	t.Helper()
	conn := dialAndHandshake(t, addr)
	r, w := nvme.NewReader(conn), nvme.NewWriter(conn)
	data := make([]byte, 1024)
	(&nvme.ConnectData{HostID: [16]byte{0x01, 0x02, 0x03, 0x04}, CNTLID: c.cntlID,
		SubNQN: "nqn.2026-04.example.v3:subsys", HostNQN: "nqn.2026-04.example.host:1"}).Marshal(data)
	if err := w.SendWithData(0x4, 0, &nvme.CapsuleCommand{OpCode: 0x7F, FCType: 0x01, CID: 1, D10: uint32(qid) << 16}, 64, data); err != nil {
		t.Fatal(err)
	}
	if resp := recvCapsuleResp(t, r); resp.Status != 0 {
		t.Fatalf("connect of I/O queue %d: status 0x%04x", qid, resp.Status)
	}
	return conn, r, w
}

// A refused header ends ITS session only. Session B is connected
// and does I/O; for each refused case session A sends the bad header, on a
// connection before its login or on a second I/O queue of B's login, and the
// target closes A's connection; B then writes and reads a block. A NEW login is
// admitted and does I/O; a bad header on its admin connection ends all of it.
func TestNVMeRefusedHeaderEndsOnlyItsSession(t *testing.T) {
	rec := testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})
	addr := newHeaderTarget(t, rec)
	b := dialAndConnect(t, addr)
	defer b.close()
	ioRoundTrip(t, b, 1, 0x11, "session B before any bad header")

	type badCase struct {
		name string
		send func(t *testing.T) net.Conn // returns A's connection, the bad PDU sent
	}
	var cases []badCase
	for _, hlen := range []int{8, 9, 127} {
		hlen := hlen
		cases = append(cases, badCase{fmt.Sprintf("ICReq HeaderLength %d", hlen), func(t *testing.T) net.Conn {
			conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := conn.Write(headerOnlyPDU(0x0, hlen)); err != nil {
				t.Fatal(err)
			}
			return conn
		}})
	}
	for _, hlen := range []int{8, 9, 71, 73} {
		hlen := hlen
		cases = append(cases, badCase{fmt.Sprintf("CapsuleCmd HeaderLength %d", hlen), func(t *testing.T) net.Conn {
			conn := dialAndHandshake(t, addr)
			if _, err := conn.Write(headerOnlyPDU(0x4, hlen)); err != nil {
				t.Fatal(err)
			}
			return conn
		}})
	}
	for _, hlen := range []int{8, 9, 23, 25} {
		hlen := hlen
		cases = append(cases, badCase{fmt.Sprintf("H2CData HeaderLength %d in an R2T window", hlen), func(t *testing.T) net.Conn {
			conn, r, w := openIOQueue(t, addr, b, 2)
			cmd := nvme.CapsuleCommand{OpCode: 0x01, CID: 7, NSID: 1, D10: 2, D12: 0}
			if err := w.SendHeaderOnly(0x4, &cmd, 64); err != nil {
				t.Fatal(err)
			}
			ch, err := r.Dequeue()
			if err != nil || ch.Type != 0x9 {
				t.Fatalf("want an R2T for the write: %v type %v", err, ch)
			}
			var r2t nvme.R2THeader
			if err := r.Receive(&r2t); err != nil {
				t.Fatal(err)
			}
			if _, err := conn.Write(headerOnlyPDU(0x6, hlen)); err != nil {
				t.Fatal(err)
			}
			return conn
		}})
	}
	// In-capsule data above the advertised in-capsule size,
	// on a queue before its Connect: refused before it is read.
	cases = append(cases, badCase{"CapsuleCmd in-capsule data above the advertised size, before Connect", func(t *testing.T) net.Conn {
		conn := dialAndHandshake(t, addr)
		h := []byte{0x4, 0, 72, 72, 0, 0, 0, 0}
		binary.LittleEndian.PutUint32(h[4:], 72+nvme.DefaultMaxH2CDataLength+1)
		h = append(h, make([]byte, 64)...)
		if _, err := conn.Write(h); err != nil {
			t.Fatal(err)
		}
		return conn
	}})

	for i, c := range cases {
		a := c.send(t)
		closedByPeer(t, a, c.name)
		_ = a.Close()
		ioRoundTrip(t, b, uint64(2+i), byte(0x20+i), "session B after "+c.name)
	}
	fresh := dialAndConnect(t, addr)
	defer fresh.close()
	ioRoundTrip(t, fresh, 100, 0x7E, "a new connection after every refused header")
	if _, err := fresh.admin.Write(headerOnlyPDU(0x4, 9)); err != nil {
		t.Fatal(err)
	}
	closedByPeer(t, fresh.admin, "a refused header on the admin connection")
	closedByPeer(t, fresh.io, "the I/O connection after a refused header on its admin connection")
}

// The admin Disconnect is answered, and it ends the I/O connection too.
func TestNVMeAdminDisconnectIsAnswered(t *testing.T) {
	addr := newHeaderTarget(t, testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}))
	for range 20 {
		c := dialAndConnect(t, addr)
		_ = c.admin.SetReadDeadline(time.Now().Add(10 * time.Second))
		if err := c.adminW.SendHeaderOnly(0x4, &nvme.CapsuleCommand{OpCode: 0x7F, FCType: 0x08, CID: 77}, 64); err != nil {
			t.Fatal(err)
		}
		if r := recvCapsuleResp(t, c.adminR); r.CID != 77 || r.Status != 0 {
			t.Fatalf("Disconnect: %+v; want success for CID 77", r)
		}
		closedByPeer(t, c.io, "the I/O connection after the admin Disconnect")
		closedByPeer(t, c.admin, "the admin connection after its Disconnect")
		c.close()
	}
}

// panicProvider is an internal fault on the connection's own goroutine
// (where the header is read): its Open panics for a reason that is not
// peer input.
type panicProvider struct{}

func (panicProvider) Open(context.Context, string) (frontend.Backend, error) {
	panic("internal fault: not peer input")
}

// No blanket recover: An internal fault on a connection's
// goroutine (the provider panics when the connection opens its backend)
// still stops the process. The child process serves the target and dials;
// the parent requires it to exit with the panic.
func TestNVMeInternalFaultStillStopsTheProcess(t *testing.T) {
	if os.Getenv("NVME_INTERNAL_FAULT_CHILD") == "1" {
		addr := newHeaderTargetWith(t, panicProvider{})
		conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(conn) // returns only if the connection ended and the process lives
		t.Log("CHILD-SURVIVED")
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestNVMeInternalFaultStillStopsTheProcess$", "-test.count=1")
	cmd.Env = append(os.Environ(), "NVME_INTERNAL_FAULT_CHILD=1")
	out, err := cmd.CombinedOutput()
	if err == nil || strings.Contains(string(out), "CHILD-SURVIVED") || !strings.Contains(string(out), "internal fault: not peer input") {
		t.Fatalf("an internal fault in a session: err %v; want the process stopped by the panic; output:\n%s", err, out)
	}
}
