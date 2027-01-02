package iscsi_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// slowSyncBackend holds every Sync at the gate.
type slowSyncBackend struct {
	*testback.RecordingBackend
	gate    *waits.Gate
	running atomic.Int64
}

func (b *slowSyncBackend) Sync(ctx context.Context) error {
	b.running.Add(1)
	defer b.running.Add(-1)
	b.gate.Arrive()
	return b.RecordingBackend.Sync(ctx)
}

func startSlowSyncTarget(t *testing.T) (*iscsi.Target, *testClient, *slowSyncBackend, context.Context) {
	t.Helper()
	ctx, cancel := waits.Deadline(t, t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	b := &slowSyncBackend{RecordingBackend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), gate: waits.NewGate(t)}
	tg, addr := startTarget(t, iscsi.TargetConfig{Provider: testback.NewStaticProvider(b), Logger: log.New(io.Discard, "", 0)})
	t.Cleanup(func() { b.gate.Release(); _ = tg.Close() })
	return tg, dialAndLogin(t, addr), b, ctx
}

var syncCache = [16]byte{iscsi.ScsiSyncCache10}

// sendCommand sends a SCSI command with its data and does not wait for the
// answer. It returns the task tag.
func sendCommand(t *testing.T, cli *testClient, cdb [16]byte, attr uint8, data []byte, readLen int) uint32 {
	t.Helper()
	flags, length := iscsi.FlagF|attr, readLen
	if data != nil {
		flags, length = flags|iscsi.FlagW, len(data)
	} else if readLen > 0 {
		flags |= iscsi.FlagR
	}
	req := numberedPDU(iscsi.OpSCSICmd, flags, cli.itt, cli.cmdSN, false)
	req.SetExpectedDataTransferLength(uint32(length))
	req.SetExpStatSN(cli.statSN + 1)
	req.SetCDB(cdb)
	req.DataSegment = data
	if err := iscsi.WritePDU(cli.conn, req); err != nil {
		t.Fatalf("send command %#x: %v", cdb[0], err)
	}
	cli.itt++
	cli.cmdSN++
	return cli.itt - 1
}

// answers reads n answers and returns them by task tag. StatSN has to go up by
// one from each to the next.
func answers(t *testing.T, cli *testClient, n int) map[uint32]*iscsi.PDU {
	t.Helper()
	got := make(map[uint32]*iscsi.PDU, n)
	for len(got) < n {
		p, err := iscsi.ReadPDU(cli.conn)
		if err != nil {
			t.Fatalf("answer %d of %d: %v", len(got)+1, n, err)
		}
		if cli.statSN++; p.StatSN() != cli.statSN {
			t.Fatalf("StatSN of %s is %d, want %d", iscsi.OpcodeName(p.Opcode()), p.StatSN(), cli.statSN)
		}
		if got[p.InitiatorTaskTag()] != nil {
			t.Fatalf("two answers for task %d", p.InitiatorTaskTag())
		}
		got[p.InitiatorTaskTag()] = p
	}
	return got
}

func wantStatus(t *testing.T, got map[uint32]*iscsi.PDU, tag uint32, opcode uint8, what string) *iscsi.PDU {
	t.Helper()
	p := got[tag]
	if p == nil {
		t.Fatalf("%s got no answer", what)
	}
	if p.Opcode() != opcode || p.SCSIStatusByte() != iscsi.StatusGood {
		t.Fatalf("%s: answer %s with status %#x", what, iscsi.OpcodeName(p.Opcode()), p.SCSIStatusByte())
	}
	return p
}

// A flush takes as long as the disks of the replicas do. The commands that
// arrive meanwhile do not wait for it, and neither does a ping: without an
// answer to that one the initiator gives the connection up.
func TestCommandsAreAnsweredWhileAFlushRuns(t *testing.T) {
	_, cli, b, ctx := startSlowSyncTarget(t)
	flush := sendCommand(t, cli, syncCache, 1, nil, 0)
	if err := b.gate.Arrived(ctx, "the flush reaches the backend"); err != nil {
		t.Fatal(err)
	}

	data := bytes.Repeat([]byte("side"), 128)
	write := sendCommand(t, cli, writeCDB10(3, 1), 1, data, 0)
	wantStatus(t, answers(t, cli, 1), write, iscsi.OpSCSIResp, "a write")
	read := sendCommand(t, cli, readCDB10(3, 1), 1, nil, 512)
	if p := wantStatus(t, answers(t, cli, 1), read, iscsi.OpSCSIDataIn, "a read"); !bytes.Equal(p.DataSegment, data) {
		t.Error("the read does not return what was written")
	}
	ready := sendCommand(t, cli, [16]byte{iscsi.ScsiTestUnitReady}, 1, nil, 0)
	wantStatus(t, answers(t, cli, 1), ready, iscsi.OpSCSIResp, "TEST UNIT READY")
	ping(t, cli)

	b.gate.Release()
	wantStatus(t, answers(t, cli, 1), flush, iscsi.OpSCSIResp, "the flush")
}

// ping returns the answer to a NOP-Out, which has to be the next one.
func ping(t *testing.T, cli *testClient) *iscsi.PDU {
	t.Helper()
	const tag = 0x9000
	req := numberedPDU(iscsi.OpNOPOut, iscsi.FlagF, tag, cli.cmdSN, true)
	req.SetTargetTransferTag(0xffffffff)
	if err := iscsi.WritePDU(cli.conn, req); err != nil {
		t.Fatal(err)
	}
	p := answers(t, cli, 1)[tag]
	if p == nil || p.Opcode() != iscsi.OpNOPIn {
		t.Fatalf("answer to the ping: %v", p)
	}
	return p
}

// wantWindow wants room for n commands more.
func wantWindow(t *testing.T, cli *testClient, p *iscsi.PDU, n uint32, when string) {
	t.Helper()
	if got := p.MaxCmdSN() - cli.cmdSN + 1; p.ExpCmdSN() != cli.cmdSN || got != n {
		t.Fatalf("%s: ExpCmdSN %d, the next command is %d; the window has room for %d, want %d", when, p.ExpCmdSN(), cli.cmdSN, int32(got), n)
	}
}

// The initiator sends as many commands as the window lets it, and a ping behind
// them. A window that leaves out the commands that run is closed when the
// target has no room, so the target still gets to the ping.
func TestTheCommandWindowLeavesOutTheCommandsThatRun(t *testing.T) {
	const window = 32
	_, cli, b, _ := startSlowSyncTarget(t)
	wantWindow(t, cli, ping(t, cli), window, "nothing runs")
	for range window {
		sendCommand(t, cli, syncCache, 1, nil, 0)
	}
	wantWindow(t, cli, ping(t, cli), 0, "32 commands run")
	b.gate.Release()
	for n := uint32(1); n <= window; n++ {
		for _, p := range answers(t, cli, 1) {
			wantWindow(t, cli, p, n, fmt.Sprintf("answer %d", n))
		}
	}

	block := bytes.Repeat([]byte("room"), 128)
	refused := readCDB10(0xfffffff0, 1)
	for _, tc := range []struct {
		what    string
		cdb     [16]byte
		data    []byte
		readLen int
	}{
		{"a write", writeCDB10(0, 1), block, 0},
		{"a write that announces another length", writeCDB10(0, 2), block, 0},
		{"a read", readCDB10(0, 1), nil, 512},
		{"a refused read", refused, nil, 512},
	} {
		sendCommand(t, cli, tc.cdb, 1, tc.data, tc.readLen)
		for _, p := range answers(t, cli, 1) {
			wantWindow(t, cli, p, window, "the answer to "+tc.what)
		}
		wantWindow(t, cli, ping(t, cli), window, "after "+tc.what)
	}
	immediate := numberedPDU(iscsi.OpSCSICmd, iscsi.FlagF|1, 0x9001, cli.cmdSN, true) // TEST UNIT READY
	if err := iscsi.WritePDU(cli.conn, immediate); err != nil {
		t.Fatal(err)
	}
	for _, p := range answers(t, cli, 1) {
		wantWindow(t, cli, p, window, "an immediate command takes no room")
	}
}

// A command that asks for its place in the order waits for the commands before
// it, and so do a task management request and a logout.
func TestSomeRequestsWaitForTheCommandsBeforeThem(t *testing.T) {
	const ordered = 2
	for _, tc := range []struct {
		what string
		send func(t *testing.T, cli *testClient) uint32
	}{
		{"a read with the attribute ORDERED", func(t *testing.T, cli *testClient) uint32 {
			return sendCommand(t, cli, readCDB10(0, 1), ordered, nil, 512)
		}},
		{"a task management request", func(t *testing.T, cli *testClient) uint32 {
			sendTaskMgmt(t, cli, iscsi.TMFAbortTaskSet, 0, 77, 0xffffffff)
			return 77
		}},
		{"a logout", func(t *testing.T, cli *testClient) uint32 {
			if err := iscsi.WritePDU(cli.conn, numberedPDU(iscsi.OpLogoutReq, iscsi.FlagF, 78, cli.cmdSN, false)); err != nil {
				t.Fatal(err)
			}
			return 78
		}},
	} {
		t.Run(tc.what, func(t *testing.T) {
			_, cli, b, ctx := startSlowSyncTarget(t)
			flush := sendCommand(t, cli, syncCache, 1, nil, 0)
			if err := b.gate.Arrived(ctx, "the flush reaches the backend"); err != nil {
				t.Fatal(err)
			}
			tag := tc.send(t, cli)
			first := make(chan map[uint32]*iscsi.PDU, 1)
			go func() {
				if p, err := iscsi.ReadPDU(cli.conn); err == nil {
					first <- map[uint32]*iscsi.PDU{p.InitiatorTaskTag(): p}
				}
				close(first)
			}()
			if err := waits.Absent(ctx, "an answer while the flush runs", 50*time.Millisecond, func() bool { return len(first) > 0 }); err != nil {
				t.Fatal(err)
			}
			b.gate.Release()
			got, err := waits.Recv(ctx, "the first answer", first)
			if err != nil {
				t.Fatal(err)
			}
			wantStatus(t, got, flush, iscsi.OpSCSIResp, "the flush")
			cli.statSN++
			if p := answers(t, cli, 1)[tag]; p == nil {
				t.Fatalf("%s got no answer after the flush", tc.what)
			}
		})
	}
}

// The number of commands that the backend works on for a session is bounded,
// also for an initiator that does not keep to the window.
func TestASessionRuns32CommandsAtATime(t *testing.T) {
	const limit, sent = 32, 40
	_, cli, b, ctx := startSlowSyncTarget(t)
	for range sent {
		sendCommand(t, cli, syncCache, 1, nil, 0)
	}
	if err := waits.Poll(ctx, "32 commands run", 5*time.Millisecond, func(context.Context) (bool, error) { return b.running.Load() >= limit, nil }); err != nil {
		t.Fatal(err)
	}
	if err := waits.Absent(ctx, "more commands than that", 50*time.Millisecond, func() bool { return b.running.Load() > limit }); err != nil {
		t.Fatal(err)
	}
	b.gate.Release()
	for tag, p := range answers(t, cli, sent) {
		if p.SCSIStatusByte() != iscsi.StatusGood {
			t.Errorf("task %d: status %#x", tag, p.SCSIStatusByte())
		}
	}
}

// Close returns after the last command has left the backend, also when the
// initiator is gone.
func TestTheTargetClosesAfterTheCommandsThatRun(t *testing.T) {
	tg, cli, b, ctx := startSlowSyncTarget(t)
	sendCommand(t, cli, syncCache, 1, nil, 0)
	if err := b.gate.Arrived(ctx, "the flush reaches the backend"); err != nil {
		t.Fatal(err)
	}
	_ = cli.conn.Close()
	closed := make(chan struct{})
	go func() { _ = tg.Close(); close(closed) }()
	if err := waits.Absent(ctx, "the end of Close while a command runs", 50*time.Millisecond, func() bool {
		select {
		case <-closed:
			return true
		default:
			return false
		}
	}); err != nil {
		t.Fatal(err)
	}
	b.gate.Release()
	if err := waits.Closed(ctx, "Close", closed); err != nil {
		t.Fatal(err)
	}
}

// slowReadBackend holds every Read at the gate.
type slowReadBackend struct {
	*testback.RecordingBackend
	gate *waits.Gate
}

func (b *slowReadBackend) Read(ctx context.Context, off int64, p []byte) (int, error) {
	b.gate.Arrive()
	return b.RecordingBackend.Read(ctx, off, p)
}

// togetherConn keeps what is written until it is sent with one write.
type togetherConn struct {
	net.Conn
	kept bytes.Buffer
}

func (c *togetherConn) Write(p []byte) (int, error) { return c.kept.Write(p) }

// A read that nothing follows is run by the reader of the session. One that
// arrives together with more is not: it may take long, and what is behind it
// does not wait.
func TestAReadDoesNotHoldUpWhatArrivedWithIt(t *testing.T) {
	ctx, cancel := waits.Deadline(t, t.Context(), 20*time.Second)
	defer cancel()
	b := &slowReadBackend{RecordingBackend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), gate: waits.NewGate(t)}
	tg, addr := startTarget(t, iscsi.TargetConfig{Provider: testback.NewStaticProvider(b), Logger: log.New(io.Discard, "", 0)})
	t.Cleanup(func() { b.gate.Release(); _ = tg.Close() })
	cli := dialAndLogin(t, addr)

	together := &togetherConn{Conn: cli.conn}
	cli.conn = together
	read := sendCommand(t, cli, readCDB10(3, 1), 1, nil, 512)
	ready := sendCommand(t, cli, [16]byte{iscsi.ScsiTestUnitReady}, 1, nil, 0)
	cli.conn = together.Conn
	if _, err := cli.conn.Write(together.kept.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := b.gate.Arrived(ctx, "the read reaches the backend"); err != nil {
		t.Fatal(err)
	}
	wantStatus(t, answers(t, cli, 1), ready, iscsi.OpSCSIResp, "TEST UNIT READY")
	b.gate.Release()
	wantStatus(t, answers(t, cli, 1), read, iscsi.OpSCSIDataIn, "the read")
}

// waitingWriteBackend holds the first write until there is room or its context
// ends, as the log does.
type waitingWriteBackend struct {
	*testback.RecordingBackend
	first      atomic.Bool
	held, room waits.Event
}

func (b *waitingWriteBackend) Write(ctx context.Context, off int64, p []byte) (int, error) {
	if b.first.CompareAndSwap(false, true) {
		b.held.Mark()
		select {
		case <-b.room.Done():
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return b.RecordingBackend.Write(ctx, off, p)
}

// An initiator that loses its connection sends the commands without an answer
// again on the next one, and goes on. A write of the old connection that still
// waits in the backend must not land after that.
func TestAWriteOfALostConnectionDoesNotLandLater(t *testing.T) {
	ctx, cancel := waits.Deadline(t, t.Context(), 20*time.Second)
	defer cancel()
	b := &waitingWriteBackend{RecordingBackend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})}
	tg, addr := startTarget(t, iscsi.TargetConfig{Provider: testback.NewStaticProvider(b), Logger: log.New(io.Discard, "", 0)})
	defer tg.Close()
	lost := dialAndLogin(t, addr)
	sendCommand(t, lost, writeCDB10(0, 1), 1, bytes.Repeat([]byte("old "), 128), 0)
	if err := b.held.Wait(ctx, "the write reaches the backend"); err != nil {
		t.Fatal(err)
	}
	_ = lost.conn.Close()

	next := dialAndLogin(t, addr)
	data := bytes.Repeat([]byte("new "), 128)
	write := sendCommand(t, next, writeCDB10(0, 1), 1, data, 0)
	wantStatus(t, answers(t, next, 1), write, iscsi.OpSCSIResp, "the write of the next connection")
	oneLeft := func(context.Context) (bool, error) { return tg.NormalSessions() == 1, nil }
	// Less than the budget of a write command, which ends a waiting write by itself.
	soon, stop := waits.Deadline(t, ctx, frontend.WriteCommandBudget/2)
	defer stop()
	_ = waits.Poll(soon, "the lost session ends", 5*time.Millisecond, oneLeft)
	b.room.Mark() // a write that still waits lands now
	if err := waits.Poll(ctx, "the lost session ends", 5*time.Millisecond, oneLeft); err != nil {
		t.Fatal(err)
	}
	read := sendCommand(t, next, readCDB10(0, 1), 1, nil, 512)
	if p := wantStatus(t, answers(t, next, 1), read, iscsi.OpSCSIDataIn, "a read"); !bytes.Equal(p.DataSegment, data) {
		t.Errorf("the block reads %q, the acknowledged write was %q", p.DataSegment[:4], data[:4])
	}
}

// Many commands in flight: each gets one answer, StatSN has no gap, and a read
// returns the newest write that had its status when the read was sent.
func TestManyCommandsInFlight(t *testing.T) {
	const depth, total, blocks = 24, 3000, 16
	b := testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})
	tg, addr := startTarget(t, iscsi.TargetConfig{Provider: testback.NewStaticProvider(b), Logger: log.New(io.Discard, "", 0)})
	defer tg.Close()
	cli := dialAndLogin(t, addr)
	block := func(lba, gen int) []byte { return bytes.Repeat([]byte(fmt.Sprintf("%07d.%07d|", lba, gen)), 32) }
	type task struct {
		lba, gen int // lba -1: a flush
		read     bool
	}
	flying, busy, newest := map[uint32]task{}, map[int]bool{}, map[int]int{}
	send := func(i int) {
		lba := i % blocks
		if i%11 == 0 || busy[lba] {
			flying[sendCommand(t, cli, syncCache, 1, nil, 0)] = task{lba: -1}
			return
		}
		busy[lba] = true
		if newest[lba] > 0 && i%3 == 0 {
			flying[sendCommand(t, cli, readCDB10(uint32(lba), 1), 1, nil, 512)] = task{lba, newest[lba], true}
			return
		}
		flying[sendCommand(t, cli, writeCDB10(uint32(lba), 1), 1, block(lba, i), 0)] = task{lba, i, false}
	}
	for i := 1; i <= total || len(flying) > 0; {
		for ; i <= total && len(flying) < depth; i++ {
			send(i)
		}
		for tag, p := range answers(t, cli, 1) {
			k, ok := flying[tag]
			if !ok {
				t.Fatalf("an answer for task %d, which is not in flight", tag)
			}
			delete(flying, tag)
			delete(busy, k.lba)
			switch {
			case p.SCSIStatusByte() != iscsi.StatusGood:
				t.Fatalf("task %d: status %#x", tag, p.SCSIStatusByte())
			case k.read && !bytes.Equal(p.DataSegment, block(k.lba, k.gen)):
				t.Fatalf("block %d reads %.16q, want write %d", k.lba, p.DataSegment, k.gen)
			case !k.read && k.lba >= 0:
				newest[k.lba] = k.gen
			}
		}
	}
	if err := cli.conn.Close(); err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
}
