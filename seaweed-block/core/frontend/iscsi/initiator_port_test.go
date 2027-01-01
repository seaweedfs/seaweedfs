package iscsi_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// firstWriteBackend holds the first write at the gate, as a log without room
// does. If the backend gives up, the write ends without effect once its context
// is cancelled. The write's own deadline does not end it, so a login that gets in
// ahead of that deadline has cancelled the write.
type firstWriteBackend struct {
	*testback.RecordingBackend
	gate    *waits.Gate
	givesUp bool
	writes  atomic.Int64
	left    atomic.Bool // the first write has left the backend
}

func (b *firstWriteBackend) Write(ctx context.Context, off int64, p []byte) (int, error) {
	if b.writes.Add(1) == 1 {
		defer b.left.Store(true)
		held := make(chan struct{})
		go func() { b.gate.Arrive(); close(held) }()
		cancelled := make(chan struct{})
		if b.givesUp {
			context.AfterFunc(ctx, func() {
				if errors.Is(ctx.Err(), context.Canceled) {
					close(cancelled)
				}
			})
		}
		select {
		case <-held:
		case <-cancelled:
			return 0, ctx.Err()
		}
	}
	return b.RecordingBackend.Write(ctx, off, p)
}

func startFirstWriteTarget(t *testing.T, givesUp bool, set ...func(*iscsi.TargetConfig)) (*iscsi.Target, string, *firstWriteBackend, context.Context) {
	t.Helper()
	ctx, cancel := waits.Deadline(t, t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	b := &firstWriteBackend{RecordingBackend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), gate: waits.NewGate(t), givesUp: givesUp}
	cfg := iscsi.TargetConfig{Provider: testback.NewStaticProvider(b), Logger: log.New(io.Discard, "", 0)}
	for _, f := range set {
		f(&cfg)
	}
	tg, addr := startTarget(t, cfg)
	t.Cleanup(func() { b.gate.Release(); _ = tg.Close() })
	return tg, addr, b, ctx
}

// The ISIDs that dialAndRequestLogin gives start with 0x02.
var onePort = loginOptions{ISID: [6]byte{0x80, 0x3d, 0, 0, 0, 0xaa}}

func sendWrite(t *testing.T, cli *testClient, lba uint32, block []byte) {
	t.Helper()
	req := numberedPDU(iscsi.OpSCSICmd, iscsi.FlagF|iscsi.FlagW, cli.itt, cli.cmdSN, false)
	cli.itt++
	cli.cmdSN++
	req.SetExpectedDataTransferLength(uint32(len(block)))
	req.SetCDB(writeCDB10(lba, 1))
	req.DataSegment = block
	if err := iscsi.WritePDU(cli.conn, req); err != nil {
		t.Fatal(err)
	}
}

// wantCutOff wants the target to close the connection without a word.
func wantCutOff(t *testing.T, cli *testClient, what string) {
	t.Helper()
	p, err := iscsi.ReadPDU(cli.conn)
	if err == nil {
		t.Fatalf("%s got %s, want the end of its connection", what, iscsi.OpcodeName(p.Opcode()))
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("%s: the connection stays open", what)
	}
}

// wantTryLater wants the login of cli refused as one to send again.
func wantTryLater(t *testing.T, cli *testClient, what string) {
	t.Helper()
	// Well within sessionEndWait, so that only the expected cause refuses.
	_ = cli.conn.SetDeadline(time.Now().Add(5 * time.Second))
	p, err := iscsi.ReadPDU(cli.conn)
	if err != nil {
		t.Fatalf("%s: %v, want a Login Response", what, err)
	}
	// 0x01 of class 0x03 is Service Unavailable (RFC 7143 11.13.5).
	if p.LoginStatusClass() != iscsi.LoginStatusTargetErr || p.LoginStatusDetail() != 0x01 || p.LoginTransit() {
		t.Fatalf("%s: status %02x%02x transit=%v, want 0301 and no transit", what, p.LoginStatusClass(), p.LoginStatusDetail(), p.LoginTransit())
	}
}

// An initiator that loses its connection logs in again, sends its writes again
// and then newer ones to the same blocks. No write of the old connection may land
// after those.
func TestNoWriteOfTheOldConnectionLandsAfterTheNextLogin(t *testing.T) {
	tg, addr, b, ctx := startFirstWriteTarget(t, true)
	const blocks = 3
	content := func(who string, lba uint32) []byte { return bytes.Repeat([]byte{who[0], byte('0' + lba)}, 256) }

	old := dialAndLoginOpts(t, addr, onePort)
	for lba := range uint32(blocks) {
		sendWrite(t, old, lba, content("old", lba))
	}
	if err := b.gate.Arrived(ctx, "the first write reaches the backend"); err != nil {
		t.Fatal(err)
	}
	_ = old.conn.Close()

	next := dialAndLoginOpts(t, addr, onePort)
	for lba := range uint32(blocks) {
		status, _ := next.scsiCmd(t, writeCDB10(lba, 1), content("new", lba), 0)
		expectGood(t, status, "a write of the next connection")
	}
	b.gate.Release()
	waitSessions(t, tg.NormalSessions, 1) // the old one is over
	for lba := range uint32(blocks) {
		status, got := next.scsiCmd(t, readCDB10(lba, 1), nil, 512)
		expectGood(t, status, "a read")
		if !bytes.Equal(got, content("new", lba)) {
			t.Errorf("block %d reads %.4q, the acknowledged write was %.4q", lba, got, content("new", lba))
		}
	}
}

// A login does not get its answer before the last command of the earlier session
// has left the backend. Only one login of a port waits: the next one takes its
// place, and it is refused at once.
func TestALoginWaitsForTheCommandsOfTheEarlierSession(t *testing.T) {
	_, addr, b, ctx := startFirstWriteTarget(t, false)
	first := dialAndLoginOpts(t, addr, onePort)
	sendWrite(t, first, 0, make([]byte, 512))
	if err := b.gate.Arrived(ctx, "the write reaches the backend"); err != nil {
		t.Fatal(err)
	}
	second := dialAndRequestLogin(t, addr, onePort)
	wantCutOff(t, first, "the session")
	third := dialAndRequestLogin(t, addr, onePort)
	wantTryLater(t, second, "the login that waited")

	answer := make(chan *iscsi.PDU, 1)
	go func() {
		p, _ := iscsi.ReadPDU(third.conn)
		answer <- p
	}()
	if err := waits.Absent(ctx, "an answer while the write runs", 50*time.Millisecond, func() bool { return len(answer) > 0 }); err != nil {
		t.Fatal(err)
	}
	b.gate.Release()
	p, err := waits.Recv(ctx, "the answer after the write", answer)
	if err != nil || p == nil || p.LoginStatusClass() != iscsi.LoginStatusSuccess {
		t.Fatalf("the third login: %v, %v", p, err)
	}
	status, _ := third.scsiCmd(t, [16]byte{iscsi.ScsiTestUnitReady}, nil, 0)
	expectGood(t, status, "TEST UNIT READY of the third session")

	fourth := dialAndLoginOpts(t, addr, onePort)
	wantCutOff(t, third, "the third session")
	fourth.logout(t)
}

// Only a login of the same initiator name and ISID ends a session.
func TestALoginLeavesTheSessionsOfOtherPortsAlone(t *testing.T) {
	_, addr, b, _ := startFirstWriteTarget(t, true)
	b.gate.Release()
	first := dialAndLoginOpts(t, addr, onePort)
	for _, tc := range []struct {
		what    string
		opts    loginOptions
		refused bool
	}{
		{"another ISID", loginOptions{}, false},
		{"another initiator with the same ISID", loginOptions{InitiatorName: "iqn.2026-04.example.host:other", ISID: onePort.ISID}, false},
		{"a discovery session", loginOptions{SessionType: iscsi.SessionTypeDiscovery, ISID: onePort.ISID}, false},
		{"a login that is refused", loginOptions{TargetName: "iqn.2026-04.example.v3:none", ISID: onePort.ISID}, true},
	} {
		if tc.refused {
			cli := dialAndRequestLogin(t, addr, tc.opts)
			if p, err := iscsi.ReadPDU(cli.conn); err != nil || p.LoginStatusClass() == iscsi.LoginStatusSuccess {
				t.Fatalf("%s: %v, %v", tc.what, p, err)
			}
		} else {
			defer dialAndLoginOpts(t, addr, tc.opts).conn.Close()
		}
		status, _ := first.scsiCmd(t, [16]byte{iscsi.ScsiTestUnitReady}, nil, 0)
		expectGood(t, status, "the first session after "+tc.what)
	}
	first.logout(t)
}
