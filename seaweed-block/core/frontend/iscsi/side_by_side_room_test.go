package iscsi

import (
	"bufio"
	"bytes"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The data of the commands that run is bounded too. One command alone runs
// whatever its size.
func TestRunningCommandsAreBoundedByTheirData(t *testing.T) {
	ctx, cancel := waits.Deadline(t, t.Context(), 10*time.Second)
	defer cancel()
	r := newRunningCommands()
	r.begin(maxRunningBytes + 1)
	began := make(chan struct{})
	go func() { r.begin(1); close(began) }()
	if err := waits.Absent(ctx, "one more command", 50*time.Millisecond, func() bool {
		select {
		case <-began:
			return true
		default:
			return false
		}
	}); err != nil {
		t.Fatal(err)
	}
	r.end(maxRunningBytes + 1)
	if err := waits.Closed(ctx, "the next command", began); err != nil {
		t.Fatal(err)
	}
	r.begin(maxRunningBytes - 1) // together they have just as much as may run
	r.end(maxRunningBytes - 1)
	r.end(1)
	r.wait()
}

// A command counts with all the data that it holds.
func TestACommandCountsWithItsData(t *testing.T) {
	s := &Session{handler: NewSCSIHandler(HandlerConfig{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})})}
	block := int64(s.handler.BlockSize())
	for _, c := range []struct {
		what string
		cdb  [16]byte
		came int
		want int64
	}{
		{what: "READ(10) of 3 blocks", cdb: [16]byte{0: ScsiRead10, 8: 3}, want: 3 * block},
		{what: "READ(16) of 3 blocks", cdb: [16]byte{0: ScsiRead16, 13: 3}, want: 3 * block},
		{what: "a read that came with data", cdb: [16]byte{0: ScsiRead10, 8: 3}, came: 3 << 20, want: 3<<20 + 3*block},
		{what: "a read that is too long", cdb: [16]byte{0: ScsiRead16, 10: 0xff}, want: maxReadBytes},
		{what: "a write", cdb: [16]byte{0: ScsiWrite10, 8: 1}, came: 4096, want: 4096},
	} {
		if got := s.commandBytes(c.cdb, make([]byte, c.came)); got != c.want {
			t.Errorf("%s: %d bytes, want %d", c.what, got, c.want)
		}
	}
}

// oneWayConn receives, and cannot send.
type oneWayConn struct{ net.Conn }

var errOneWay = errors.New("no way back")

func (oneWayConn) Write([]byte) (int, error) { return 0, errOneWay }

// An answer that cannot be sent leaves the initiator waiting for it, whatever
// comes after. The session ends, so that the initiator logs in again.
func TestAnAnswerThatCannotBeSentEndsTheSession(t *testing.T) {
	ctx, cancel := waits.Deadline(t, t.Context(), 10*time.Second)
	defer cancel()
	initiator, target := net.Pipe()
	defer initiator.Close()
	s := newSession(oneWayConn{target}, nil, nil, "v1", HandlerConfig{}, NegotiableConfig{}, 0, nil, nil, nil)
	s.state, s.negResult.SessionType = SessionFullFeature, SessionTypeNormal
	s.handler = NewSCSIHandler(HandlerConfig{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})})
	ended := make(chan error, 1)
	go func() { ended <- s.fullFeatureLoop(ctx) }()
	ready := &PDU{}
	ready.SetOpcode(OpSCSICmd)
	ready.SetOpSpecific1(FlagF)
	if err := WritePDU(initiator, ready); err != nil {
		t.Fatal(err)
	}
	if _, err := waits.Recv(ctx, "the end of the session", ended); err != nil {
		t.Fatal(err)
	}
	s.running.wait()
	if err := s.failure(); !errors.Is(err, errOneWay) {
		t.Fatalf("the session ends with %v", err)
	}
}

// The reader runs a command itself only when nobody can have to wait for it.
func TestTheReaderRunsOnlyAShortReadThatIsAlone(t *testing.T) {
	cdb := func(op uint8) [16]byte { return [16]byte{op} }
	for _, c := range []struct {
		what    string
		cdb     [16]byte
		bytes   int64
		running int
		pending []*PDU
		arrived []byte
		want    bool
	}{
		{what: "READ(10)", cdb: cdb(ScsiRead10), bytes: 4096, want: true},
		{what: "READ(16) of 64 KiB", cdb: cdb(ScsiRead16), bytes: 64 << 10, want: true},
		{what: "a longer read", cdb: cdb(ScsiRead10), bytes: 64<<10 + 512},
		{what: "a write", cdb: cdb(ScsiWrite10), bytes: 4096},
		{what: "a flush", cdb: cdb(ScsiSyncCache10)},
		{what: "a read beside a command that runs", cdb: cdb(ScsiRead10), bytes: 4096, running: 1},
		{what: "a read with a request that came during a write", cdb: cdb(ScsiRead10), bytes: 4096, pending: []*PDU{{}}},
		{what: "a read with more behind it", cdb: cdb(ScsiRead10), bytes: 4096, arrived: []byte("next")},
	} {
		s := &Session{in: bufio.NewReader(bytes.NewReader(c.arrived)), running: newRunningCommands(), pending: c.pending}
		_, _ = s.in.Peek(len(c.arrived))
		for range c.running {
			s.running.begin(0)
		}
		if got := s.alone(c.cdb, c.bytes); got != c.want {
			t.Errorf("%s: the reader runs it: %v, want %v", c.what, got, c.want)
		}
	}
}
