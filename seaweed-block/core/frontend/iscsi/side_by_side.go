package iscsi

import (
	"encoding/binary"
	"sync"
)

// Bounds of what the backend works on at a time for one session. An initiator
// that keeps to the command window does not reach them. For one that does not,
// a command without room waits, and the session reads nothing more until then.
const (
	maxRunningCommands = cmdSNWindow
	maxRunningBytes    = 64 << 20 // of data; one command alone may have more
)

// runsBesideOthers reports whether a command may run while others do. It may
// unless the initiator asks for an order (task attributes ORDERED, HEAD OF
// QUEUE and ACA, RFC 7143 11.3.1): the handler keeps nothing from one command
// to the next. A flush has to cover the writes that had their status when it
// was sent, and those have left the backend.
func runsBesideOthers(req *PDU) bool {
	const untagged, simple = 0, 1
	attr := req.OpSpecific1() & 0x07
	return attr == untagged || attr == simple
}

// commandBytes is how much data a command holds while it runs. A read holds what
// came with its request too, which an initiator has no reason to send.
func (s *Session) commandBytes(cdb [16]byte, dataOut []byte) int64 {
	came, blocks := int64(len(dataOut)), uint32(0)
	switch cdb[0] {
	case ScsiRead10:
		blocks = uint32(binary.BigEndian.Uint16(cdb[7:9]))
	case ScsiRead16:
		blocks = binary.BigEndian.Uint32(cdb[10:14])
	default:
		return came
	}
	// A longer read is refused before it has a buffer.
	return came + min(int64(blocks)*int64(s.handler.BlockSize()), maxReadBytes)
}

// alone reports whether the reader runs the command itself, as a goroutine costs
// a short read about a tenth of its time. It does so for a short read while no
// other command runs and nothing that was sent after it has arrived.
func (s *Session) alone(cdb [16]byte, bytes int64) bool {
	const short = 64 << 10
	read := cdb[0] == ScsiRead10 || cdb[0] == ScsiRead16
	return read && bytes <= short && len(s.pending) == 0 && s.in.Buffered() == 0 && s.running.none()
}

// runningCommands counts the commands that the backend works on.
type runningCommands struct {
	mu    sync.Mutex
	ended *sync.Cond
	n     int
	bytes int64
}

func newRunningCommands() *runningCommands {
	r := &runningCommands{}
	r.ended = sync.NewCond(&r.mu)
	return r
}

// begin waits until there is room for one more command with that much data.
func (r *runningCommands) begin(bytes int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for r.n > 0 && (r.n >= maxRunningCommands || r.bytes+bytes > maxRunningBytes) {
		r.ended.Wait()
	}
	r.n++
	r.bytes += bytes
}

func (r *runningCommands) none() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n == 0
}

func (r *runningCommands) end(bytes int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.n--
	r.bytes -= bytes
	r.ended.Broadcast()
}

// wait returns once every command has ended, the send of its answer included.
func (r *runningCommands) wait() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for r.n > 0 {
		r.ended.Wait()
	}
}

// send runs write, which sends the PDUs of one answer, with no other answer
// between them. After an error nothing more is sent: the initiator could not
// tell what is missing.
func (s *Session) send(write func() error) error {
	s.txMu.Lock()
	defer s.txMu.Unlock()
	if s.txErr == nil {
		s.txErr = write()
	}
	return s.txErr
}

// fail ends the session with the error of a command that runs beside the reader,
// which finds the connection closed.
func (s *Session) fail(err error) {
	s.txMu.Lock()
	defer s.txMu.Unlock()
	if s.txErr == nil {
		s.txErr = err
	}
	_ = s.conn.Close()
}

// failure is the error that ended the session, if a command or a send did.
func (s *Session) failure() error {
	s.txMu.Lock()
	defer s.txMu.Unlock()
	return s.txErr
}

// sendWithStatSN sends one PDU that advances StatSN.
func (s *Session) sendWithStatSN(p *PDU) error {
	return s.send(func() error { return s.writeWithStatSN(p) })
}

// writeWithStatSN needs txMu.
func (s *Session) writeWithStatSN(p *PDU) error {
	s.statSN++
	p.SetStatSN(s.statSN)
	s.setCmdWindow(p)
	return WritePDU(s.conn, p)
}

// commandEnds gives the place of req in the command window back. The PDU with
// its status tells the initiator. It needs txMu.
func (s *Session) commandEnds(req *PDU) {
	if !req.Immediate() {
		s.inWindow--
	}
}
