package iscsi

// iSCSI session — minimal T2 scope.
//
// One session per TCP connection (MaxConnections=1 in the
// minimal negotiator). One goroutine reads:
//
//   loginPhase() → dispatch() per incoming request.
//
// SCSI commands run side by side, each in a goroutine of its own
// (side_by_side.go), so a cache flush does not hold up the reads and
// writes sent after it. The reader runs a short read itself when
// nothing else is there to do. The reader collects the data of a write first.
// It supports the OS-initiator essentials: discovery, login,
// R2T/Data-Out chunking for large writes, bounded pending commands
// during Data-Out, Data-Out timeout, and split Data-In for large
// reads. Target-side CHAP login auth is implemented in login.go. ALUA,
// MPIO, and mounted-volume failover are later frontend milestones.

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
)

// SessionState distinguishes login vs. FullFeature.
type SessionState int

const (
	SessionLogin SessionState = iota
	SessionFullFeature
	SessionClosed
)

// maxPendingQueue bounds commands queued while a write is collecting
// R2T-solicited Data-Out. Linux initiators can pipeline a later SCSI
// command during an earlier write's Data-Out phase; queueing keeps that
// legal shape from tearing down the session, while the bound prevents an
// unbounded memory sink from a hostile initiator.
const maxPendingQueue = 64

// Session carries one iSCSI session's per-connection state.
// Created by the Target on accept; driven by serve().
//
// Backend readiness and Session type interact as follows (fix
// for architect residual-risk note 2026-04-21 round-9):
//   - The login tells the type of the session.
//   - Discovery session → skip backend open entirely.
//     SendTargets / Logout / NOP-Out work without a backend.
//     iscsiadm -m discovery succeeds even when the volume's
//     adapter projection is still non-Healthy.
//   - Normal session → open the backend via Provider, before
//     the last answer of the login: that one says that the
//     initiator may send commands. A Provider.Open failure
//     (e.g. ErrNotReady) closes the connection without that
//     answer, and WITHOUT blocking subsequent discovery
//     attempts. An initiator that logged in, and is cut off
//     then, counts a failed try for each of its commands, and
//     fails them after a few.
type Session struct {
	conn    net.Conn
	handler *SCSIHandler
	logger  Logger

	state SessionState
	tsih  uint16

	// in is what the reader reads the connection through.
	in *bufio.Reader
	// running has the commands that the backend works on.
	running *runningCommands

	// txMu is held for all PDUs of one answer, and guards the fields below.
	txMu sync.Mutex
	// txErr is the error that ended the session. Nothing is sent after it.
	txErr error
	// StatSN advances per SCSI Response the target sends.
	statSN uint32
	// expCmdSN is the CmdSN expected of the next non-immediate request.
	// Every PDU that carries ExpCmdSN and MaxCmdSN takes them from here.
	expCmdSN uint32
	// inWindow counts the numbered SCSI commands without a status so far.
	inWindow uint32

	// Negotiator drives multi-round login parameter exchange.
	// negCfg + resolver + lister are injected by Target at
	// construction so this layer stays unaware of the target's
	// catalog.
	negCfg         NegotiableConfig
	dataOutTimeout time.Duration
	resolver       TargetResolver
	lister         TargetLister
	negResult      LoginResult

	// Only a Normal session opens the backend, at the end of its
	// login. provider + volumeID + hcfg are captured at session
	// construction; the SCSIHandler is built from them then.
	provider      frontend.Provider
	probeProvider ProbeBackendProvider
	volumeID      string
	hcfg          HandlerConfig
	// backend holds the opened backend so serve() can Close it
	// on exit. nil for Discovery sessions.
	backend frontend.Backend

	// Session lifetime.
	closed atomic.Bool

	// normalLive counts the target's live Normal sessions (nil: not
	// counted, as in tests that build a session alone).
	normalLive *atomic.Int64

	// ports has the sessions of the target by initiator port, and end ends
	// this one. A Normal login takes its port; serve leaves it at the end.
	ports     *initiatorPorts
	end       func()
	leavePort func()

	// pending holds non-Data-Out PDUs read while collectWriteData is
	// waiting for R2T-solicited Data-Out. The main loop drains this
	// before reading the socket again, so requests are taken in the
	// order received without rejecting initiator pipelining.
	pending []*PDU
}

// Logger is a tiny abstraction so Target callers can pipe logs
// without pulling in a specific logger package. log.Default
// satisfies it via a small adapter (see target.go).
type Logger interface {
	Printf(format string, args ...interface{})
}

// newSession builds a fresh session for the accepted conn.
// provider + volumeID + hcfg are captured for the backend open
// of a Normal session (residual-risk fix). The backend is NOT
// opened at construction.
func newSession(conn net.Conn, provider frontend.Provider, probeProvider ProbeBackendProvider, volumeID string, hcfg HandlerConfig, negCfg NegotiableConfig, dataOutTimeout time.Duration, resolver TargetResolver, lister TargetLister, logger Logger) *Session {
	return &Session{
		conn:           conn,
		logger:         logger,
		state:          SessionLogin,
		negCfg:         negCfg,
		dataOutTimeout: dataOutTimeout,
		resolver:       resolver,
		lister:         lister,
		provider:       provider,
		probeProvider:  probeProvider,
		volumeID:       volumeID,
		hcfg:           hcfg,
		in:             bufio.NewReaderSize(conn, 16<<10),
		running:        newRunningCommands(),
	}
}

// serve runs the session until the connection closes.
func (s *Session) serve(ctx context.Context) error {
	defer func() {
		if s.leavePort != nil {
			s.leavePort()
		}
	}()
	defer s.close()
	// Phase 1: login negotiation. A Normal login opens the backend.
	// Discovery sessions never touch the frontend.Provider — they only
	// need SendTargets, which comes from the TargetLister that
	// was wired at construction.
	if err := s.loginPhase(ctx); err != nil {
		return fmt.Errorf("login: %w", err)
	}
	if s.negResult.SessionType == SessionTypeNormal && s.normalLive != nil {
		s.normalLive.Add(1)
		defer s.normalLive.Add(-1)
	}
	// Phase 2: Full-Feature dispatch loop.
	ctx, cancelCommands := context.WithCancel(ctx)
	defer cancelCommands()
	err := s.fullFeatureLoop(ctx)
	// The session ends after its last command does. The initiator sends the ones
	// without an answer again on its next connection. One that still waits in the
	// backend must not land after that.
	s.close()
	cancelCommands()
	s.running.wait()
	if why := s.failure(); why != nil && errors.Is(err, net.ErrClosed) {
		return why // a command closed the connection under the reader
	}
	return err
}

func (s *Session) openBackendForNormalSession(ctx context.Context) error {
	backend, err := s.provider.Open(ctx, s.volumeID)
	if err != nil {
		probeBackend, ok := s.tryProbeBackend(ctx, err)
		if !ok {
			// Clean close — do NOT hold the socket. A parallel discovery attempt on
			// the listen addr must still make progress.
			if s.logger != nil {
				s.logger.Printf("iscsi: Provider.Open(%s): %v (closing Normal session)",
					s.volumeID, err)
			}
			return fmt.Errorf("provider open: %w", err)
		}
		backend = probeBackend
	}
	s.backend = backend
	hcfg := s.hcfg
	hcfg.Backend = backend
	s.handler = NewSCSIHandler(hcfg)
	return nil
}

func (s *Session) tryProbeBackend(ctx context.Context, openErr error) (frontend.Backend, bool) {
	if s.probeProvider == nil || !errors.Is(openErr, frontend.ErrNotReady) {
		return nil, false
	}
	alua := s.hcfg.ALUA
	if alua == nil {
		return nil, false
	}
	switch alua.ALUAState() {
	case ALUAActiveOptimized, ALUAActiveNonOptimized:
		return nil, false
	}
	backend, err := s.probeProvider.ProbeBackend(ctx, s.volumeID)
	if err != nil {
		if s.logger != nil {
			s.logger.Printf("iscsi: ProbeBackend(%s): %v", s.volumeID, err)
		}
		return nil, false
	}
	if s.logger != nil {
		s.logger.Printf("iscsi: Provider.Open(%s): %v; using ALUA metadata probe backend", s.volumeID, openErr)
	}
	return backend, true
}

func (s *Session) loginPhase(ctx context.Context) error {
	neg := NewLoginNegotiator(s.negCfg)
	for s.state == SessionLogin {
		pdu, err := ReadPDU(s.in)
		if err != nil {
			return err
		}
		if pdu.Opcode() != OpLoginReq {
			return fmt.Errorf("%w: expected Login-Request, got %s",
				ErrLoginInvalidRequest, OpcodeName(pdu.Opcode()))
		}
		// Numbering starts at the leading login, which is immediate.
		s.expCmdSN = pdu.CmdSN()
		resp := neg.HandleLoginPDU(pdu, s.resolver)
		if resp.LoginStatusClass() == LoginStatusSuccess {
			s.setCmdWindow(resp)
		}
		if neg.Done() && neg.Result().SessionType == SessionTypeNormal {
			free := true
			if s.ports != nil {
				r := neg.Result()
				s.leavePort, free = s.ports.take(initiatorPort{r.InitiatorName, r.ISID}, s.end)
			}
			if !free {
				// The initiator tries again.
				setLoginReject(resp, LoginStatusTargetErr, LoginDetailServiceUnavailable)
			} else if err := s.openBackendForNormalSession(ctx); err != nil {
				return err
			}
		}
		if err := WritePDU(s.conn, resp); err != nil {
			return err
		}
		// If negotiator emitted a reject, the response status is
		// non-Success; close the session after the reply.
		if resp.LoginStatusClass() != LoginStatusSuccess {
			return fmt.Errorf("login rejected: class=0x%02x detail=0x%02x",
				resp.LoginStatusClass(), resp.LoginStatusDetail())
		}
		if neg.Done() {
			s.state = SessionFullFeature
			s.negResult = neg.Result()
			if s.logger != nil {
				s.logger.Printf("session: FullFeature initiator=%q target=%q type=%q",
					s.negResult.InitiatorName, s.negResult.TargetName, s.negResult.SessionType)
			}
			return nil
		}
	}
	return nil
}

func (s *Session) fullFeatureLoop(ctx context.Context) error {
	for s.state == SessionFullFeature {
		pdu, err := s.nextPDU()
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		if err := s.dispatch(ctx, pdu); err != nil {
			return err
		}
	}
	return nil
}

func (s *Session) nextPDU() (*PDU, error) {
	if len(s.pending) > 0 {
		pdu := s.pending[0]
		copy(s.pending, s.pending[1:])
		s.pending[len(s.pending)-1] = nil
		s.pending = s.pending[:len(s.pending)-1]
		return pdu, nil
	}
	return ReadPDU(s.in)
}

// countCmdSN moves expCmdSN past a non-immediate request. An immediate one
// does not advance CmdSN (RFC 7143 4.2.2.1), and Data-Out carries none.
func (s *Session) countCmdSN(req *PDU) {
	switch req.Opcode() {
	case OpSCSICmd, OpSCSITaskMgmt, OpTextReq, OpLogoutReq, OpNOPOut:
		if !req.Immediate() {
			s.txMu.Lock()
			s.expCmdSN = req.CmdSN() + 1
			if req.Opcode() == OpSCSICmd {
				s.inWindow++
			}
			s.txMu.Unlock()
		}
	}
}

// cmdSNWindow is the number of commands the initiator may have in flight.
const cmdSNWindow = 32

// setCmdWindow leaves the commands that still run out of the window: the reader
// then has room for every command that the initiator may send, and gets to the
// ping behind them.
func (s *Session) setCmdWindow(resp *PDU) {
	resp.SetExpCmdSN(s.expCmdSN)
	resp.SetMaxCmdSN(s.expCmdSN + cmdSNWindow - 1 - s.inWindow)
}

func (s *Session) dispatch(ctx context.Context, pdu *PDU) error {
	s.countCmdSN(pdu)
	switch pdu.Opcode() {
	case OpSCSICmd:
		// Discovery sessions reject SCSI commands per RFC 7143
		// §6.2 — discovery is a control plane only. Reply with
		// Reject so iscsiadm doesn't hang.
		if s.negResult.SessionType == SessionTypeDiscovery {
			return fmt.Errorf("SCSI command in Discovery session")
		}
		if s.handler == nil {
			return fmt.Errorf("SCSI handler not configured for this session")
		}
		return s.handleSCSICmd(ctx, pdu)
	case OpSCSITaskMgmt:
		if s.negResult.SessionType == SessionTypeDiscovery {
			return fmt.Errorf("task management request in Discovery session")
		}
		return s.handleTaskMgmt(pdu)
	case OpSCSIDataOut:
		// In the minimal session, SCSI-Cmd carries immediate data
		// for all writes (see handleSCSICmd). A stray Data-Out
		// without a preceding R2T is a protocol error.
		return fmt.Errorf("unexpected Data-Out without R2T")
	case OpTextReq:
		return s.handleTextReq(pdu)
	case OpLogoutReq:
		return s.handleLogout(pdu)
	case OpNOPOut:
		return s.handleNOPOut(pdu)
	default:
		return fmt.Errorf("unsupported opcode in FFP: %s", OpcodeName(pdu.Opcode()))
	}
}

// handleTextReq services SendTargets discovery (RFC 7143 §12.3).
// Other text keys produce an empty Text-Response. Discovery
// sessions are the typical caller; Normal sessions are also
// allowed to issue Text Requests but T2's response set is the
// same.
func (s *Session) handleTextReq(req *PDU) error {
	var targets []DiscoveryTarget
	if s.lister != nil {
		targets = s.lister.ListTargets()
	}
	// Text-Response advances StatSN like a SCSI-Response would.
	return s.sendWithStatSN(HandleTextRequest(req, targets))
}

// handleSCSICmd processes a SCSI-Cmd PDU.
//
//   - WRITE (FlagW): dataOut may arrive in two places:
//     1. Immediate data in the SCSI-Cmd's data segment (when
//     ImmediateData=Yes was negotiated).
//     2. Remaining bytes solicited via R2T + Data-Out PDUs
//     (T2 ckpt 10 port — enables iscsiadm writes larger
//     than FirstBurstLength).
//     EDTL is validated against the CDB's transfer length BEFORE
//     any allocation / R2T is issued — otherwise a hostile
//     initiator could inflate EDTL vs. CDB and force
//     make([]byte, edtl) + solicited Data-Out collection before
//     the SCSI layer's own bounds check runs (architect review
//     2026-04-21 ckpt 10 Medium finding).
//
//   - READ (FlagR) / metadata: response data rides in ONE
//     Data-In PDU with the S-bit set. T2 ckpt 10 does NOT split
//     reads across multiple Data-In PDUs (MaxRecvDataSegmentLength
//     currently bounds the whole read at 256 KiB; larger reads
//     exceed T2 contract-smoke payloads). Multi-Data-In splitting
//     lands if an OS initiator needs it.
func (s *Session) handleSCSICmd(ctx context.Context, req *PDU) error {
	cdb := req.CDB()
	edtl := req.ExpectedDataTransferLength()
	isWrite := req.OpSpecific1()&FlagW != 0

	// The target has LUN 0 only. REPORT LUNS is answered on any LUN.
	if req.LUN() != 0 && cdb[0] != ScsiReportLuns {
		result := absentLUN(cdb)
		if len(result.Data) > 0 {
			return s.sendDataInWithStatus(req, result)
		}
		return s.sendSCSIResponse(req, result)
	}

	var dataOut []byte
	if isWrite && edtl > 0 {
		// Pre-flight EDTL vs CDB consistency check. For writes
		// we recognize (WRITE(10)), compute the authoritative
		// expected bytes and reject mismatches at CHECK CONDITION
		// BEFORE allocating edtl bytes or issuing R2T. Writes
		// using an opcode we don't recognize here fall through
		// to the handler (which rejects Invalid Opcode).
		if expected, ok := cdbExpectedWriteBytes(cdb, s.handler.BlockSize()); ok {
			if uint64(edtl) != expected {
				return s.sendSCSIResponse(req, illegalRequest(
					ASCInvalidFieldInCDB, 0x00,
					"EDTL does not match CDB transfer length"))
			}
		}
		if result, ok := s.validateWriteTransferLimits(req, edtl); !ok {
			return s.sendSCSIResponse(req, result)
		}
		collected, err := s.collectWriteData(req, edtl)
		if err != nil {
			return err
		}
		dataOut = collected
	} else {
		// Metadata or read: dataOut is just the inline segment
		// (typically empty).
		dataOut = req.DataSegment
	}

	if runsBesideOthers(req) {
		bytes := s.commandBytes(cdb, dataOut)
		if s.alone(cdb, bytes) {
			return s.runCommand(ctx, req, cdb, dataOut)
		}
		s.running.begin(bytes)
		go func() {
			defer s.running.end(bytes)
			if err := s.runCommand(ctx, req, cdb, dataOut); err != nil {
				s.fail(err)
			}
		}()
		return nil
	}
	s.running.wait()
	return s.runCommand(ctx, req, cdb, dataOut)
}

// runCommand runs one command and sends its answer. An error ends the session.
func (s *Session) runCommand(ctx context.Context, req *PDU, cdb [16]byte, dataOut []byte) error {
	result := s.handler.HandleCommand(ctx, cdb, dataOut)

	if len(result.Data) > 0 {
		return s.sendDataInWithStatus(req, result)
	}
	return s.sendSCSIResponse(req, result)
}

// cdbExpectedWriteBytes computes the data-transfer size in bytes
// a WRITE CDB advertises. For opcodes we don't handle as writes
// (or don't recognize yet), returns (_, false) so the caller
// falls through to the SCSI handler's own per-opcode validation.
//
// Kept as a narrow lookup rather than reaching into scsi.go
// because handleSCSICmd doesn't need to build a SCSIResult — it
// just needs to bound the pre-allocation. Expand as new write
// opcodes are added to scsi.go.
func cdbExpectedWriteBytes(cdb [16]byte, blockSize uint32) (uint64, bool) {
	switch cdb[0] {
	case ScsiWrite10:
		transferLen := uint32(cdb[7])<<8 | uint32(cdb[8])
		return uint64(transferLen) * uint64(blockSize), true
	case ScsiWrite16:
		// 32-bit transferLen in CDB bytes 10-13 (Batch 10.5).
		transferLen := uint32(cdb[10])<<24 | uint32(cdb[11])<<16 |
			uint32(cdb[12])<<8 | uint32(cdb[13])
		return uint64(transferLen) * uint64(blockSize), true
	}
	return 0, false
}

func (s *Session) validateWriteTransferLimits(req *PDU, edtl uint32) (SCSIResult, bool) {
	if uint64(edtl) > uint64(MaxDataSegmentLength) {
		return illegalRequest(
			ASCInvalidFieldInCDB, 0x00,
			"EDTL exceeds target write buffer limit"), false
	}
	if firstBurst := s.negResult.FirstBurstLength; firstBurst > 0 &&
		uint64(len(req.DataSegment)) > uint64(firstBurst) {
		return illegalRequest(
			ASCInvalidFieldInCDB, 0x00,
			"immediate data exceeds negotiated FirstBurstLength"), false
	}
	return SCSIResult{Status: StatusGood}, true
}

// collectWriteData assembles the write payload from immediate
// data (carried in the SCSI-Cmd) + any Data-Out PDUs solicited
// via R2T. Returns the full edtl-sized buffer on success.
//
// Large writes are collected as one or more R2T data sequences.
// Each R2T's DesiredDataLength is capped by the negotiated
// MaxBurstLength; the total WRITE EDTL may be larger.
func (s *Session) collectWriteData(req *PDU, edtl uint32) ([]byte, error) {
	collector := newDataOutCollector(edtl)
	if len(req.DataSegment) > 0 {
		if err := collector.addImmediate(req.DataSegment); err != nil {
			return nil, err
		}
	}
	if collector.done() {
		return collector.data(), nil
	}

	maxBurst := uint32(s.negResult.MaxBurstLength)
	if maxBurst == 0 {
		maxBurst = edtl
	}

	var r2tsn uint32
	for !collector.done() {
		received := collector.receivedBytes()
		remaining := collector.remaining()
		desired := remaining
		if desired > maxBurst {
			desired = maxBurst
		}
		burstEnd := received + desired
		ttt := uint32(1) + r2tsn

		r2t := &PDU{}
		r2t.SetOpcode(OpR2T)
		r2t.SetOpSpecific1(FlagF)
		r2t.SetLUN(req.LUN())
		r2t.SetInitiatorTaskTag(req.InitiatorTaskTag())
		r2t.SetTargetTransferTag(ttt)
		r2t.SetR2TSN(r2tsn)
		r2t.SetBufferOffset(received)
		r2t.SetDesiredDataLength(desired)
		if err := s.send(func() error {
			// StatSN on R2T is a snapshot of the current StatSN (no
			// increment — R2T doesn't carry status).
			r2t.SetStatSN(s.statSN)
			s.setCmdWindow(r2t)
			return WritePDU(s.conn, r2t)
		}); err != nil {
			return nil, fmt.Errorf("send R2T: %w", err)
		}

		if s.dataOutTimeout > 0 {
			if err := s.conn.SetReadDeadline(time.Now().Add(s.dataOutTimeout)); err != nil {
				return nil, fmt.Errorf("set Data-Out deadline: %w", err)
			}
		}

		collector.beginR2T()
		for collector.receivedBytes() < burstEnd {
			pdu, err := ReadPDU(s.in)
			if err != nil {
				return nil, fmt.Errorf("read Data-Out: %w", err)
			}
			if pdu.Opcode() != OpSCSIDataOut {
				if len(s.pending) >= maxPendingQueue {
					return nil, fmt.Errorf("pending queue overflow (%d PDUs)", maxPendingQueue)
				}
				s.pending = append(s.pending, pdu)
				continue
			}
			if err := collector.addDataOut(pdu, ttt, burstEnd); err != nil {
				return nil, err
			}
		}
		if s.dataOutTimeout > 0 {
			if err := s.conn.SetReadDeadline(time.Time{}); err != nil {
				return nil, fmt.Errorf("clear Data-Out deadline: %w", err)
			}
		}
		r2tsn++
	}
	return collector.data(), nil
}

func (s *Session) sendDataInWithStatus(req *PDU, r SCSIResult) error {
	// Nothing may be transferred: the status and residual go in a response.
	if req.ExpectedDataTransferLength() == 0 {
		return s.sendSCSIResponse(req, r)
	}
	writer := newDataInWriter(s.negResult.MaxRecvDataSegLen)
	pdus := writer.build(req, r)
	return s.send(func() error {
		s.commandEnds(req)
		for _, p := range pdus {
			if p.OpSpecific1()&FlagS != 0 {
				// StatSN advances only on the Data-In PDU carrying status.
				s.statSN++
				p.SetStatSN(s.statSN)
			}
			s.setCmdWindow(p)
			if err := WritePDU(s.conn, p); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Session) sendSCSIResponse(req *PDU, r SCSIResult) error {
	p := &PDU{}
	p.SetOpcode(OpSCSIResp)
	// Byte 1 bit 7 (F) must be set on SCSI-Response.
	p.BHS[1] = FlagF
	p.SetSCSIResponse(ISCSIRespCompleted)
	p.SetSCSIStatusByte(r.Status)
	// A write has taken all it expected. For any other command, report how
	// the data it had differs from what the initiator expected.
	if r.Status == StatusGood && req.OpSpecific1()&FlagW == 0 {
		setResidualFlags(p, req.ExpectedDataTransferLength(), len(r.Data))
	}
	p.SetLUN(req.LUN())
	p.SetInitiatorTaskTag(req.InitiatorTaskTag())
	// iSCSI SCSI Response data segment carries a two-byte
	// SenseLength followed by fixed-format sense data (RFC 7143
	// §10.4.7). REQUEST SENSE still returns raw SPC sense bytes;
	// only the iSCSI response wrapper gets this prefix.
	if r.Status == StatusCheckCondition {
		p.DataSegment = buildSCSIResponseSenseSegment(r.SenseKey, r.ASC, r.ASCQ)
	}
	return s.send(func() error {
		s.commandEnds(req)
		return s.writeWithStatSN(p)
	})
}

func buildSCSIResponseSenseSegment(key, asc, ascq uint8) []byte {
	sense := buildSenseData(key, asc, ascq)
	out := make([]byte, 2+len(sense))
	out[0] = byte(len(sense) >> 8)
	out[1] = byte(len(sense))
	copy(out[2:], sense)
	return out
}

func (s *Session) handleLogout(req *PDU) error {
	// Every command sent before the logout gets its status.
	s.running.wait()
	resp := &PDU{}
	resp.SetOpcode(OpLogoutResp)
	resp.BHS[1] = FlagF
	resp.SetInitiatorTaskTag(req.InitiatorTaskTag())
	// Response code 0 = "connection/session closed successfully".
	if err := s.sendWithStatSN(resp); err != nil {
		return err
	}
	s.state = SessionClosed
	return nil
}

// handleNOPOut answers a ping. The reader normally gets to it at once, whatever
// commands still run: an initiator without an answer in time gives the
// connection up. A ping waits in four cases:
//   - the reader waits for the commands that run: a task management request, a
//     logout, or a command that asks for an order, which the reader also runs;
//   - the reader waits for room, because the commands would hold more than
//     maxRunningBytes of data;
//   - the reader collects the data of a write (R2T), and takes the ping after it;
//   - the reader runs a short read itself (alone), and the ping was sent after it.
func (s *Session) handleNOPOut(req *PDU) error {
	// A NOP-Out without a task tag asks for no answer (RFC 7143 11.18.1).
	if req.InitiatorTaskTag() == 0xFFFFFFFF {
		return nil
	}
	// Echo back as NOP-In, preserving the initiator's ITT.
	resp := &PDU{}
	resp.SetOpcode(OpNOPIn)
	resp.BHS[1] = FlagF
	resp.SetLUN(req.LUN())
	resp.SetInitiatorTaskTag(req.InitiatorTaskTag())
	// Target Transfer Tag = 0xFFFFFFFF for unsolicited NOP-In.
	resp.SetTargetTransferTag(0xFFFFFFFF)
	// The ping data comes back, cut at what the initiator receives (11.19).
	resp.DataSegment = req.DataSegment
	if limit := s.negResult.MaxRecvDataSegLen; limit > 0 && len(resp.DataSegment) > limit {
		resp.DataSegment = resp.DataSegment[:limit]
	}
	return s.sendWithStatSN(resp)
}

func (s *Session) close() {
	if s.closed.CompareAndSwap(false, true) {
		// BUG-005 fix (2026-04-22): do NOT close the Backend here.
		// The Provider owns Backend lifecycle (DurableProvider
		// caches one Backend per volumeID across sessions). The
		// session's reference is a borrowed handle; session end
		// should release the TCP conn + session-local state
		// only. See sw-block/design/bugs/005_backend_close_cross_session.md.
		_ = s.conn.Close()
		s.state = SessionClosed
	}
}
