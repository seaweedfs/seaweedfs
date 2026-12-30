package nvme

// NVMe/TCP session — faithful V2 port of the RX/TX split pattern.
// Reverts the pragmatic per-CID pendingWrites evolution from the
// initial BUG-001 fix (commit eae028a); see BUG-001 §13 for why
// that evolution broke kernel compatibility on m01.
//
// ## What V2 does (port verbatim, with V3 module-path adaptation)
//
// Phase 1 (synchronous): ICReq / ICResp.
//
// Phase 2 (RX/TX split):
//   - rxLoop goroutine — sole reader of s.r after IC. Per iteration:
//       * drain pendingCapsules (Cmds buffered during a prior R2T
//         data collection window) BEFORE reading next wire PDU
//       * read next CommonHeader
//       * CapsuleCmd → parseCapsule + dispatchFromRx
//       * H2CData (outside a collection window) → protocol error
//       * other → protocol error
//   - dispatchFromRx routes by QID:
//       * Fabric / Admin (qid=0): synchronous, handler enqueues
//         response via respCh
//       * IO Write (qid>0, no inline data): collectR2TData inline
//         in rxLoop — enqueues R2T, waits r2tDone, then
//         recvH2CData collects all H2CData for this cmd. If
//         interleaved CapsuleCmds arrive during recvH2CData,
//         bufferInterleaved stashes them in pendingCapsules; rxLoop
//         drains them on its next iteration.
//       * IO Read / Flush / other: handler goroutine, enqueue
//         response via respCh.
//   - txLoop goroutine — sole writer of s.w after IC. Drains
//     respCh, writes CapsuleResp / C2HData / R2T PDUs.
//
// Invariant this preserves and why it matters:
//   AT MOST ONE R2T IS OUTSTANDING AT A TIME on a given session.
//   collectR2TData blocks rxLoop until the current Write's data
//   has been fully received. pipelined Cmds that arrive mid-collect
//   go into pendingCapsules and are processed in order after
//   collectR2TData returns. Linux NVMe-TCP kernel driver (and the
//   NVMe-TCP spec req_state machine) is built around this model:
//   kernel sends H2CData for cmd-N in response to R2T-N and
//   doesn't pre-emit R2T-(N+1) until cmd-N's data is done.
//
// The initial BUG-001 fix (eae028a) deviated from this by spawning
// a handler goroutine per Write and emitting all R2Ts async. That
// passed a Go-client conformance test QA wrote that expected all
// R2Ts before any H2CData, but the real Linux kernel state machine
// does NOT pipeline data across R2Ts — it saw two R2Ts for what it
// tracked as overlapping requests and errored with "r2t len X
// exceeded data len X (Y sent)". See BUG-001 §13 post-mortem.
//
// ## BUG-002 (fcDisconnect) + BUG-004 (SQHD wrap)
//
// These orthogonal fixes are retained — they don't interact with
// the concurrency model:
//   - handleDisconnect: enqueues success CapsuleResp, returns
//     errDisconnect sentinel; serve() maps it to nil.
//   - Connect parses CDW11 low-16 (SQSIZE zero-based +1) + bit 18
//     (CATTR flow-ctrl-off). advanceSQHD wraps at queueSize;
//     writeResponse reports 0xFFFF when flowCtlOff.

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/frontend"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// errDisconnect is a sentinel returned by handleDisconnect (BUG-002)
// so serve() can exit gracefully after enqueueing the success
// response.
var errDisconnect = errors.New("disconnect")

// Request represents an in-flight NVMe command being processed.
type Request struct {
	capsule         CapsuleCommand
	payload         []byte // inline/R2T-collected data for Write
	resp            CapsuleResponse
	c2hData         []byte    // non-nil for Read/Identify responses
	receivedAt      time.Time // capsule arrival, including queued/R2T time
	dispatchReadyAt time.Time
}

// response represents a pending response to be written by txLoop.
// Either a standard CapsuleResp (with optional c2hData) or an R2T
// PDU. r2tDone is closed by txLoop after R2T is flushed to wire
// so collectR2TData (in rxLoop) can proceed to recv H2CData.
type response struct {
	resp    CapsuleResponse
	c2hData []byte

	r2t     *R2THeader
	r2tDone chan struct{}

	writeCompletion bool
	queuedAt        time.Time
}

// Session carries per-connection NVMe/TCP state.
type Session struct {
	conn    net.Conn
	wire    sessionTransport
	handler *IOHandler
	logger  Logger

	target *Target

	expectedSubNQN string

	connected atomic.Bool

	qid        uint16
	qidSet     bool
	ctrl       *adminController
	login      *openLogin // set until its host has logged in, if it must; rxLoop only
	queueSize  uint16     // BUG-004
	flowCtlOff bool       // BUG-004

	// BUG-004: SQHD tracked atomically; rxLoop advances on parse,
	// txLoop reads at response-stamp time.
	sqhd atomic.Uint32

	respCh chan *response
	done   chan struct{}
	cmdWg  sync.WaitGroup

	// pendingCapsules holds CapsuleCmds that arrived during a
	// prior R2T data collection window. rxLoop-local; no mutex.
	pendingCapsules []*Request

	// outstanding counts the commands received and not answered yet, those in
	// pendingCapsules included.
	outstanding atomic.Int32

	closed atomic.Bool
}

// Logger is a tiny indirection for log injection.
type Logger interface {
	Printf(format string, args ...interface{})
}

func newSession(conn net.Conn, h *IOHandler, target *Target, expectedSubNQN string, lg Logger) *Session {
	return &Session{
		conn:           conn,
		wire:           newTCPPDUTransport(conn),
		handler:        h,
		target:         target,
		expectedSubNQN: expectedSubNQN,
		logger:         lg,
	}
}

func (s *Session) serve(ctx context.Context) error {
	defer s.close()
	ctx, cancelCommands := context.WithCancel(ctx)
	defer cancelCommands()

	if err := s.handleICReq(); err != nil {
		return fmt.Errorf("ICReq: %w", err)
	}

	s.respCh = make(chan *response, 128)
	s.done = make(chan struct{})

	txErrCh := make(chan error, 1)
	go func() {
		txErrCh <- s.txLoop()
	}()

	rxErr := s.rxLoop(ctx)
	if rxErr != nil && !errors.Is(rxErr, errDisconnect) {
		// The connection cannot be used any more. Commands may still wait for
		// the socket, and a host that does not read would keep them there.
		_ = s.conn.Close()
	}
	if s.qid == 0 && s.ctrl != nil && s.target != nil {
		var answering *Session
		if errors.Is(rxErr, errDisconnect) {
			answering = s
		}
		s.target.endLogin(s.ctrl, answering) // no I/O queue outlives its admin queue
	}

	// The old transport is gone. Unacknowledged commands held by pre-copy
	// must stop waiting before we join them; they cannot complete this path.
	cancelCommands()
	s.cmdWg.Wait()
	close(s.done)
	txErr := <-txErrCh

	if errors.Is(rxErr, errDisconnect) {
		rxErr = nil
	}
	if rxErr != nil {
		return rxErr
	}
	return txErr
}

// ---------- Phase 1: IC handshake ----------

func (s *Session) handleICReq() error {
	ch, err := s.wire.Dequeue()
	if err != nil {
		return err
	}
	if ch.Type != pduICReq {
		return fmt.Errorf("expected ICReq (0x%x) got 0x%x", pduICReq, ch.Type)
	}
	var req ICRequest
	if err := s.wire.Receive(&req); err != nil {
		return err
	}
	resp := ICResponse{
		PDUFormatVersion: req.PDUFormatVersion,
		PDUDataAlignment: 0,
		PDUDataDigest:    0,
		MaxH2CDataLength: s.maxH2CDataLength(),
	}
	return s.wire.SendHeaderOnly(pduICResp, &resp, icBodySize)
}

func (s *Session) maxH2CDataLength() uint32 {
	if s == nil || s.target == nil {
		return DefaultMaxH2CDataLength
	}
	return normalizeMaxH2CDataLength(s.target.cfg.MaxH2CDataLength)
}

// maxInCapsuleData is the limit of the queue: fixed for admin and fabrics
// commands, and what Identify reports as IOCCSZ for I/O commands.
func (s *Session) maxInCapsuleData() uint32 {
	if s.qid == 0 {
		return adminInCapsuleDataSize
	}
	return s.maxH2CDataLength()
}

// ---------- Phase 2: rxLoop ----------

func (s *Session) rxLoop(ctx context.Context) error {
	for {
		if s.closed.Load() {
			return nil
		}
		// Drain capsules buffered during a prior R2T data
		// collection window before reading the next wire PDU.
		// This is the V2 pipelining invariant: cmds pipelined
		// by kernel during our H2CData collection get processed
		// here in order.
		for len(s.pendingCapsules) > 0 {
			req := s.pendingCapsules[0]
			s.pendingCapsules = s.pendingCapsules[1:]
			if err := s.dispatchFromRx(ctx, req); err != nil {
				return err
			}
		}

		ch, err := s.wire.Dequeue()
		if err != nil {
			if err == io.EOF || s.closed.Load() {
				return nil
			}
			return fmt.Errorf("read header: %w", err)
		}
		switch ch.Type {
		case pduCapsuleCmd:
			req, err := s.receiveCommand()
			if err != nil {
				return fmt.Errorf("capsule: %w", err)
			}
			if err := s.dispatchFromRx(ctx, req); err != nil {
				return err
			}
		case pduH2CData:
			return fmt.Errorf("unexpected H2CData PDU outside R2T flow")
		default:
			return fmt.Errorf("unsupported PDU type 0x%x", ch.Type)
		}
	}
}

// maxOutstandingCommands is twice the queue size that the target reports (MQES
// and MAXCMD), as in the Linux target. A host may send a command as soon as it
// has an answer, which can be before writeResponse has counted that answer.
const maxOutstandingCommands = 128

// receiveCommand reads a capsule. It is an error that ends the connection if the
// host has more commands outstanding than its queue can hold: each keeps memory.
func (s *Session) receiveCommand() (*Request, error) {
	if s.outstanding.Add(1) > maxOutstandingCommands {
		return nil, fmt.Errorf("the host has more than %d commands outstanding", maxOutstandingCommands)
	}
	return s.parseCapsule()
}

func (s *Session) parseCapsule() (*Request, error) {
	start := time.Now()
	var capsule CapsuleCommand
	if err := s.wire.Receive(&capsule); err != nil {
		return nil, err
	}
	var payload []byte
	if n := s.wire.Length(); n > 0 {
		if limit := s.maxInCapsuleData(); n > limit {
			return nil, fmt.Errorf("%w: %d bytes of in-capsule data exceed the limit of %d", ErrInCapsuleData, n, limit)
		}
		payload = make([]byte, n)
		if err := s.wire.ReceiveData(payload); err != nil {
			return nil, err
		}
	}
	req := &Request{capsule: capsule, payload: payload, receivedAt: start}
	req.resp.CID = capsule.CID
	if s.qid > 0 && capsule.OpCode == ioWrite {
		s.recordWriteCapsuleReceiveParse(time.Since(start))
	}
	return req, nil
}

// advanceSQHD (BUG-004) wraps SQHD at queueSize.
func (s *Session) advanceSQHD() {
	cur := uint16(s.sqhd.Load())
	nxt := cur + 1
	if s.queueSize > 0 && nxt >= s.queueSize {
		nxt = 0
	}
	s.sqhd.Store(uint32(nxt))
}

// dispatchFromRx routes a parsed capsule.
//   - Fabric: synchronous.
//   - Admin (qid=0): synchronous.
//   - IO Write: collectR2TData inline in rxLoop (populates
//     pendingCapsules via bufferInterleaved if kernel pipelines),
//     THEN spawn handler goroutine for backend.Write.
//   - IO Read/Flush/other: handler goroutine.
func (s *Session) dispatchFromRx(ctx context.Context, req *Request) error {
	if s.login != nil {
		return s.dispatchBeforeLogin(ctx, req)
	}
	cmd := &req.capsule
	if cmd.OpCode == adminFabric {
		return s.handleFabric(ctx, req)
	}
	if !s.connected.Load() {
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidOpcode, true)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}

	s.advanceSQHD()

	if s.qid == 0 {
		return s.adminDispatch(ctx, req)
	}

	if cmd.OpCode == ioRead || cmd.OpCode == ioWrite {
		// Above the MDTS that Identify reports: refused before a buffer of the
		// size of the transfer is made, or its data requested.
		if uint64(cmd.LbaLength())*uint64(s.handler.BlockSize()) > uint64(s.maxH2CDataLength()) {
			req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
			s.enqueueResponse(&response{resp: req.resp})
			return nil
		}
	}

	// IO queue. For Write without inline data, collect R2T data
	// inline FIRST (this is where pendingCapsules gets populated
	// via bufferInterleaved during recvH2CData), THEN dispatch.
	if cmd.OpCode == ioWrite {
		totalBytes := req.capsule.LbaLength() * s.handler.BlockSize()
		if len(req.payload) == 0 {
			s.recordR2TWrite(totalBytes)
			if err := s.collectR2TData(req, totalBytes); err != nil {
				return err
			}
		} else {
			s.recordInlineWrite(uint32(len(req.payload)))
		}
		req.dispatchReadyAt = time.Now()
	}
	if cmd.OpCode == ioDatasetManagement && s.handler.discardUnit() != 0 {
		// The host may send a longer buffer than the ranges need (Linux always
		// sends 4 KiB); the SGL has its length.
		need, sent := (cmd.D10&0xFF+1)*discardRangeSize, uint32(len(req.payload))
		if sent == 0 {
			sent = binary.LittleEndian.Uint32(cmd.DPTR[8:])
		}
		if sent < need || sent > maxDiscardRanges*discardRangeSize {
			req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
			s.enqueueResponse(&response{resp: req.resp})
			return nil
		}
		if len(req.payload) == 0 {
			if err := s.collectR2TData(req, sent); err != nil {
				return err
			}
			if uint32(len(req.payload)) < need {
				return nil // the session ended
			}
		}
		req.payload = req.payload[:need]
	}

	s.cmdWg.Add(1)
	go func() {
		defer s.cmdWg.Done()
		s.dispatchIO(ctx, req)
	}()
	return nil
}

// collectR2TData (called from rxLoop only) enqueues R2T via
// respCh, waits for txLoop to flush it (r2tDone), then drives
// recvH2CData to collect all H2CData bytes for this Write. This
// blocks rxLoop; pipelined Cmds arriving during this window are
// absorbed into pendingCapsules by bufferInterleaved.
func (s *Session) collectR2TData(req *Request, totalBytes uint32) error {
	start := time.Now()

	r2tDone := make(chan struct{})
	select {
	case s.respCh <- &response{
		r2t: &R2THeader{
			CCCID: req.capsule.CID,
			TAG:   1,
			DATAO: 0,
			DATAL: totalBytes,
		},
		r2tDone: r2tDone,
	}:
	case <-s.done:
		return nil
	}

	select {
	case <-r2tDone:
	case <-s.done:
		return nil
	}

	data, err := s.recvH2CData(totalBytes)
	if err != nil {
		return err
	}
	req.payload = data
	s.recordR2TDataCollection(time.Since(start))
	return nil
}

// recvH2CData reads H2CData PDU(s) off the wire until totalBytes
// have been collected. Called from rxLoop via collectR2TData.
// If a CapsuleCmd PDU arrives during this window (kernel
// pipelined the next cmd on this queue), bufferInterleaved reads
// it fully and appends to pendingCapsules; rxLoop drains them on
// its next iteration.
func (s *Session) recvH2CData(totalBytes uint32) ([]byte, error) {
	buf := make([]byte, totalBytes)
	received := uint32(0)
	for received < totalBytes {
		ch, err := s.wire.Dequeue()
		if err != nil {
			return nil, fmt.Errorf("recvH2CData: read header: %w", err)
		}
		if ch.Type == pduCapsuleCmd {
			if err := s.bufferInterleaved(); err != nil {
				return nil, fmt.Errorf("recvH2CData: buffer interleaved capsule: %w", err)
			}
			continue
		}
		if ch.Type != pduH2CData {
			return nil, fmt.Errorf("recvH2CData: expected H2CData (0x6), got 0x%x", ch.Type)
		}
		var h2c H2CDataHeader
		if err := s.wire.Receive(&h2c); err != nil {
			return nil, fmt.Errorf("recvH2CData: receive header: %w", err)
		}
		dataLen := s.wire.Length()
		if dataLen == 0 {
			return nil, fmt.Errorf("recvH2CData: H2CData PDU has no payload")
		}
		end := uint64(h2c.DATAO) + uint64(dataLen)
		if end > uint64(totalBytes) {
			return nil, fmt.Errorf("recvH2CData: data exceeds expected size (%d+%d > %d)",
				h2c.DATAO, dataLen, totalBytes)
		}
		if err := s.wire.ReceiveData(buf[uint64(h2c.DATAO):end]); err != nil {
			return nil, fmt.Errorf("recvH2CData: receive data: %w", err)
		}
		s.recordH2CData(dataLen)
		received += dataLen
	}
	return buf, nil
}

// bufferInterleaved reads a complete CapsuleCmd PDU that arrived
// during H2CData collection, appends it to pendingCapsules for
// rxLoop to dispatch after collectR2TData returns.
func (s *Session) bufferInterleaved() error {
	req, err := s.receiveCommand()
	if err != nil {
		return err
	}
	s.pendingCapsules = append(s.pendingCapsules, req)
	return nil
}

// adminDispatch handles admin-queue opcodes synchronously.
func (s *Session) adminDispatch(ctx context.Context, req *Request) error {
	cmd := &req.capsule
	switch cmd.OpCode {
	case adminGetLogPage:
		return s.handleGetLogPage(req)
	case adminIdentify:
		return s.handleAdminIdentify(req)
	case adminSetFeatures:
		return s.handleSetFeatures(req)
	case adminGetFeatures:
		return s.handleGetFeatures(req)
	case adminKeepAlive:
		return s.handleKeepAlive(req)
	case adminAsyncEvent:
		return s.handleAsyncEventRequest(req)
	default:
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidOpcode, true)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}
}

// dispatchIO handles IO-queue opcodes (goroutine). Write's data
// has already been collected by collectR2TData in rxLoop.
func (s *Session) dispatchIO(ctx context.Context, req *Request) {
	cmd := &req.capsule
	switch cmd.OpCode {
	case ioRead:
		s.handleRead(ctx, req)
	case ioWrite:
		s.handleWrite(ctx, req)
	case ioDatasetManagement:
		s.handleDiscard(ctx, req)
	case ioFlush:
		s.recordFlushCommand()
		acked, _ := s.ctrl.unsyncedWrites()
		// T3b wire: dispatch to IOHandler.Handle which calls
		// Backend.Sync(ctx) — error propagates to CapsuleResp
		// status instead of silent Success.
		res := s.handler.Handle(ctx, IOCommand{
			Opcode: req.capsule.OpCode,
			NSID:   req.capsule.NSID,
		})
		if res.AsError() == nil {
			s.ctrl.noteSynced(acked)
		} else {
			// CQEs carry status, not the backend's diagnostic. Keep the reason
			// at the real session boundary so host fsync EIO can be attributed.
			if s.logger != nil {
				s.logger.Printf("nvme: Flush failed qid=%d nsid=%d sct=%#x sc=%#x reason=%s", s.qid, req.capsule.NSID, res.SCT, res.SC, res.Reason)
			}
			req.resp.Status = s.completionStatus(res)
		}
		s.enqueueResponse(&response{resp: req.resp})
	default:
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidOpcode, true)
		s.enqueueResponse(&response{resp: req.resp})
	}
}

// ---------- Phase 2: txLoop ----------

func (s *Session) txLoop() error {
	var firstErr error
	for {
		select {
		case resp := <-s.respCh:
			if firstErr != nil {
				completeWaiters(resp)
				continue
			}
			if err := s.writeResponse(resp); err != nil {
				firstErr = err
				s.conn.Close()
			}
		case <-s.done:
			for {
				select {
				case resp := <-s.respCh:
					if firstErr == nil {
						if err := s.writeResponse(resp); err != nil {
							firstErr = err
						}
					} else {
						completeWaiters(resp)
					}
				default:
					return firstErr
				}
			}
		}
	}
}

// completeWaiters unblocks r2tDone on a discarded response.
func completeWaiters(resp *response) {
	if resp.r2tDone != nil {
		close(resp.r2tDone)
	}
}

// errFaultNotKnown ends a connection without an answer. It must not say why.
var errFaultNotKnown = errors.New("nvme: the volume is closing")

// faultGate is asked by the I/O queues only: an admin command reads and writes
// nothing of the volume.
func (s *Session) faultGate() *frontend.FaultGate {
	if s.qid == 0 || s.target == nil {
		return nil
	}
	return s.target.cfg.FaultGate
}

func (s *Session) writeResponse(resp *response) error {
	if resp.r2t != nil {
		err := s.wire.SendHeaderOnly(pduR2T, resp.r2t, r2tHdrSize)
		if resp.r2tDone != nil {
			close(resp.r2tDone)
		}
		return err
	}
	defer s.outstanding.Add(-1)

	// Before the first byte, a read's data too: what the store said before a disk
	// fault may be from the kernel's memory alone.
	if g := s.faultGate(); g != nil && !g.Give() {
		if !g.Wait() {
			return errFaultNotKnown
		}
		resp.c2hData = nil
		if resp.resp.Status == 0 {
			resp.resp.Status = MakeStatusField(SCTGeneric, SCInternalError, true)
		}
	}

	if s.flowCtlOff {
		resp.resp.SQHD = 0xFFFF
	} else {
		resp.resp.SQHD = uint16(s.sqhd.Load())
	}
	if resp.writeCompletion {
		s.recordWriteCompletionQueueWait(time.Since(resp.queuedAt))
	}

	if len(resp.c2hData) > 0 {
		s.recordC2HData(uint32(len(resp.c2hData)))
		hdr := C2HDataHeader{
			CCCID: resp.resp.CID,
			DATAO: 0,
			DATAL: uint32(len(resp.c2hData)),
		}
		if err := s.wire.SendWithData(pduC2HData, c2hFlagLast, &hdr, c2hDataHdrSize, resp.c2hData); err != nil {
			return err
		}
	}
	sendStart := time.Now()
	err := s.wire.SendHeaderOnly(pduCapsuleResp, &resp.resp, capsuleRespSize)
	if resp.writeCompletion {
		s.recordWriteCompletionSend(time.Since(sendStart))
	}
	return err
}

func (s *Session) enqueueResponse(resp *response) {
	select {
	case s.respCh <- resp:
	case <-s.done:
	}
}

// ---------- IO handlers (run in goroutines) ----------

func (s *Session) handleRead(ctx context.Context, req *Request) {
	arrival := req.receivedAt
	if arrival.IsZero() {
		arrival = req.dispatchReadyAt
	}
	ctx, cancel := frontend.WithReadBudget(ctx, arrival)
	defer cancel()
	s.recordReadCommand()
	res := s.handler.Handle(ctx, IOCommand{
		Opcode: req.capsule.OpCode,
		NSID:   req.capsule.NSID,
		SLBA:   req.capsule.Lba(),
		NLB:    req.capsule.LbaLength(),
	})
	if res.AsError() != nil {
		req.resp.Status = s.completionStatus(res)
		s.enqueueResponse(&response{resp: req.resp})
		return
	}
	s.enqueueResponse(&response{resp: req.resp, c2hData: res.Data})
}

func (s *Session) handleWrite(ctx context.Context, req *Request) {
	arrival := req.receivedAt
	if arrival.IsZero() {
		arrival = req.dispatchReadyAt
	}
	ctx, cancel := frontend.WithBackendWriteBudget(ctx, arrival, s.handler.backend)
	defer cancel()
	s.recordWriteCommand()
	s.recordWriteDispatchWait(time.Since(req.dispatchReadyAt))
	handlerStart := time.Now()
	res := s.handler.Handle(ctx, IOCommand{
		Opcode: req.capsule.OpCode,
		NSID:   req.capsule.NSID,
		SLBA:   req.capsule.Lba(),
		NLB:    req.capsule.LbaLength(),
		Data:   req.payload,
		FUA:    req.capsule.D12&(1<<30) != 0,
	})
	s.recordWriteHandler(time.Since(handlerStart))
	if res.AsError() != nil {
		if s.logger != nil && res.SCT == SCTGeneric && res.SC == SCNamespaceNotReady &&
			(s.target == nil || s.target.allowWriteFailureLog(time.Now())) {
			s.logger.Printf("nvme: Write failed qid=%d nsid=%d lba=%d blocks=%d sct=%#x sc=%#x elapsed=%s reason=%q", s.qid, req.capsule.NSID, req.capsule.Lba(), req.capsule.LbaLength(), res.SCT, res.SC, time.Since(arrival), res.Reason)
		}
		req.resp.Status = s.completionStatus(res)
	} else {
		s.ctrl.noteWrite()
	}
	s.enqueueResponse(&response{resp: req.resp, writeCompletion: true, queuedAt: time.Now()})
}

// handleDiscard serves Dataset Management with the Deallocate attribute. Without
// it the ranges are only hints about use: there is nothing to do for them.
func (s *Session) handleDiscard(ctx context.Context, req *Request) {
	const deallocate = 1 << 2
	ctx, cancel := frontend.WithBackendWriteBudget(ctx, req.receivedAt, s.handler.backend)
	defer cancel()
	cmd := IOCommand{Opcode: req.capsule.OpCode, NSID: req.capsule.NSID}
	if req.capsule.D11&deallocate != 0 {
		cmd.Data = req.payload
	}
	if res := s.handler.Handle(ctx, cmd); res.AsError() != nil {
		req.resp.Status = s.completionStatus(res)
	} else {
		s.ctrl.noteWrite()
	}
	s.enqueueResponse(&response{resp: req.resp})
}

// ---------- Fabric ----------

func (s *Session) handleFabric(ctx context.Context, req *Request) error {
	cmd := &req.capsule
	switch cmd.FCType {
	case fcPropertyGet:
		return s.handlePropertyGet(req)
	case fcPropertySet:
		return s.handlePropertySet(ctx, req)
	case fcDisconnect:
		return s.handleDisconnect(req) // BUG-002
	}
	if cmd.FCType != fcConnect {
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidOpcode, true)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}
	if s.qidSet {
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidOpcode, true)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}
	if len(req.payload) < connectDataSize {
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}
	c := connect{
		qid: uint16(cmd.D10 >> 16),
		// BUG-004: SQSIZE zero-based low-16; CATTR bit 2 at D11 bit 18.
		queueSize:  uint16(cmd.D11&0xFFFF) + 1,
		flowCtlOff: cmd.D11>>16&0x04 != 0,
		// BUG-003: KATO comes in CDW12 of the Connect. Typical Linux hosts do
		// not send Set Features 0x0F for it.
		kato: cmd.D12,
	}
	cd := &c.data
	cd.Unmarshal(req.payload[:connectDataSize])

	if s.expectedSubNQN != "" && cd.SubNQN != s.expectedSubNQN {
		if s.logger != nil {
			s.logger.Printf("nvme: Connect REJECTED (wrong subsys) %s wanted=%q got=%q qid=%d",
				s.target.hostText(cd), s.expectedSubNQN, cd.SubNQN, c.qid)
		}
		return s.refuseConnect(req, connectDataSubNQN)
	}
	if c.qid == 0 && cd.CNTLID != 0xFFFF && cd.CNTLID != 0x0000 {
		if s.logger != nil {
			s.logger.Printf("nvme: admin Connect with preset CNTLID=0x%04x rejected (must be 0xFFFF)",
				cd.CNTLID)
		}
		return s.refuseConnect(req, connectDataCNTLID)
	}
	if s.login != nil {
		return s.startLogin(req, c)
	}
	req.resp.Status, req.resp.DW0 = s.enter(ctx, &c)
	if s.ctrl != nil {
		s.advanceSQHD()
	}
	s.enqueueResponse(&response{resp: req.resp})
	return nil
}

// connect is what a Connect asks for.
type connect struct {
	data           ConnectData
	qid, queueSize uint16
	flowCtlOff     bool
	kato           uint32
}

// refuseConnect answers Connect Invalid Parameters for a field of the Connect data.
func (s *Session) refuseConnect(req *Request, dataOffset uint32) error {
	req.resp.Status, req.resp.DW0 = invalidConnectData(dataOffset)
	s.enqueueResponse(&response{resp: req.resp})
	return nil
}

// invalidConnectData is Connect Invalid Parameters. The result names the
// parameter: bit 16 set for a field of the Connect data, and the field's byte
// offset there, from which a Linux host prints its name.
func invalidConnectData(dataOffset uint32) (status uint16, result uint32) {
	return MakeStatusField(SCTCommandSpecific, SCConnectInvalidParameters, true), 1<<16 | dataOffset
}

// enter makes s a session of the target: it takes the place, for a Connect or
// for the proof of its login. It returns the status and the result for the
// Connect. s.ctrl is set only when s is in.
func (s *Session) enter(ctx context.Context, c *connect) (status uint16, result uint32) {
	cd := &c.data
	var ctrl *adminController
	var refused uint16
	var reason string
	switch {
	case c.qid != 0:
		reason = "not found"
		if s.target != nil {
			if hook := s.target.testBeforeEntry; hook != nil {
				hook(c.qid)
			}
			ctrl, refused, reason = s.target.enterIO(s, cd)
		}
	case s.target != nil:
		ctrl, refused = s.target.enterAdmin(ctx, s, cd)
	default:
		ctrl = &adminController{
			cntlID:   1,
			subNQN:   cd.SubNQN,
			hostNQN:  cd.HostNQN,
			volumeID: "v1",
		}
	}
	if ctrl == nil {
		return s.notEntered(c, refused, reason)
	}
	s.qid = c.qid
	s.qidSet = true
	s.ctrl = ctrl
	s.queueSize, s.flowCtlOff = c.queueSize, c.flowCtlOff
	if c.qid == 0 {
		// Store unit matches V2 (uint32 round-trip; QA constraint #2 keeps this
		// store-only, no timer).
		ctrl.setKATO(c.kato)
		if ana := s.handler.ANAProvider(); ana != nil {
			ctrl.tellANA(ana)
		}
	}
	s.connected.Store(true)
	if s.target != nil {
		if c.qid == 0 {
			s.target.stats.adminConnects.Add(1)
		} else {
			s.target.stats.ioConnects.Add(1)
		}
	}
	if s.logger != nil {
		if c.qid == 0 {
			s.logger.Printf("nvme: admin Connect accepted %s subsys=%q cntlid=%d qsize=%d kato=%d",
				s.target.hostText(cd), cd.SubNQN, ctrl.cntlID, c.queueSize, c.kato)
		} else {
			s.logger.Printf("nvme: IO Connect accepted %s subsys=%q cntlid=%d qid=%d qsize=%d",
				s.target.hostText(cd), cd.SubNQN, ctrl.cntlID, c.qid, c.queueSize)
		}
	}
	return 0, uint32(ctrl.cntlID)
}

// notEntered logs why a Connect gets no place and returns its answer. refused is
// 0 when a data queue names a controller that does not fit.
func (s *Session) notEntered(c *connect, refused uint16, reason string) (status uint16, result uint32) {
	if s.logger != nil {
		if c.qid == 0 {
			s.logger.Printf("nvme: admin Connect refused, status 0x%04x: %s", refused, s.target.hostText(&c.data))
		} else {
			s.logger.Printf("nvme: IO Connect qid=%d CNTLID=%d %s", c.qid, c.data.CNTLID, reason)
		}
	}
	if refused == 0 {
		return invalidConnectData(connectDataCNTLID)
	}
	return refused, 0
}

func (s *Session) recordReadCommand() {
	if s.target != nil {
		s.target.stats.readCommands.Add(1)
	}
}

func (s *Session) recordWriteCommand() {
	if s.target != nil {
		s.target.stats.writeCommands.Add(1)
	}
}

func (s *Session) recordFlushCommand() {
	if s.target != nil {
		s.target.stats.flushCommands.Add(1)
	}
}

func (s *Session) recordInlineWrite(bytes uint32) {
	if s.target != nil {
		s.target.stats.inlineWriteCommands.Add(1)
		s.target.stats.inlineWriteBytes.Add(uint64(bytes))
	}
}

func (s *Session) recordR2TWrite(bytes uint32) {
	if s.target != nil {
		s.target.stats.r2tWriteCommands.Add(1)
		s.target.stats.r2tWriteBytes.Add(uint64(bytes))
	}
}

func (s *Session) recordH2CData(bytes uint32) {
	if s.target != nil {
		s.target.stats.h2cDataPDUs.Add(1)
		s.target.stats.h2cDataBytes.Add(uint64(bytes))
	}
}

func (s *Session) recordC2HData(bytes uint32) {
	if s.target != nil {
		s.target.stats.c2hDataPDUs.Add(1)
		s.target.stats.c2hDataBytes.Add(uint64(bytes))
	}
}

func (s *Session) recordWriteCapsuleReceiveParse(d time.Duration) {
	if s.target != nil {
		s.target.stats.writeCapsuleReceiveParseOps.Add(1)
		s.target.stats.writeCapsuleReceiveParseNanos.Add(statsDurationNanos(d))
	}
}

func (s *Session) recordR2TDataCollection(d time.Duration) {
	if s.target != nil {
		s.target.stats.r2tDataCollectionOps.Add(1)
		s.target.stats.r2tDataCollectionNanos.Add(statsDurationNanos(d))
	}
}

func (s *Session) recordWriteDispatchWait(d time.Duration) {
	if s.target != nil {
		s.target.stats.writeDispatchWaitOps.Add(1)
		s.target.stats.writeDispatchWaitNanos.Add(statsDurationNanos(d))
	}
}

func (s *Session) recordWriteHandler(d time.Duration) {
	if s.target != nil {
		s.target.stats.writeHandlerOps.Add(1)
		s.target.stats.writeHandlerNanos.Add(statsDurationNanos(d))
	}
}

func (s *Session) recordWriteCompletionQueueWait(d time.Duration) {
	if s.target != nil {
		s.target.stats.writeCompletionQueueWaitOps.Add(1)
		s.target.stats.writeCompletionQueueWaitNanos.Add(statsDurationNanos(d))
	}
}

func (s *Session) recordWriteCompletionSend(d time.Duration) {
	if s.target != nil {
		s.target.stats.writeCompletionSendOps.Add(1)
		s.target.stats.writeCompletionSendNanos.Add(statsDurationNanos(d))
	}
}

// handleDisconnect (BUG-002).
func (s *Session) handleDisconnect(req *Request) error {
	if s.logger != nil && s.ctrl != nil {
		s.logger.Printf("nvme: Disconnect cntlid=%d qid=%d", s.ctrl.cntlID, s.qid)
	}
	s.enqueueResponse(&response{resp: req.resp})
	return errDisconnect
}

// ---------- Shutdown ----------

func (s *Session) close() {
	if s.closed.CompareAndSwap(false, true) {
		_ = s.conn.Close()
	}
}
