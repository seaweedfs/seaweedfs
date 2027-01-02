package nvme

import "time"

// Admin-queue opcode handlers beyond Identify — Batch 11b.
//
// Scope (port plan §7 Batch 11b):
//   - Set Features  (opcode 0x09)
//       FID 0x06  Volatile Write Cache   — always enabled; a disable is refused.
//                 A volume that writes through has no such cache and no such feature
//       FID 0x07  Number of Queues       — grants NSQR/NCQR
//       FID 0x0B  Async Event Configuration — the events a host wants notices of
//       FID 0x0F  Keep Alive Timer       — store only (no timer)
//       FID 0x16  Host Behavior Support -- negotiated ACRE only
//   - Get Features  (opcode 0x0A)
//       FID 0x06                         — enabled
//       FID 0x07 / 0x0F                  — round-trip what was set
//   - Keep Alive    (opcode 0x18)        — unconditional Success
//   - Async Event Request (opcode 0x0C)  — non-blocking park
//
// BUG-001 fix (2026-04-22): handlers now take *Request and enqueue
// responses through respCh instead of writing to s.w directly.
// This keeps the single-writer invariant (txLoop owns s.w). The
// QA constraints are unchanged:
//
//   #1 AER non-blocking park: handler returns without enqueueing
//      a response when the slot is free. Slot full → enqueue an
//      AsyncEventRequestLimitExceeded response.
//   #2 KATO store-only, no timer.
//   #3 CC.EN→CSTS.RDY synchronous in controller.go setCC.
//   #4 OAES advertises ANA Change Notice only when an ANA provider exists.

// volatileWriteCacheEnabled is WCE, bit 0 of that feature's value.
const volatileWriteCacheEnabled uint32 = 1

// Set Features / Get Features feature IDs (NVMe 1.3 §5.21).
const (
	featVolatileWriteCache uint8 = 0x06
	featNumberOfQueues     uint8 = 0x07
	featAsyncEventConfig   uint8 = 0x0B
	featKeepAliveTimer     uint8 = 0x0F
	featHostBehavior       uint8 = 0x16
)

// namesController: a feature of the controller is addressed with no namespace
// or with all of them (NVMe 1.3d §7.8).
func namesController(nsid uint32) bool { return nsid == 0 || nsid == 0xFFFFFFFF }

// isNamespace: the one namespace of this target.
func (s *Session) isNamespace(nsid uint32) bool {
	return s.handler != nil && nsid == s.handler.NSID()
}

// supportedAsyncEvents is what Async Event Configuration accepts: the SMART
// critical warnings (bits 7:0; none is ever raised) and, with an ANA
// provider, the ANA change notice.
func (s *Session) supportedAsyncEvents() uint32 {
	supported := smartCriticalWarnings
	if s.handler != nil && s.handler.ANAProvider() != nil {
		supported |= optionalAsyncEventANAChange
	}
	return supported
}

// handleSetFeatures services admin opcode 0x09.
//
// Wire layout: CDW10 low 8 bits = Feature ID, bit 31 = SV
// (save across reset): refused by the Volatile Write Cache and
// Host Behavior features, ignored by the others. CDW11 carries
// the feature-specific value.
func (s *Session) handleSetFeatures(req *Request) error {
	cmd := &req.capsule
	if s.ctrl == nil {
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}
	fid := uint8(cmd.D10 & 0xFF)
	switch fid {
	case featHostBehavior:
		valid := len(req.payload) == 512 && cmd.D10&(1<<31) == 0 && cmd.D11 == 0
		if valid {
			valid = req.payload[0] <= 1
			for _, b := range req.payload[1:] {
				if b != 0 {
					valid = false
					break
				}
			}
		}
		if !valid {
			req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
		} else {
			s.ctrl.setACRE(req.payload[0] == 1)
		}
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	case featVolatileWriteCache:
		switch {
		case s.handler.writeThrough():
			req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
		case s.isNamespace(cmd.NSID):
			req.resp.Status = MakeStatusField(SCTCommandSpecific, SCFeatureNotNamespaceSpecific, true)
		case !namesController(cmd.NSID):
			req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidNamespaceOrFormat, true)
		case cmd.D10&(1<<31) != 0:
			req.resp.Status = MakeStatusField(SCTCommandSpecific, SCFeatureNotSaveable, true)
		case cmd.D11&volatileWriteCacheEnabled == 0:
			// A write is durable only after a Flush or with FUA, and the host
			// cannot change that, so a disable must not be acknowledged.
			req.resp.Status = MakeStatusField(SCTCommandSpecific, SCFeatureNotChangeable, true)
		}
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	case featAsyncEventConfig:
		switch {
		case s.isNamespace(cmd.NSID):
			req.resp.Status = MakeStatusField(SCTCommandSpecific, SCFeatureNotNamespaceSpecific, true)
		case !namesController(cmd.NSID):
			req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidNamespaceOrFormat, true)
		case cmd.D10&(1<<31) != 0:
			req.resp.Status = MakeStatusField(SCTCommandSpecific, SCFeatureNotSaveable, true)
		case cmd.D11&^s.supportedAsyncEvents() != 0:
			req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
		default:
			s.ctrl.setAsyncEvents(cmd.D11)
		}
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	case featNumberOfQueues:
		// CDW11 low 16 = NSQR, high 16 = NCQR, both zero-based.
		// Cap each at 7 (T2 defensive cap).
		requested := cmd.D11
		granted := requested
		if nsqr := granted & 0xFFFF; nsqr > 7 {
			granted = (granted &^ 0xFFFF) | 7
		}
		if ncqr := (granted >> 16) & 0xFFFF; ncqr > 7 {
			granted = (granted & 0xFFFF) | (7 << 16)
		}
		s.ctrl.setNumQueues(granted)
		req.resp.DW0 = granted
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	case featKeepAliveTimer:
		// CDW11 = KATO in ms (V3 unit; Set Features round-trips
		// whatever the host wrote).
		s.ctrl.setKATO(cmd.D11)
		req.resp.DW0 = cmd.D11
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	default:
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}
}

// handleGetFeatures services admin opcode 0x0A.
func (s *Session) handleGetFeatures(req *Request) error {
	cmd := &req.capsule
	if s.ctrl == nil {
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}
	fid := uint8(cmd.D10 & 0xFF)
	sel := uint8((cmd.D10 >> 8) & 0x07)
	if (fid == featVolatileWriteCache || fid == featAsyncEventConfig) && sel == 2 {
		sel = 1 // it has no saved value: the default is returned (NVMe 1.3d §7.8)
	}
	if sel > 1 {
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}
	switch fid {
	case featHostBehavior:
		data := make([]byte, 512)
		if sel == 0 && s.ctrl.getACRE() {
			data[0] = 1
		}
		s.enqueueResponse(&response{resp: req.resp, c2hData: data})
		return nil
	case featVolatileWriteCache:
		switch {
		case s.handler.writeThrough():
			req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
		case s.isNamespace(cmd.NSID) || namesController(cmd.NSID):
			req.resp.DW0 = volatileWriteCacheEnabled // as Identify Controller advertises
		default:
			req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidNamespaceOrFormat, true)
		}
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	case featAsyncEventConfig:
		switch {
		case !s.isNamespace(cmd.NSID) && !namesController(cmd.NSID):
			req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidNamespaceOrFormat, true)
		case sel == 1:
			req.resp.DW0 = s.supportedAsyncEvents() // all enabled by default
		default:
			req.resp.DW0 = s.supportedAsyncEvents() &^ s.ctrl.getDisabledAsyncEvents()
		}
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	case featNumberOfQueues:
		req.resp.DW0 = s.ctrl.getNumQueues()
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	case featKeepAliveTimer:
		req.resp.DW0 = s.ctrl.getKATO()
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	default:
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}
}

// handleKeepAlive services admin opcode 0x18.
//
// Per QA constraint #2: unconditional Success. No timer reset
// (there is no timer in T2).
func (s *Session) handleKeepAlive(req *Request) error {
	s.enqueueResponse(&response{resp: req.resp})
	return nil
}

const (
	asyncEventTypeNotice        uint8  = 0x02
	asyncEventInfoANAChange     uint8  = 0x03
	asyncEventPollInterval             = 50 * time.Millisecond
	smartCriticalWarnings       uint32 = 0xFF
	optionalAsyncEventANAChange uint32 = 1 << 11
)

// handleAsyncEventRequest services admin opcode 0x0C.
//
// Per QA constraint #1: first AER parks (return nil, no
// enqueueResponse). Subsequent AER while slot is full → enqueue
// AsyncEventRequestLimitExceeded. With an ANA provider, an ANA report that the
// host does not have completes the pending AER with a Notice / ANA Change
// event, also when it changed before the AER arrived. The next notice waits
// until the host has read the ANA log page.
func (s *Session) handleAsyncEventRequest(req *Request) error {
	cmd := &req.capsule
	if s.ctrl == nil {
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}
	if !s.ctrl.tryParkAER(cmd.CID) {
		if s.logger != nil {
			s.logger.Printf("nvme: AER limit exceeded (one already pending) cid=%d", cmd.CID)
		}
		req.resp.Status = MakeStatusField(SCTCommandSpecific,
			SCAsyncEventRequestLimitExceeded, true)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}
	ana := s.handler.ANAProvider()
	if ana != nil {
		go s.watchANAChangeNotice(ana)
	}
	if s.logger != nil {
		if ana == nil {
			s.logger.Printf("nvme: AER parked cid=%d (no async event sources)", cmd.CID)
		} else {
			s.logger.Printf("nvme: AER parked cid=%d (watching ANA state and change count)", cmd.CID)
		}
	}
	// No CapsuleResp. Session loop continues reading next PDU.
	return nil
}

func (s *Session) watchANAChangeNotice(ana ANAProvider) {
	ticker := time.NewTicker(asyncEventPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			cid, ok := s.ctrl.completeAERForANA(ana)
			if !ok {
				continue
			}
			if s.logger != nil {
				s.logger.Printf("nvme: AER completing cid=%d event=ana_change", cid)
			}
			resp := CapsuleResponse{
				CID: cid,
				DW0: asyncEventDW0(asyncEventTypeNotice, asyncEventInfoANAChange, logPageANA),
			}
			s.enqueueResponse(&response{resp: resp})
			return
		case <-s.done:
			return
		}
	}
}

func asyncEventDW0(eventType, eventInfo, logPage uint8) uint32 {
	return uint32(eventType&0x7) | uint32(eventInfo)<<8 | uint32(logPage)<<16
}
