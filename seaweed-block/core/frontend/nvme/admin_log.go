package nvme

import "encoding/binary"

const (
	// 16-byte header, one 32-byte group descriptor, one namespace id.
	anaLogSize   = 52
	smartLogSize = 512
	// One entry, as Identify's ELPE says.
	errorLogSize        = 64
	firmwareSlotLogSize = 512
)

// retainAsyncEvent is RAE, bit 15 of Get Log Page's CDW10: this read does not
// clear the asynchronous event of the page (NVMe 1.3 §5.14).
const retainAsyncEvent uint32 = 1 << 15

// handleGetLogPage services admin opcode 0x02.
//
// P3 initially implements only ANA log page 0x0c. Identify still does not
// advertise ANA until the host-visible fields are flipped in the later P3-C
// slice; serving the page first lets us test the payload without letting Linux
// multipath depend on it prematurely.
func (s *Session) handleGetLogPage(req *Request) error {
	cmd := &req.capsule
	lid := uint8(cmd.D10 & 0xFF)
	numd := uint64(cmd.D11&0xFFFF)<<16 | uint64(cmd.D10>>16)
	length := (numd + 1) * 4
	lpo := uint64(cmd.D12) | uint64(cmd.D13)<<32
	if length > uint64(nvmeMinMemoryPageSize)<<mdtsForMaxH2CDataLength(s.maxH2CDataLength()) {
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}

	switch lid {
	case logPageError:
		// No errors are recorded: an entry of zeros is an unused one.
		s.enqueueLogPageResponse(req, make([]byte, errorLogSize), length, lpo)
		return nil
	case logPageFirmwareSlot:
		return s.handleFirmwareSlotLogPage(req, length, lpo)
	case logPageSMART:
		return s.handleSMARTLogPage(req, length, lpo)
	case logPageANA:
		return s.handleANALogPage(req, length, lpo)
	default:
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}
}

func (s *Session) handleSMARTLogPage(req *Request, length, offset uint64) error {
	buf := make([]byte, smartLogSize)
	// Minimal SMART / Health Information log. Linux fetches this during
	// controller bring-up; returning success avoids a slow retry path while
	// keeping all health counters conservative.
	binary.LittleEndian.PutUint16(buf[1:], 300) // temperature: 300 K
	buf[3] = 100                                // available spare
	buf[4] = 10                                 // available spare threshold
	s.enqueueLogPageResponse(req, buf, length, offset)
	return nil
}

func (s *Session) handleFirmwareSlotLogPage(req *Request, length, offset uint64) error {
	buf := make([]byte, firmwareSlotLogSize)
	buf[0] = 1                                       // AFI: slot 1 is active
	copyPaddedWithSpace(buf[8:16], firmwareRevision) // FRS1
	s.enqueueLogPageResponse(req, buf, length, offset)
	return nil
}

func (s *Session) handleANALogPage(req *Request, length, offset uint64) error {
	prov := s.handler.ANAProvider()
	if prov == nil {
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}
	buf := make([]byte, anaLogSize)
	report := readANAReport(prov)
	// The read clears the event, unless it fails or retains the event.
	if offset < anaLogSize && req.capsule.D10&retainAsyncEvent == 0 {
		report = s.ctrl.tellANA(prov)
	}
	groupID := prov.ANAGroupID()
	if groupID == 0 {
		groupID = 1
	}

	binary.LittleEndian.PutUint64(buf[0:], report.changeCount)
	binary.LittleEndian.PutUint16(buf[8:], 1) // NGRPS

	// Single ANA group descriptor:
	// [16:20] ANAGRPID
	// [20:24] NNSID
	// [24:32] group change count
	// [32]    ANA state
	// [33:48] reserved
	// [48:52] NSID
	binary.LittleEndian.PutUint32(buf[16:], groupID)
	binary.LittleEndian.PutUint32(buf[20:], 1)
	binary.LittleEndian.PutUint64(buf[24:], report.changeCount)
	buf[32] = byte(report.state)
	binary.LittleEndian.PutUint32(buf[48:], s.handler.NSID())

	s.enqueueLogPageResponse(req, buf, length, offset)
	return nil
}

// enqueueLogPageResponse sends the length the host asked for: what lies past
// the end of the page is undefined, and is sent as zeros.
func (s *Session) enqueueLogPageResponse(req *Request, buf []byte, length, offset uint64) {
	if offset >= uint64(len(buf)) {
		req.resp.Status = MakeStatusField(SCTGeneric, SCInvalidField, true)
		s.enqueueResponse(&response{resp: req.resp})
		return
	}
	data := make([]byte, length)
	copy(data, buf[offset:])
	s.enqueueResponse(&response{resp: req.resp, c2hData: data})
}
