package iscsi

import "math"

type dataInWriter struct {
	maxSegment uint32
}

func newDataInWriter(maxSegment int) *dataInWriter {
	if maxSegment <= 0 {
		maxSegment = DefaultNegotiableConfig().MaxRecvDataSegmentLength
	}
	return &dataInWriter{maxSegment: uint32(maxSegment)}
}

// build splits result.Data into Data-In PDUs. No more than the expected
// data transfer length is sent; the residual count reports the rest
// (RFC 7143 §11.4.5).
func (w *dataInWriter) build(req *PDU, result SCSIResult) []*PDU {
	expected := req.ExpectedDataTransferLength()
	data := result.Data[:min(uint64(len(result.Data)), uint64(expected))]
	if len(data) == 0 {
		p := w.basePDU(req)
		p.BHS[1] = FlagF | FlagS
		p.SetSCSIStatusByte(result.Status)
		setResidualFlags(p, expected, 0)
		return []*PDU{p}
	}

	maxSeg := w.maxSegment
	if maxSeg == 0 {
		maxSeg = uint32(len(data))
	}

	pdus := make([]*PDU, 0, (len(data)+int(maxSeg)-1)/int(maxSeg))
	var offset uint32
	var dataSN uint32
	for offset < uint32(len(data)) {
		segLen := maxSeg
		if segLen > uint32(len(data))-offset {
			segLen = uint32(len(data)) - offset
		}
		final := offset+segLen == uint32(len(data))

		p := w.basePDU(req)
		p.SetDataSN(dataSN)
		p.SetBufferOffset(offset)
		p.DataSegment = data[offset : offset+segLen]
		if final {
			p.BHS[1] = FlagF | FlagS
			p.SetSCSIStatusByte(result.Status)
			setResidualFlags(p, expected, len(result.Data))
		}
		pdus = append(pdus, p)

		offset += segLen
		dataSN++
	}
	return pdus
}

func (w *dataInWriter) basePDU(req *PDU) *PDU {
	p := &PDU{}
	p.SetOpcode(OpSCSIDataIn)
	p.SetLUN(req.LUN())
	p.SetInitiatorTaskTag(req.InitiatorTaskTag())
	p.SetTargetTransferTag(0xFFFFFFFF)
	return p
}

// setResidualFlags saturates an overflow the 32-bit residual count cannot hold.
func setResidualFlags(p *PDU, expected uint32, actual int) {
	if uint64(expected) > uint64(actual) {
		p.BHS[1] |= FlagU
		p.SetResidualCount(expected - uint32(actual))
		return
	}
	if uint64(actual) > uint64(expected) {
		p.BHS[1] |= FlagO
		p.SetResidualCount(uint32(min(uint64(actual)-uint64(expected), math.MaxUint32)))
	}
}
