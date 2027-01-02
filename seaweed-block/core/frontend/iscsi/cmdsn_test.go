package iscsi_test

import (
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
)

// exchange sends req and returns the next PDU of the target.
func exchange(t *testing.T, conn net.Conn, req *iscsi.PDU) *iscsi.PDU {
	t.Helper()
	if err := iscsi.WritePDU(conn, req); err != nil {
		t.Fatalf("write %s: %v", iscsi.OpcodeName(req.Opcode()), err)
	}
	resp, err := iscsi.ReadPDU(conn)
	if err != nil {
		t.Fatalf("read the answer to %s: %v", iscsi.OpcodeName(req.Opcode()), err)
	}
	return resp
}

func numberedPDU(op uint8, flags uint8, itt, cmdSN uint32, immediate bool) *iscsi.PDU {
	p := &iscsi.PDU{}
	p.SetOpcode(op)
	p.SetImmediate(immediate)
	p.SetOpSpecific1(flags)
	p.SetInitiatorTaskTag(itt)
	p.SetCmdSN(cmdSN)
	return p
}

// An immediate request does not advance CmdSN (RFC 7143 4.2.2.1), so every
// PDU that answers it expects the CmdSN it carried.
func TestExpCmdSNAdvancesOnlyOnNonImmediateRequests(t *testing.T) {
	addr, cleanup := startSessionEdgeTarget(t)
	defer cleanup()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	running := uint32(0) // numbered commands without a status: the window leaves them out
	check := func(step string, p *iscsi.PDU, opcode uint8, want uint32) {
		t.Helper()
		if p.Opcode() != opcode {
			t.Fatalf("%s: got %s, want %s", step, iscsi.OpcodeName(p.Opcode()), iscsi.OpcodeName(opcode))
		}
		if p.ExpCmdSN() != want || p.MaxCmdSN() != want+31-running {
			t.Errorf("%s: ExpCmdSN=%#x MaxCmdSN=%#x, want %#x and %#x",
				step, p.ExpCmdSN(), p.MaxCmdSN(), want, want+31-running)
		}
	}

	// The numbers wrap during the test.
	first := uint32(0xfffffffe)

	login := numberedPDU(iscsi.OpLoginReq, 0, 1, first, true)
	login.SetLoginStages(iscsi.StageLoginOp, iscsi.StageFullFeature)
	login.SetLoginTransit(true)
	login.SetISID([6]byte{0x02, 0x3d, 0, 0, 0, 1})
	params := iscsi.NewParams()
	params.Set("InitiatorName", "iqn.2026-04.example.host:test")
	params.Set("SessionType", iscsi.SessionTypeNormal)
	params.Set("TargetName", "iqn.2026-04.example.v3:v1")
	params.Set("InitialR2T", "Yes")
	login.DataSegment = params.Encode()
	check("login", exchange(t, conn, login), iscsi.OpLoginResp, first)

	testUnitReady := func(itt, cmdSN uint32, immediate bool) *iscsi.PDU {
		return numberedPDU(iscsi.OpSCSICmd, iscsi.FlagF, itt, cmdSN, immediate)
	}
	nop := func(itt, cmdSN uint32) *iscsi.PDU {
		p := numberedPDU(iscsi.OpNOPOut, iscsi.FlagF, itt, cmdSN, true)
		p.SetTargetTransferTag(0xffffffff)
		return p
	}

	check("TEST UNIT READY", exchange(t, conn, testUnitReady(2, first, false)), iscsi.OpSCSIResp, first+1)
	check("immediate NOP-Out", exchange(t, conn, nop(3, first+1)), iscsi.OpNOPIn, first+1)
	check("TEST UNIT READY", exchange(t, conn, testUnitReady(4, first+1, false)), iscsi.OpSCSIResp, first+2)

	text := numberedPDU(iscsi.OpTextReq, iscsi.FlagF, 5, first+2, true)
	text.SetTargetTransferTag(0xffffffff)
	text.DataSegment = []byte("SendTargets=All\x00")
	check("immediate Text", exchange(t, conn, text), iscsi.OpTextResp, first+2)
	check("immediate TEST UNIT READY", exchange(t, conn, testUnitReady(6, first+2, true)), iscsi.OpSCSIResp, first+2)

	// A WRITE with solicited data, and an immediate NOP-Out sent while the
	// target waits for that data.
	write := numberedPDU(iscsi.OpSCSICmd, iscsi.FlagF|iscsi.FlagW, 7, first+2, false)
	write.SetExpectedDataTransferLength(512)
	write.SetCDB([16]byte{iscsi.ScsiWrite10, 8: 1})
	r2t := exchange(t, conn, write)
	running = 1
	check("R2T", r2t, iscsi.OpR2T, first+3)
	if err := iscsi.WritePDU(conn, nop(8, first+3)); err != nil {
		t.Fatalf("write NOP-Out: %v", err)
	}
	dataOut := &iscsi.PDU{}
	dataOut.SetOpcode(iscsi.OpSCSIDataOut)
	dataOut.SetOpSpecific1(iscsi.FlagF)
	dataOut.SetInitiatorTaskTag(7)
	dataOut.SetTargetTransferTag(r2t.TargetTransferTag())
	dataOut.DataSegment = make([]byte, 512)
	// The ping does not wait for the write: either answer may come first.
	written := exchange(t, conn, dataOut)
	queued, err := iscsi.ReadPDU(conn)
	if err != nil {
		t.Fatalf("read the second answer: %v", err)
	}
	if written.Opcode() == iscsi.OpNOPIn {
		written, queued = queued, written
	} else {
		running = 0
	}
	check("queued NOP-Out", queued, iscsi.OpNOPIn, first+3)
	running = 0
	check("WRITE response", written, iscsi.OpSCSIResp, first+3)

	read := numberedPDU(iscsi.OpSCSICmd, iscsi.FlagF|iscsi.FlagR, 9, first+3, true)
	read.SetExpectedDataTransferLength(512)
	read.SetCDB([16]byte{iscsi.ScsiRead10, 8: 1})
	check("immediate READ", exchange(t, conn, read), iscsi.OpSCSIDataIn, first+3)

	logout := numberedPDU(iscsi.OpLogoutReq, iscsi.FlagF, 10, first+3, true)
	check("immediate Logout", exchange(t, conn, logout), iscsi.OpLogoutResp, first+3)
}
