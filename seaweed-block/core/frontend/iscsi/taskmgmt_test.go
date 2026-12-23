package iscsi_test

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
)

func sendTaskMgmt(t *testing.T, cli *testClient, function uint8, lun uint64, itt, refITT uint32) {
	t.Helper()
	req := &iscsi.PDU{}
	req.SetOpcode(iscsi.OpSCSITaskMgmt)
	req.SetImmediate(true)
	req.SetOpSpecific1(iscsi.FlagF | function)
	req.SetLUN(lun)
	req.SetInitiatorTaskTag(itt)
	req.SetTargetTransferTag(refITT) // Referenced Task Tag, bytes 20-23
	req.SetCmdSN(cli.cmdSN)
	if err := iscsi.WritePDU(cli.conn, req); err != nil {
		t.Fatalf("write task management request: %v", err)
	}
}

func readPDU(t *testing.T, cli *testClient, opcode uint8) *iscsi.PDU {
	t.Helper()
	resp, err := iscsi.ReadPDU(cli.conn)
	if err != nil {
		t.Fatalf("read %s: %v", iscsi.OpcodeName(opcode), err)
	}
	if resp.Opcode() != opcode {
		t.Fatalf("opcode=%s want %s", iscsi.OpcodeName(resp.Opcode()), iscsi.OpcodeName(opcode))
	}
	return resp
}

// A task management request gets a response and the session goes on.
func TestTaskManagementRequestIsAnswered(t *testing.T) {
	const lun5 = uint64(5) << 48
	cases := []struct {
		name     string
		function uint8
		lun      uint64
		want     uint8
	}{
		{"abort task", iscsi.TMFAbortTask, 0, iscsi.TMFRespTaskDoesNotExist},
		{"abort task set", iscsi.TMFAbortTaskSet, 0, iscsi.TMFRespComplete},
		{"logical unit reset", iscsi.TMFLogicalUnitReset, 0, iscsi.TMFRespComplete},
		{"logical unit reset of an absent LUN", iscsi.TMFLogicalUnitReset, lun5, iscsi.TMFRespLUNDoesNotExist},
		{"clear ACA", iscsi.TMFClearACA, 0, iscsi.TMFRespNotSupported},
		{"clear task set", iscsi.TMFClearTaskSet, 0, iscsi.TMFRespNotSupported},
		{"target warm reset", iscsi.TMFTargetWarmReset, 0, iscsi.TMFRespNotSupported},
		{"target cold reset", iscsi.TMFTargetColdReset, 0, iscsi.TMFRespNotSupported},
		{"task reassign", iscsi.TMFTaskReassign, 0, iscsi.TMFRespReassignNotSupported},
	}
	tg, addr, _ := startP2Target(t)
	defer tg.Close()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cli := dialAndLogin(t, addr)
			defer cli.logout(t)

			sendTaskMgmt(t, cli, tc.function, tc.lun, 77, 0xffffffff)
			resp := readPDU(t, cli, iscsi.OpSCSITaskResp)
			if got := resp.BHS[2]; got != tc.want {
				t.Errorf("response=%d want %d", got, tc.want)
			}
			if got := resp.InitiatorTaskTag(); got != 77 {
				t.Errorf("ITT=%d want 77", got)
			}
			if got := resp.StatSN(); got != cli.statSN+1 {
				t.Errorf("StatSN=%d want %d", got, cli.statSN+1)
			}
			if got := resp.ExpCmdSN(); got != cli.cmdSN {
				t.Errorf("ExpCmdSN=%d want %d: an immediate request uses no CmdSN", got, cli.cmdSN)
			}
			status, _ := cli.scsiCmd(t, [16]byte{0: iscsi.ScsiTestUnitReady}, nil, 0)
			expectGood(t, status, "TEST UNIT READY after the request")
		})
	}
}

// A request that arrives while a write waits for Data-Out is answered after
// the status of that write, never before it.
func TestTaskManagementResponseFollowsTheWriteAheadOfIt(t *testing.T) {
	tg, addr, rec := startP2Target(t)
	defer tg.Close()
	cli := dialAndLogin(t, addr)
	defer cli.logout(t)

	write := &iscsi.PDU{}
	write.SetOpcode(iscsi.OpSCSICmd)
	write.SetOpSpecific1(iscsi.FlagF | iscsi.FlagW)
	write.SetInitiatorTaskTag(10)
	write.SetExpectedDataTransferLength(512)
	write.SetCmdSN(cli.cmdSN)
	cli.cmdSN++
	write.SetCDB(writeCDB10(0, 1))
	if err := iscsi.WritePDU(cli.conn, write); err != nil {
		t.Fatal(err)
	}
	r2t := readPDU(t, cli, iscsi.OpR2T)

	sendTaskMgmt(t, cli, iscsi.TMFAbortTaskSet, 0, 11, 0xffffffff)

	out := &iscsi.PDU{}
	out.SetOpcode(iscsi.OpSCSIDataOut)
	out.SetOpSpecific1(iscsi.FlagF)
	out.SetInitiatorTaskTag(10)
	out.SetTargetTransferTag(r2t.TargetTransferTag())
	out.DataSegment = make([]byte, 512)
	if err := iscsi.WritePDU(cli.conn, out); err != nil {
		t.Fatal(err)
	}

	done := readPDU(t, cli, iscsi.OpSCSIResp)
	if done.InitiatorTaskTag() != 10 || done.SCSIStatusByte() != iscsi.StatusGood {
		t.Fatalf("write response: ITT=%d status=0x%02x", done.InitiatorTaskTag(), done.SCSIStatusByte())
	}
	resp := readPDU(t, cli, iscsi.OpSCSITaskResp)
	if resp.BHS[2] != iscsi.TMFRespComplete || resp.StatSN() != done.StatSN()+1 {
		t.Errorf("task response=%d StatSN=%d want %d and %d", resp.BHS[2], resp.StatSN(), iscsi.TMFRespComplete, done.StatSN()+1)
	}
	if n := rec.WriteCount(); n != 1 {
		t.Errorf("backend writes=%d want 1", n)
	}
}

// A reset from one session leaves a write of another session to complete.
func TestTaskManagementLeavesOtherSessionsAlone(t *testing.T) {
	tg, addr, rec := startP2Target(t)
	defer tg.Close()
	writer := dialAndLogin(t, addr)
	defer writer.logout(t)
	resetter := dialAndLogin(t, addr)
	defer resetter.logout(t)

	write := &iscsi.PDU{}
	write.SetOpcode(iscsi.OpSCSICmd)
	write.SetOpSpecific1(iscsi.FlagF | iscsi.FlagW)
	write.SetInitiatorTaskTag(10)
	write.SetExpectedDataTransferLength(512)
	write.SetCmdSN(writer.cmdSN)
	writer.cmdSN++
	write.SetCDB(writeCDB10(0, 1))
	if err := iscsi.WritePDU(writer.conn, write); err != nil {
		t.Fatal(err)
	}
	r2t := readPDU(t, writer, iscsi.OpR2T)

	sendTaskMgmt(t, resetter, iscsi.TMFLogicalUnitReset, 0, 11, 0xffffffff)
	if resp := readPDU(t, resetter, iscsi.OpSCSITaskResp); resp.BHS[2] != iscsi.TMFRespComplete {
		t.Fatalf("reset response=%d want %d", resp.BHS[2], iscsi.TMFRespComplete)
	}

	out := &iscsi.PDU{}
	out.SetOpcode(iscsi.OpSCSIDataOut)
	out.SetOpSpecific1(iscsi.FlagF)
	out.SetInitiatorTaskTag(10)
	out.SetTargetTransferTag(r2t.TargetTransferTag())
	out.DataSegment = make([]byte, 512)
	if err := iscsi.WritePDU(writer.conn, out); err != nil {
		t.Fatal(err)
	}
	done := readPDU(t, writer, iscsi.OpSCSIResp)
	if done.InitiatorTaskTag() != 10 || done.SCSIStatusByte() != iscsi.StatusGood {
		t.Fatalf("write response: ITT=%d status=0x%02x", done.InitiatorTaskTag(), done.SCSIStatusByte())
	}
	if n := rec.WriteCount(); n != 1 {
		t.Errorf("backend writes=%d want 1", n)
	}
}
