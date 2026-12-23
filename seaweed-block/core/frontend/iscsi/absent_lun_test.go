package iscsi_test

import (
	"bytes"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
)

// The target has LUN 0 only. A command for another LUN must not reach the
// volume of LUN 0.
func TestCommandForAbsentLUNDoesNotReachLUN0(t *testing.T) {
	const lun5 = uint64(5) << 48 // peripheral device addressing, LUN 5
	lunNotSupported := []byte{0x70, 0, iscsi.SenseIllegalRequest, 0, 0, 0, 0, 10, 0, 0, 0, 0, iscsi.ASCLUNNotSupported, 0, 0, 0, 0, 0}
	noDevice := append([]byte{0x7f, 0, 0x06, 0x02, 31}, make([]byte, 31)...)
	reportLuns := [16]byte{0: iscsi.ScsiReportLuns, 9: 16}
	lunList := []byte{0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}

	cases := []struct {
		name   string
		lun    uint64
		cdb    [16]byte
		write  []byte
		read   int
		status uint8
		data   []byte // Data-In, or the sense data of a CHECK CONDITION
		writes int    // backend writes after the command
	}{
		{name: "write", lun: lun5, cdb: writeCDB10(0, 1), write: make([]byte, 512), status: iscsi.StatusCheckCondition, data: lunNotSupported},
		{name: "read", lun: lun5, cdb: readCDB10(0, 1), read: 512, status: iscsi.StatusCheckCondition, data: lunNotSupported},
		{name: "test unit ready", lun: lun5, cdb: [16]byte{0: iscsi.ScsiTestUnitReady}, status: iscsi.StatusCheckCondition, data: lunNotSupported},
		{name: "inquiry", lun: lun5, cdb: [16]byte{0: iscsi.ScsiInquiry, 4: 36}, read: 36, data: noDevice},
		{name: "inquiry vpd", lun: lun5, cdb: [16]byte{0: iscsi.ScsiInquiry, 1: 1, 2: 0x83, 4: 255}, read: 255, status: iscsi.StatusCheckCondition, data: lunNotSupported},
		{name: "request sense", lun: lun5, cdb: [16]byte{0: iscsi.ScsiRequestSense, 4: 18}, read: 18, data: lunNotSupported},
		{name: "report luns", lun: lun5, cdb: reportLuns, read: 16, data: lunList},
		{name: "write to LUN 0", cdb: writeCDB10(0, 1), write: make([]byte, 512), writes: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tg, addr, rec := startP2Target(t)
			defer tg.Close()
			cli := dialAndLogin(t, addr)
			defer cli.logout(t)

			req := &iscsi.PDU{}
			req.SetOpcode(iscsi.OpSCSICmd)
			flags := iscsi.FlagF
			if tc.read > 0 {
				flags |= iscsi.FlagR
			}
			if tc.write != nil {
				flags |= iscsi.FlagW
			}
			req.SetOpSpecific1(uint8(flags))
			req.SetLUN(tc.lun)
			req.SetInitiatorTaskTag(cli.itt)
			cli.itt++
			req.SetExpectedDataTransferLength(uint32(tc.read + len(tc.write)))
			req.SetCmdSN(cli.cmdSN)
			cli.cmdSN++
			req.SetCDB(tc.cdb)
			req.DataSegment = tc.write
			if err := iscsi.WritePDU(cli.conn, req); err != nil {
				t.Fatal(err)
			}
			resp, err := iscsi.ReadPDU(cli.conn)
			if err != nil {
				t.Fatal(err)
			}
			if got := resp.SCSIStatusByte(); got != tc.status {
				t.Fatalf("status=0x%02x want 0x%02x", got, tc.status)
			}
			got := resp.DataSegment
			if resp.Opcode() == iscsi.OpSCSIResp && len(got) >= 2 {
				got = got[2:] // SenseLength
			}
			if !bytes.Equal(got, tc.data) {
				t.Errorf("data=%x want %x", got, tc.data)
			}
			if n := rec.WriteCount(); n != tc.writes {
				t.Errorf("backend writes=%d want %d", n, tc.writes)
			}
		})
	}
}
