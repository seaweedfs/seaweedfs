package iscsi_test

import (
	"encoding/binary"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
)

// The target never sends more than the expected data transfer length, nor
// more than the allocation length, and reports the difference.
func TestDataInStaysWithinTheExpectedTransferLength(t *testing.T) {
	reportLuns := func(allocLen uint32) (cdb [16]byte) {
		cdb[0] = iscsi.ScsiReportLuns
		binary.BigEndian.PutUint32(cdb[6:10], allocLen)
		return cdb
	}
	cases := []struct {
		name     string
		cdb      [16]byte
		edtl     uint32
		received int
		flags    uint8 // O or U on the PDU that carries the status
		residual uint32
	}{
		{"read as long as expected", readCDB10(0, 8), 4096, 4096, 0, 0},
		{"read longer than expected", readCDB10(0, 8), 512, 512, iscsi.FlagO, 3584},
		{"long read cut between PDUs", readCDB10(0, 1024), 300 * 1024, 300 * 1024, iscsi.FlagO, 212 * 1024},
		{"read with nothing expected", readCDB10(0, 8), 0, 0, iscsi.FlagO, 4096},
		{"REPORT LUNS cut by the allocation length", reportLuns(8), 8, 8, 0, 0},
		{"REPORT LUNS allocation shorter than expected", reportLuns(8), 512, 8, iscsi.FlagU, 504},
		{"REPORT LUNS with no allocation", reportLuns(0), 512, 0, iscsi.FlagU, 512},
	}
	tg, addr, _ := startP2Target(t)
	defer tg.Close()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cli := dialAndLogin(t, addr)
			defer cli.logout(t)

			req := &iscsi.PDU{}
			req.SetOpcode(iscsi.OpSCSICmd)
			flags := iscsi.FlagF
			if tc.edtl > 0 {
				flags |= iscsi.FlagR
			}
			req.SetOpSpecific1(uint8(flags))
			req.SetInitiatorTaskTag(cli.itt)
			cli.itt++
			req.SetExpectedDataTransferLength(tc.edtl)
			req.SetCmdSN(cli.cmdSN)
			cli.cmdSN++
			req.SetCDB(tc.cdb)
			if err := iscsi.WritePDU(cli.conn, req); err != nil {
				t.Fatal(err)
			}

			received := 0
			for {
				resp, err := iscsi.ReadPDU(cli.conn)
				if err != nil {
					t.Fatal(err)
				}
				if resp.Opcode() == iscsi.OpSCSIDataIn {
					received += len(resp.DataSegment)
					if resp.OpSpecific1()&iscsi.FlagS == 0 {
						continue
					}
				}
				if got := resp.SCSIStatusByte(); got != iscsi.StatusGood {
					t.Fatalf("status=0x%02x want GOOD", got)
				}
				if got := resp.OpSpecific1() & (iscsi.FlagO | iscsi.FlagU); got != tc.flags {
					t.Errorf("residual flags=0x%02x want 0x%02x", got, tc.flags)
				}
				if got := resp.ResidualCount(); got != tc.residual {
					t.Errorf("residual=%d want %d", got, tc.residual)
				}
				break
			}
			if received != tc.received {
				t.Errorf("Data-In bytes=%d want %d", received, tc.received)
			}
		})
	}
}
