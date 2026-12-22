package iscsi_test

import (
	"bytes"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
)

// The NOP-In that answers a ping returns the ping data, up to the
// initiator's MaxRecvDataSegmentLength (RFC 7143 11.19). A NOP-Out without
// a task tag asks for no answer (11.18.1).
func TestNOPInReturnsPingData(t *testing.T) {
	addr, cleanup := startSessionEdgeTarget(t)
	defer cleanup()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	send := func(p *iscsi.PDU) {
		t.Helper()
		if err := iscsi.WritePDU(conn, p); err != nil {
			t.Fatalf("write %s: %v", iscsi.OpcodeName(p.Opcode()), err)
		}
	}
	receive := func() *iscsi.PDU {
		t.Helper()
		p, err := iscsi.ReadPDU(conn)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		return p
	}

	login := &iscsi.PDU{}
	login.SetOpcode(iscsi.OpLoginReq)
	login.SetImmediate(true)
	login.SetLoginStages(iscsi.StageLoginOp, iscsi.StageFullFeature)
	login.SetLoginTransit(true)
	login.SetISID([6]byte{0x02, 0x3d, 0, 0, 0, 1})
	params := iscsi.NewParams()
	params.Set("InitiatorName", "iqn.2026-04.example.host:test")
	params.Set("SessionType", iscsi.SessionTypeNormal)
	params.Set("TargetName", "iqn.2026-04.example.v3:v1")
	params.Set("MaxRecvDataSegmentLength", "512")
	login.DataSegment = params.Encode()
	send(login)
	if resp := receive(); resp.LoginStatusClass() != iscsi.LoginStatusSuccess {
		t.Fatalf("login status class=0x%02x", resp.LoginStatusClass())
	}

	nopOut := func(itt uint32, data []byte) *iscsi.PDU {
		p := &iscsi.PDU{}
		p.SetOpcode(iscsi.OpNOPOut)
		p.SetImmediate(true)
		p.SetOpSpecific1(iscsi.FlagF)
		p.SetInitiatorTaskTag(itt)
		p.SetTargetTransferTag(0xffffffff)
		p.DataSegment = data
		return p
	}
	long := bytes.Repeat([]byte("ping"), 300)
	for _, tc := range []struct {
		name       string
		data, want []byte
	}{
		{"no data", nil, nil},
		{"data that needs padding", []byte("hello"), []byte("hello")},
		{"data longer than the initiator receives", long, long[:512]},
		{"the PDU after it", []byte("again"), []byte("again")},
	} {
		const itt = 7
		send(nopOut(itt, tc.data))
		got := receive()
		if got.Opcode() != iscsi.OpNOPIn || got.InitiatorTaskTag() != itt || got.TargetTransferTag() != 0xffffffff || got.LUN() != 0 {
			t.Fatalf("%s: %s ITT=%#x TTT=%#x LUN=%#x", tc.name, iscsi.OpcodeName(got.Opcode()),
				got.InitiatorTaskTag(), got.TargetTransferTag(), got.LUN())
		}
		if !bytes.Equal(got.DataSegment, tc.want) {
			t.Errorf("%s: %d bytes of ping data came back, want %d", tc.name, len(got.DataSegment), len(tc.want))
		}
	}

	send(nopOut(8, nil))
	before := receive().StatSN()
	send(nopOut(0xffffffff, nil))
	send(nopOut(9, nil))
	got := receive()
	if got.InitiatorTaskTag() != 9 || got.StatSN() != before+1 {
		t.Errorf("after a NOP-Out without a task tag: ITT=%#x StatSN=%d, want the answer to ITT 0x9 with StatSN %d",
			got.InitiatorTaskTag(), got.StatSN(), before+1)
	}
}
