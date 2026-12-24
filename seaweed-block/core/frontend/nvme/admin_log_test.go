package nvme_test

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

type testANAProvider struct {
	state       nvme.ANAState
	groupID     uint32
	changeCount uint64
}

func (p testANAProvider) ANAState() nvme.ANAState { return p.state }
func (p testANAProvider) ANAGroupID() uint32      { return p.groupID }
func (p testANAProvider) ANAChangeCount() uint64  { return p.changeCount }

func newANAHarness(t *testing.T, p nvme.ANAProvider) (*nvme.Target, *nvmeClient) {
	t.Helper()
	rec := testback.NewRecordingBackend(frontend.Identity{
		VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1,
	})
	prov := testback.NewStaticProvider(rec)
	tg := nvme.NewTarget(nvme.TargetConfig{
		Listen:    "127.0.0.1:0",
		SubsysNQN: "nqn.2026-04.example.v3:subsys",
		VolumeID:  "v1",
		Provider:  prov,
		Handler: nvme.HandlerConfig{
			ANA: p,
		},
	})
	addr, err := tg.Start()
	if err != nil {
		t.Fatalf("Target.Start: %v", err)
	}
	cli := dialAndConnectOpts(t, addr, connectOptions{SkipIOQueue: true})
	t.Cleanup(func() {
		cli.close()
		_ = tg.Close()
	})
	return tg, cli
}

func TestNVMeANALogPage_NoProviderRejected(t *testing.T) {
	_, cli := newANAHarness(t, nil)
	status, data := cli.adminGetLogPage(t, 0x0C, 12)
	if status == 0 {
		t.Fatal("ANA log page succeeded without ANA provider")
	}
	if len(data) != 0 {
		t.Fatalf("ANA no-provider returned %d bytes, want none", len(data))
	}
}

func TestNVMeSMARTLogPage_ReturnsMinimalHealthLog(t *testing.T) {
	_, cli := newANAHarness(t, nil)
	status, data := cli.adminGetLogPage(t, 0x02, 127) // 128 dwords = 512 bytes.
	expectStatusSuccess(t, status, "GetLogPage(SMART)")
	if len(data) != 512 {
		t.Fatalf("SMART log len=%d want 512", len(data))
	}
	if got := data[0]; got != 0 {
		t.Fatalf("SMART critical_warning=0x%02x want 0", got)
	}
	if got := binary.LittleEndian.Uint16(data[1:3]); got != 300 {
		t.Fatalf("SMART temperature=%d want 300K", got)
	}
	if got := data[3]; got != 100 {
		t.Fatalf("SMART available_spare=%d want 100", got)
	}
	if got := data[4]; got != 10 {
		t.Fatalf("SMART spare_threshold=%d want 10", got)
	}
	if got := data[5]; got != 0 {
		t.Fatalf("SMART percentage_used=%d want 0", got)
	}
}

// Error Information and Firmware Slot are mandatory log pages (NVMe 1.3 §5.14).
func TestNVMeErrorAndFirmwareSlotLogPages(t *testing.T) {
	_, cli := newANAHarness(t, nil)

	status, errorLog := cli.adminGetLogPage(t, 0x01, 15) // 16 dwords = one entry.
	expectStatusSuccess(t, status, "GetLogPage(Error Information)")
	if !bytes.Equal(errorLog, make([]byte, 64)) {
		t.Fatalf("error log=%x want one unused entry", errorLog)
	}

	status, fwLog := cli.adminGetLogPage(t, 0x03, 127)
	expectStatusSuccess(t, status, "GetLogPage(Firmware Slot)")
	_, identify := cli.adminIdentify(t, 0x01, 0)
	if len(fwLog) != 512 || fwLog[0] != 1 || !bytes.Equal(fwLog[8:16], identify[64:72]) {
		t.Fatalf("firmware slot log len=%d, want slot 1 active with revision %q: %x", len(fwLog), identify[64:72], fwLog)
	}
}

// A read past the end of a page gets the length it asked for, up to MDTS.
func TestNVMeLogPageReadLengths(t *testing.T) {
	_, cli := newANAHarness(t, nil)

	status, errorLog := cli.adminGetLogPage(t, 0x01, 31) // 32 dwords = two entries.
	expectStatusSuccess(t, status, "GetLogPage(Error Information, two entries)")
	if !bytes.Equal(errorLog, make([]byte, 128)) {
		t.Fatalf("error log=%x want 128 zero bytes", errorLog)
	}

	_, identify := cli.adminIdentify(t, 0x01, 0)
	mdtsDwords := uint32(4096<<identify[77]) / 4
	status, smart := cli.adminGetLogPage(t, 0x02, mdtsDwords-1)
	expectStatusSuccess(t, status, "GetLogPage(SMART, MDTS)")
	if len(smart) != int(mdtsDwords*4) {
		t.Fatalf("SMART read of MDTS returned %d bytes, want %d", len(smart), mdtsDwords*4)
	}
	status, data := cli.adminGetLogPage(t, 0x02, mdtsDwords)
	if sct, sc := uint8((status>>9)&0x07), uint8((status>>1)&0xFF); sct != nvme.SCTGeneric || sc != nvme.SCInvalidField || len(data) != 0 {
		t.Fatalf("read past MDTS: status=0x%04x, %d bytes; want Invalid Field and no data", status, len(data))
	}
}

func TestNVMeANALogPage_ReportsProviderState(t *testing.T) {
	_, cli := newANAHarness(t, testANAProvider{
		state:       nvme.ANANonOptimized,
		groupID:     1,
		changeCount: 42,
	})
	status, data := cli.adminGetLogPage(t, 0x0C, 12) // 13 dwords = 52 bytes, what Linux asks for.
	expectStatusSuccess(t, status, "GetLogPage(ANA)")
	if len(data) != 52 {
		t.Fatalf("ANA log len=%d want 52", len(data))
	}
	if got := binary.LittleEndian.Uint64(data[0:8]); got != 42 {
		t.Fatalf("ANA CHGCNT=%d want 42", got)
	}
	if got := binary.LittleEndian.Uint16(data[8:10]); got != 1 {
		t.Fatalf("ANA NGRPS=%d want 1", got)
	}
	if got := binary.LittleEndian.Uint32(data[16:20]); got != 1 {
		t.Fatalf("ANA group id=%d want 1", got)
	}
	if got := binary.LittleEndian.Uint32(data[20:24]); got != 1 {
		t.Fatalf("ANA NNSID=%d want 1", got)
	}
	if got := binary.LittleEndian.Uint64(data[24:32]); got != 42 {
		t.Fatalf("ANA group CHGCNT=%d want 42", got)
	}
	if got := data[32]; got != byte(nvme.ANANonOptimized) {
		t.Fatalf("ANA state=0x%02x want 0x%02x", got, byte(nvme.ANANonOptimized))
	}
	for i, b := range data[33:48] {
		if b != 0 {
			t.Fatalf("ANA reserved byte %d=0x%02x want 0", 33+i, b)
		}
	}
	if got := binary.LittleEndian.Uint32(data[48:52]); got != 1 {
		t.Fatalf("ANA NSID=%d want 1", got)
	}
}

func TestNVMeANAIdentifyAndLogGroupIDsAreConsistent(t *testing.T) {
	_, cli := newANAHarness(t, testANAProvider{
		state:       nvme.ANAOptimized,
		groupID:     1,
		changeCount: 42,
	})

	status, ctrl := cli.adminIdentify(t, 0x01, 0)
	expectStatusSuccess(t, status, "Identify Controller")
	status, ns := cli.adminIdentify(t, 0x00, 1)
	expectStatusSuccess(t, status, "Identify Namespace")
	status, logData := cli.adminGetLogPage(t, 0x0C, 12)
	expectStatusSuccess(t, status, "GetLogPage(ANA)")

	anaGrpMax := binary.LittleEndian.Uint32(ctrl[344:348])
	anaGrpCount := binary.LittleEndian.Uint32(ctrl[348:352])
	nsGroupID := binary.LittleEndian.Uint32(ns[92:96])
	logGroupID := binary.LittleEndian.Uint32(logData[16:20])

	if anaGrpMax != 1 || anaGrpCount != 1 {
		t.Fatalf("Identify ANA limits mismatch: ANAGRPMAX=%d NANAGRPID=%d want 1/1", anaGrpMax, anaGrpCount)
	}
	if logGroupID == 0 || logGroupID > anaGrpMax {
		t.Fatalf("ANA log group id=%d outside advertised range 1..%d", logGroupID, anaGrpMax)
	}
	if nsGroupID != logGroupID {
		t.Fatalf("Identify NS ANAGRPID=%d does not match ANA log group id=%d", nsGroupID, logGroupID)
	}
}

func TestNVMeANALogPage_TruncatesToRequestedLength(t *testing.T) {
	_, cli := newANAHarness(t, testANAProvider{
		state:       nvme.ANAOptimized,
		groupID:     1,
		changeCount: 9,
	})
	status, data := cli.adminGetLogPage(t, 0x0C, 0) // 1 dword = 4 bytes.
	expectStatusSuccess(t, status, "GetLogPage(ANA truncated)")
	if len(data) != 4 {
		t.Fatalf("ANA truncated len=%d want 4", len(data))
	}
	if got := binary.LittleEndian.Uint32(data); got != 9 {
		t.Fatalf("truncated CHGCNT low32=%d want 9", got)
	}
}

func TestNVMeGetLogPage_UnknownLIDRejected(t *testing.T) {
	_, cli := newANAHarness(t, testANAProvider{
		state:       nvme.ANAOptimized,
		groupID:     1,
		changeCount: 1,
	})
	status, data := cli.adminGetLogPage(t, 0x7F, 0)
	if status == 0 {
		t.Fatal("unknown log page succeeded")
	}
	if len(data) != 0 {
		t.Fatalf("unknown log page returned %d bytes, want none", len(data))
	}
}
