package nvme_test

import (
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

const anaLogPage = 0x0C

type mutableANAEventProvider struct {
	state       atomic.Uint32
	changeCount atomic.Uint64
	calls       atomic.Uint32
}

func newMutableANAEventProvider(state nvme.ANAState, changeCount uint64) *mutableANAEventProvider {
	p := &mutableANAEventProvider{}
	p.state.Store(uint32(state))
	p.changeCount.Store(changeCount)
	return p
}

func (p *mutableANAEventProvider) ANAState() nvme.ANAState {
	return nvme.ANAState(p.state.Load())
}

func (p *mutableANAEventProvider) ANAGroupID() uint32 { return 1 }

func (p *mutableANAEventProvider) ANAChangeCount() uint64 {
	p.calls.Add(1)
	return p.changeCount.Load()
}

func TestNVMeIdentifyController_OAESANAChangeAdvertisedWithProvider(t *testing.T) {
	_, cli := newANAHarness(t, newMutableANAEventProvider(nvme.ANAOptimized, 1))

	status, data := cli.adminIdentify(t, 0x01, 0)
	expectStatusSuccess(t, status, "Identify Controller")

	oaes := idCtrlU32LE(t, data, idCtrlOffsetOAES)
	if oaes != 1<<11 {
		t.Fatalf("OAES=0x%08x want only ANA Change Notice bit 11", oaes)
	}
	if !oaesBit(t, data, 11) {
		t.Fatal("OAES ANA Change Notice bit not set with ANA provider")
	}
}

func TestNVMeAER_CompletesOnANAChangeNotice(t *testing.T) {
	ana := newMutableANAEventProvider(nvme.ANAOptimized, 7)
	_, cli := newANAHarness(t, ana)

	aerCID := cli.adminAER(t)
	expectNoANANotice(t, cli, ana)
	ana.changeCount.Store(8)
	expectANANotice(t, cli, aerCID)
}

// A path whose replica becomes healthy keeps its epoch, so its change count.
func TestNVMeAER_CompletesOnANAStateChange(t *testing.T) {
	ana := newMutableANAEventProvider(nvme.ANAInaccessible, 7)
	_, cli := newANAHarness(t, ana)

	aerCID := cli.adminAER(t)
	expectNoANANotice(t, cli, ana)
	ana.state.Store(uint32(nvme.ANAOptimized))
	expectANANotice(t, cli, aerCID)
}

// The path changed while no request was parked: the next one completes. The
// notice after it waits until the host has read the log page.
func TestNVMeAER_OneNoticeUntilTheHostReadsTheANALogPage(t *testing.T) {
	ana := newMutableANAEventProvider(nvme.ANAInaccessible, 7)
	_, cli := newANAHarness(t, ana)

	ana.state.Store(uint32(nvme.ANAChange))
	expectANANotice(t, cli, cli.adminAER(t))

	ana.state.Store(uint32(nvme.ANANonOptimized))
	aerCID := cli.adminAER(t)
	expectNoANANotice(t, cli, ana)

	status, _ := cli.adminGetLogPage(t, anaLogPage, 12)
	expectStatusSuccess(t, status, "GetLogPage(ANA)")
	expectNoANANotice(t, cli, ana)
	ana.state.Store(uint32(nvme.ANAOptimized))
	expectANANotice(t, cli, aerCID)
}

// The host is optimized at Connect, then reads the log page while the path is
// inaccessible: that is what it knows from then on, unless the read failed or
// retained the event.
func TestNVMeAER_FollowsTheANALogPageTheHostRead(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset uint32
		retain bool
		now    nvme.ANAState
		notice bool
	}{
		{"the state read is over", 0, false, nvme.ANAOptimized, true},
		{"the state read is current", 0, false, nvme.ANAInaccessible, false},
		{"the read retained the event", 0, true, nvme.ANAInaccessible, true},
		{"the read failed", 4096, false, nvme.ANAInaccessible, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ana := newMutableANAEventProvider(nvme.ANAOptimized, 7)
			_, cli := newANAHarness(t, ana)

			ana.state.Store(uint32(nvme.ANAInaccessible))
			status, _ := cli.adminGetLogPageAt(t, anaLogPage, 12, tc.offset, tc.retain)
			if failed := status != 0; failed != (tc.offset > 0) {
				t.Fatalf("GetLogPage(ANA) at offset %d: status 0x%04x", tc.offset, status)
			}
			ana.state.Store(uint32(tc.now))

			aerCID := cli.adminAER(t)
			if !tc.notice {
				expectNoANANotice(t, cli, ana)
				return
			}
			expectANANotice(t, cli, aerCID)
		})
	}
}

// A host that switched the ANA change notice off gets none, and gets it once it
// switches it on again.
func TestNVMeAER_NoNoticeWhileDisabled(t *testing.T) {
	ana := newMutableANAEventProvider(nvme.ANAOptimized, 7)
	_, cli := newANAHarness(t, ana)

	status, _ := cli.adminSetFeatures(t, 0x0B, 0)
	expectStatusSuccess(t, status, "Set Features: no events")
	aerCID := cli.adminAER(t)
	ana.changeCount.Store(8)
	expectNoANANotice(t, cli, ana)

	cid := uint16(cli.cid.Add(1))
	cmd := nvme.CapsuleCommand{OpCode: 0x09, CID: cid, D10: 0x0B, D11: 1 << 11}
	if err := cli.adminW.SendHeaderOnly(0x4, &cmd, 64); err != nil {
		t.Fatalf("send SetFeatures: %v", err)
	}
	// The answer and the notice are sent in either order.
	got := map[uint16]uint32{}
	for range 2 {
		_ = cli.admin.(*net.TCPConn).SetReadDeadline(time.Now().Add(2 * time.Second))
		resp := recvCapsuleResp(t, cli.adminR)
		expectStatusSuccess(t, resp.Status, "Set Features with the notice on, and the notice")
		got[resp.CID] = resp.DW0
	}
	if _, answered := got[cid]; !answered || got[aerCID] != anaNoticeDW0 {
		t.Fatalf("answered (CID: DW0) %v, want SetFeatures %d and AER %d with DW0 %d", got, cid, aerCID, anaNoticeDW0)
	}
}

// anaNoticeDW0 is Notice, ANA Change, ANA log page.
const anaNoticeDW0 = uint32(0x02) | uint32(0x03)<<8 | uint32(0x0c)<<16

func expectANANotice(t *testing.T, cli *nvmeClient, aerCID uint16) {
	t.Helper()
	_ = cli.admin.(*net.TCPConn).SetReadDeadline(time.Now().Add(2 * time.Second))
	resp := recvCapsuleResp(t, cli.adminR)
	if resp.CID != aerCID {
		t.Fatalf("AER completion CID=%d want %d", resp.CID, aerCID)
	}
	expectStatusSuccess(t, resp.Status, "AER ANA Change Notice")

	if resp.DW0 != anaNoticeDW0 {
		t.Fatalf("AER DW0=0x%08x want Notice/ANAChange/ANALogPage 0x%08x", resp.DW0, anaNoticeDW0)
	}
	_ = cli.admin.(*net.TCPConn).SetReadDeadline(time.Time{})
}

// expectNoANANotice lets the target look at the path a few times. The next
// answer on the queue must then be the Keep Alive's, not the parked AER's.
func expectNoANANotice(t *testing.T, cli *nvmeClient, ana *mutableANAEventProvider) {
	t.Helper()
	waitForANAChangeCountRead(t, ana, 3)
	expectStatusSuccess(t, cli.adminKeepAlive(t), "Keep Alive with a parked AER")
}

// waitForANAChangeCountRead waits until the target has read the change count
// reads more times.
func waitForANAChangeCountRead(t *testing.T, ana *mutableANAEventProvider, reads uint32) {
	t.Helper()
	want := ana.calls.Load() + reads
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ana.calls.Load() >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("server did not read ANA change count")
}
