// Ownership: sw unit tests for Batch 11b Set Features / Get
// Features / KeepAlive handlers. Port plan §4 Batch 11b.
//
// Scope pins:
//   - Feature 0x07 (Number of Queues) grants back the asked
//     value (up to the cap) in CapsuleResp DW0; Get Features
//     returns the same value.
//   - Feature 0x0F (Keep Alive Timer) is stored and round-
//     tripped. Per QA constraint #2 there is no timer — we
//     don't test fatal-timeout behavior because there is none.
//   - KeepAlive (opcode 0x18) always returns Success.
//   - Unknown FIDs return InvalidField.
package nvme_test

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

func newFeaturesHarness(t *testing.T) (*nvme.Target, *nvmeClient) {
	t.Helper()
	return newFeaturesHarnessOn(t, testback.NewRecordingBackend(frontend.Identity{
		VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1,
	}))
}

func newFeaturesHarnessOn(t *testing.T, b frontend.Backend) (*nvme.Target, *nvmeClient) {
	t.Helper()
	prov := testback.NewStaticProvider(b)
	tg := nvme.NewTarget(nvme.TargetConfig{
		Listen:    "127.0.0.1:0",
		SubsysNQN: "nqn.2026-04.example.v3:subsys",
		VolumeID:  "v1",
		Provider:  prov,
	})
	addr, err := tg.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	cli := dialAndConnectOpts(t, addr, connectOptions{SkipIOQueue: true})
	return tg, cli
}

func TestT2Batch11b_SetFeatures_NumberOfQueues_GrantsRequested(t *testing.T) {
	tg, cli := newFeaturesHarness(t)
	defer tg.Close()
	defer cli.close()
	// Request NSQR=0, NCQR=0 (Linux default — one IO queue pair).
	status, granted := cli.adminSetFeatures(t, 0x07, 0)
	expectStatusSuccess(t, status, "SetFeatures(NumberOfQueues)")
	if granted != 0 {
		t.Errorf("granted=0x%08x want 0", granted)
	}
	// Get Features round-trip.
	status, gv := cli.adminGetFeatures(t, 0x07, 0)
	expectStatusSuccess(t, status, "GetFeatures(NumberOfQueues)")
	if gv != 0 {
		t.Errorf("GetFeatures returned 0x%08x want 0", gv)
	}
}

func TestT2Batch11b_SetFeatures_NumberOfQueues_Capped(t *testing.T) {
	tg, cli := newFeaturesHarness(t)
	defer tg.Close()
	defer cli.close()
	// Request 65535 SQ + 65535 CQ — target caps both at 7.
	status, granted := cli.adminSetFeatures(t, 0x07, 0xFFFFFFFF)
	expectStatusSuccess(t, status, "SetFeatures")
	nsqr := granted & 0xFFFF
	ncqr := (granted >> 16) & 0xFFFF
	if nsqr != 7 || ncqr != 7 {
		t.Errorf("granted NSQR=%d NCQR=%d want 7/7 (cap)", nsqr, ncqr)
	}
}

func TestT2Batch11b_SetFeatures_KeepAliveTimer_RoundTrips(t *testing.T) {
	tg, cli := newFeaturesHarness(t)
	defer tg.Close()
	defer cli.close()
	// Set KATO = 120 (Linux default after Connect is typically
	// 120 * 100ms = 12s).
	status, _ := cli.adminSetFeatures(t, 0x0F, 120)
	expectStatusSuccess(t, status, "SetFeatures(KATO)")
	status, gv := cli.adminGetFeatures(t, 0x0F, 0)
	expectStatusSuccess(t, status, "GetFeatures(KATO)")
	if gv != 120 {
		t.Errorf("GetFeatures(KATO)=%d want 120 (round-trip)", gv)
	}
}

// Identify Controller says that a volatile write cache is present, so its
// feature must be supported (NVMe 1.3d 5.21.1.6). It belongs to the controller,
// has no saveable value and cannot be turned off: a host that asks for that
// must not be told that its writes are durable without a Flush.
func TestVolatileWriteCacheFeatureIsEnabledAndCannotBeDisabled(t *testing.T) {
	const (
		get, set  = 0x0A, 0x09
		fid       = 0x06
		save      = 1 << 31
		selDef    = 1 << 8
		selSaved  = 2 << 8
		selCaps   = 3 << 8
		broadcast = 0xFFFFFFFF
	)
	specific := func(sc uint8) uint16 { return nvme.MakeStatusField(nvme.SCTCommandSpecific, sc, true) }
	generic := func(sc uint8) uint16 { return nvme.MakeStatusField(nvme.SCTGeneric, sc, true) }
	tg, cli := newFeaturesHarness(t) // one namespace, NSID 1
	defer tg.Close()
	defer cli.close()
	for _, tc := range []struct {
		name   string
		op     uint8
		nsid   uint32
		d10    uint32 // beside the feature ID
		d11    uint32
		status uint16
		value  uint32
	}{
		{"get current", get, 0, 0, 0, 0, 1},
		{"get current, all namespaces", get, broadcast, 0, 0, 0, 1},
		{"get current, the namespace", get, 1, 0, 0, 0, 1},
		{"get current, no such namespace", get, 2, 0, 0, generic(nvme.SCInvalidNamespaceOrFormat), 0},
		{"get default", get, 0, selDef, 0, 0, 1},
		{"get saved: the default, nothing is saveable", get, 0, selSaved, 0, 0, 1},
		{"get supported capabilities: not offered", get, 0, selCaps, 0, generic(nvme.SCInvalidField), 0},
		{"enable", set, 0, 0, 1, 0, 0},
		{"enable, all namespaces", set, broadcast, 0, 1, 0, 0},
		{"enable, reserved bits are ignored", set, 0, 0, 0xFFFFFFFF, 0, 0},
		{"disable", set, 0, 0, 0, specific(nvme.SCFeatureNotChangeable), 0},
		{"disable, all namespaces", set, broadcast, 0, 0, specific(nvme.SCFeatureNotChangeable), 0},
		{"enable and save", set, 0, save, 1, specific(nvme.SCFeatureNotSaveable), 0},
		{"disable and save", set, 0, save, 0, specific(nvme.SCFeatureNotSaveable), 0},
		{"enable, the namespace", set, 1, 0, 1, specific(nvme.SCFeatureNotNamespaceSpecific), 0},
		{"disable, the namespace", set, 1, 0, 0, specific(nvme.SCFeatureNotNamespaceSpecific), 0},
		{"enable, no such namespace", set, 2, 0, 1, generic(nvme.SCInvalidNamespaceOrFormat), 0},
		{"get current after all of these", get, 0, 0, 0, 0, 1},
	} {
		status, value := cli.adminFeature(t, nvme.CapsuleCommand{OpCode: tc.op, NSID: tc.nsid, D10: fid | tc.d10, D11: tc.d11})
		if status != tc.status || value != tc.value {
			t.Errorf("%s: status=0x%04x value=0x%08x, want 0x%04x 0x%08x", tc.name, status, value, tc.status, tc.value)
		}
	}
}

func TestT2Batch11b_SetFeatures_UnknownFIDRejected(t *testing.T) {
	tg, cli := newFeaturesHarness(t)
	defer tg.Close()
	defer cli.close()
	status, _ := cli.adminSetFeatures(t, 0xFE /* undefined */, 0)
	if status == 0 {
		t.Error("SetFeatures(unknown FID) succeeded — must reject")
	}
}

func TestT2Batch11b_GetFeatures_UnknownFIDRejected(t *testing.T) {
	tg, cli := newFeaturesHarness(t)
	defer tg.Close()
	defer cli.close()
	status, _ := cli.adminGetFeatures(t, 0xFE, 0)
	if status == 0 {
		t.Error("GetFeatures(unknown FID) succeeded — must reject")
	}
}

func TestT2Batch11b_KeepAlive_AlwaysSuccess(t *testing.T) {
	tg, cli := newFeaturesHarness(t)
	defer tg.Close()
	defer cli.close()
	// Multiple KeepAlives in a row — no rate limiting, no state
	// tracked (per QA constraint #2).
	for i := 0; i < 3; i++ {
		if s := cli.adminKeepAlive(t); s != 0 {
			t.Errorf("KeepAlive #%d status=0x%04x want 0", i, s)
		}
	}
}

// TestT2Batch11b_IdentifyController_KAS_One pins the "advertised
// ≡ implemented" flip: now that KeepAlive is real, Identify
// Controller advertises KAS=1 (100ms granularity).
func TestT2Batch11b_IdentifyController_KAS_One(t *testing.T) {
	tg, _, cli := newIdentifyHarness(t)
	defer tg.Close()
	defer cli.close()
	_, data := cli.adminIdentify(t, 0x01, 0)
	if len(data) != 4096 {
		t.Fatalf("len=%d want 4096", len(data))
	}
	kas := uint16(data[320]) | uint16(data[321])<<8
	if kas != 1 {
		t.Errorf("Identify Controller KAS=%d want 1 (100ms) in 11b", kas)
	}
}

// Async Event Configuration (NVMe 1.3d §5.21.1.11): Linux sets it on connect
// to the notices that Identify reports in OAES.
func TestNVMeAsyncEventConfig_SetGetAndReset(t *testing.T) {
	const feat, ana, smart = 0x0B, 1 << 11, 0xFF
	_, cli := newANAHarness(t, newMutableANAEventProvider(nvme.ANAOptimized, 1))
	get := func(step string, sel uint8, want uint32) {
		t.Helper()
		status, got := cli.adminGetFeatures(t, feat, sel)
		expectStatusSuccess(t, status, step)
		if got != want {
			t.Fatalf("%s: value=0x%x want 0x%x", step, got, want)
		}
	}
	get("at boot", 0, ana|smart)
	status, _ := cli.adminSetFeatures(t, feat, 0x1)
	expectStatusSuccess(t, status, "Set without the ANA notice")
	get("current", 0, 0x1)
	get("default", 1, ana|smart)
	get("saved, which is the default", 2, ana|smart)

	status, _ = cli.adminSetFeatures(t, feat, 1<<8) // namespace notices: not in OAES
	if want := nvme.MakeStatusField(nvme.SCTGeneric, nvme.SCInvalidField, true); status != want {
		t.Fatalf("unsupported notice: status=0x%04x want 0x%04x", status, want)
	}
	status, _ = cli.adminFeature(t, nvme.CapsuleCommand{OpCode: 0x09, D10: feat | 1<<31, D11: ana})
	if want := nvme.MakeStatusField(nvme.SCTCommandSpecific, nvme.SCFeatureNotSaveable, true); status != want {
		t.Fatalf("save: status=0x%04x want 0x%04x", status, want)
	}
	status, _ = cli.adminFeature(t, nvme.CapsuleCommand{OpCode: 0x09, NSID: 1, D10: feat, D11: ana})
	if want := nvme.MakeStatusField(nvme.SCTCommandSpecific, nvme.SCFeatureNotNamespaceSpecific, true); status != want {
		t.Fatalf("for the namespace: status=0x%04x want 0x%04x", status, want)
	}
	get("after the refusals", 0, 0x1)

	expectStatusSuccess(t, cli.adminPropertySet(t, regCC, false, 0), "reset")
	get("after a reset", 0, ana|smart)
}

func TestNVMeAsyncEventConfig_WithoutANAProvider(t *testing.T) {
	_, cli := newANAHarness(t, nil)
	status, _ := cli.adminSetFeatures(t, 0x0B, 1<<11)
	if want := nvme.MakeStatusField(nvme.SCTGeneric, nvme.SCInvalidField, true); status != want {
		t.Fatalf("ANA notice without ANA: status=0x%04x want 0x%04x", status, want)
	}
	status, got := cli.adminGetFeatures(t, 0x0B, 0)
	expectStatusSuccess(t, status, "Get")
	if got != 0xFF {
		t.Fatalf("value=0x%x want 0xff", got)
	}
}
