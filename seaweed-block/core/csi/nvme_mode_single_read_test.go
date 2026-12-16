package csi

import (
	"context"
	"errors"
	"strings"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// INV-CSI-NVME-MODE-READ-ONCE-001: one pass of the mounted reconcile reads the
// native multipath mode ONCE and decides everything on that one answer. A
// fixed kernel mode does not make every read of it agree: the parameter can
// be unreadable a moment after it read "Y". Two reads let the first admit
// several portals and the second fall back to "the one staged path is live",
// which skips the other portals and reports success.

func mountedTwoPortalNode(t *testing.T, mn *mockNVMeUtil) (*NodeServer, *csipb.NodeStageVolumeRequest, string, string) {
	t.Helper()
	mm := newMockMountUtil()
	a, b := "127.0.0.1:4420", "127.0.0.1:4421"
	mn.connected[nvmeSubsysNQN] = true
	mn.connectedPaths[mockNVMePathKey(nvmeSubsysNQN, FrontendTransportTCP, a)] = true
	ns := NewNodeServer(NodeConfig{
		NodeID: "node-a", IQNPrefix: "iqn.2026-05.example.v3", NVMeUtil: mn, MountUtil: mm,
		Lookup: &sequenceLookup{targets: []PublishTarget{{
			VolumeID: "v1", ReplicaID: "r1", Protocol: ProtocolNVMe, NVMeAddr: a, NVMeAddrs: []string{a, b},
			NQN: nvmeSubsysNQN, NSID: 1, Multipath: true,
		}}},
		EventReporter: &recordingEventReporter{},
	})
	staging := t.TempDir()
	mm.mounted[staging] = true
	for _, err := range []error{writeTransportFile(staging, transportNVMe), writeVolumeFile(staging, "v1"), writeTargetFile(staging, nvmeSubsysNQN)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	ns.staged["v1"] = &stagedVolumeInfo{nqn: nvmeSubsysNQN, nvmeAddr: a, nvmeAddrs: []string{a}, transport: transportNVMe, stagingPath: staging, replicationFactor: "1"}
	return ns, &csipb.NodeStageVolumeRequest{
		VolumeId:          "v1",
		StagingTargetPath: staging,
		VolumeCapability:  testVolumeCapability(),
		PublishContext:    map[string]string{"protocol": "nvme", "nvmeAddr": a, "nqn": nvmeSubsysNQN, "stage2_multipath": "true"},
		VolumeContext:     map[string]string{"replicationFactor": "1", "stage2_multipath": "true"},
	}, a, b
}

// Two portals requested, only the first live. The mode reads "on", and any
// later read would not: the reconcile must still act on the second portal.
func TestMountedNVMeReconcileReadsTheNativeMultipathModeOnce(t *testing.T) {
	for name, second := range map[string]nativeMultipathAnswer{
		"a second read would say off":     {native: false},
		"a second read would be an error": {err: errors.New("read multipath: input/output error")},
	} {
		t.Run(name, func(t *testing.T) {
			mn := newMockNVMeUtil()
			mn.nativeMultipathAnswers = []nativeMultipathAnswer{{native: true}, second, second, second}
			ns, req, _, b := mountedTwoPortalNode(t, mn)

			_, err := ns.NodeStageVolume(context.Background(), req)
			if mn.nativeMultipathAsked != 1 {
				t.Errorf("the mode was read %d times in one pass, want once", mn.nativeMultipathAsked)
			}
			checked := false
			for _, call := range mn.calls {
				checked = checked || strings.HasPrefix(call, "ispathconnected:"+b+":") || strings.HasPrefix(call, "connect:"+b+":")
			}
			if !checked {
				t.Errorf("the second requested portal %s was never checked (err=%v, calls=%v)", b, err, mn.calls)
			}
			if err != nil {
				t.Errorf("NodeStageVolume (mounted): %v", err)
			}
		})
	}
}

// When the one read does not establish the mode, two portals are refused
// before anything is connected, disconnected or listed.
func TestMountedNVMeReconcileRefusesSeveralPortalsOnAnUnknownMode(t *testing.T) {
	for name, first := range map[string]nativeMultipathAnswer{
		"the read is an error, a second would say on": {err: errors.New("the nvme_core kernel module is not loaded")},
		"the read says off, a second would say on":    {native: false},
	} {
		t.Run(name, func(t *testing.T) {
			mn := newMockNVMeUtil()
			mn.nativeMultipathAnswers = []nativeMultipathAnswer{first, {native: true}, {native: true}}
			ns, req, _, _ := mountedTwoPortalNode(t, mn)

			_, err := ns.NodeStageVolume(context.Background(), req)
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("NodeStageVolume (mounted): %v, want FailedPrecondition", err)
			}
			if mn.nativeMultipathAsked != 1 {
				t.Errorf("the mode was read %d times in one pass, want once", mn.nativeMultipathAsked)
			}
			for _, call := range mn.calls {
				if strings.HasPrefix(call, "connect:") || strings.HasPrefix(call, "disconnect") {
					t.Errorf("the refused reconcile changed a path: %v", mn.calls)
				}
			}
		})
	}
}
