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

// INV-CSI-NVME-DEVICE-UNIQUE-001, judged on what was REQUESTED: what sysfs
// shows at one instant is not what was configured. A path that vanishes
// before the scan would pass a count of visible devices and come back later
// as a second block device of the mounted disk.

func connectCalls(calls []string) []string {
	var out []string
	for _, c := range calls {
		if strings.HasPrefix(c, "connect:") {
			out = append(out, c)
		}
	}
	return out
}

// A fresh stage asking for two portals without native NVMe multipath (off,
// or not known) is refused before it connects anything, although the
// kernel would show one device.
func TestNodeStageRefusesSeveralNVMePortalsWithoutNativeMultipath(t *testing.T) {
	for name, set := range map[string]func(*mockNVMeUtil){
		"native multipath off":     func(m *mockNVMeUtil) { m.nativeMultipathOff = true },
		"native multipath unknown": func(m *mockNVMeUtil) { m.nativeMultipathErr = errors.New("cannot read the parameter") },
	} {
		t.Run(name, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			set(mn)
			ns := newTestNodeWithNVMe(mi, mn, mm)
			_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
				VolumeId:          "v1",
				StagingTargetPath: t.TempDir(),
				VolumeCapability:  testVolumeCapability(),
				VolumeContext:     map[string]string{"replicationFactor": "1"},
				PublishContext:    map[string]string{"protocol": "nvme", "nvmeAddrs": "127.0.0.1:4420,127.0.0.1:4421", "nqn": nvmeSubsysNQN},
			})
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("NodeStageVolume: %v, want FailedPrecondition", err)
			}
			for _, want := range []string{"127.0.0.1:4420", "127.0.0.1:4421", "nvme_core.multipath=Y", "nothing was connected"} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("the refusal does not say %q: %v", want, err)
				}
			}
			if c := connectCalls(mn.calls); len(c) != 0 {
				t.Fatalf("connected before the refusal: %v", c)
			}
			if len(mm.calls) != 0 || ns.staged["v1"] != nil {
				t.Fatalf("mount calls %v, staged %+v after the refusal", mm.calls, ns.staged["v1"])
			}
		})
	}
}

// Control: one portal needs no native multipath.
func TestNodeStageOfOneNVMePortalDoesNotNeedNativeMultipath(t *testing.T) {
	mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	mn.nativeMultipathOff = true
	ns := newTestNodeWithNVMe(mi, mn, mm)
	if _, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId:          "v1",
		StagingTargetPath: t.TempDir(),
		VolumeCapability:  testVolumeCapability(),
		VolumeContext:     map[string]string{"replicationFactor": "1"},
		PublishContext:    map[string]string{"protocol": "nvme", "nvmeAddr": "127.0.0.1:4420", "nqn": nvmeSubsysNQN},
	}); err != nil {
		t.Fatalf("NodeStageVolume with one portal and native multipath off: %v", err)
	}
	if c := connectCalls(mn.calls); len(c) != 1 {
		t.Fatalf("connect calls %v, want the one portal", c)
	}
}

// A mounted volume staged over one portal: when its published target now
// names a second portal and native NVMe multipath is off, the reconcile
// adds no path.
func TestMountedNVMeReconcileAddsNoPathWithoutNativeMultipath(t *testing.T) {
	mn, mm := newMockNVMeUtil(), newMockMountUtil()
	mn.nativeMultipathOff = true
	oldAddr, newAddr := "127.0.0.1:4420", "127.0.0.1:4421"
	mn.connected[nvmeSubsysNQN] = true
	mn.connectedPaths[mockNVMePathKey(nvmeSubsysNQN, FrontendTransportTCP, oldAddr)] = true
	ns := NewNodeServer(NodeConfig{
		NodeID: "node-a", IQNPrefix: "iqn.2026-05.example.v3", NVMeUtil: mn, MountUtil: mm,
		Lookup: &sequenceLookup{targets: []PublishTarget{{
			VolumeID: "v1", ReplicaID: "r1", Protocol: ProtocolNVMe, NVMeAddr: oldAddr, NVMeAddrs: []string{oldAddr, newAddr},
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
	ns.staged["v1"] = &stagedVolumeInfo{nqn: nvmeSubsysNQN, nvmeAddr: oldAddr, nvmeAddrs: []string{oldAddr}, transport: transportNVMe, stagingPath: staging, replicationFactor: "1"}

	_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId:          "v1",
		StagingTargetPath: staging,
		VolumeCapability:  testVolumeCapability(),
		PublishContext:    map[string]string{"protocol": "nvme", "nvmeAddr": oldAddr, "nqn": nvmeSubsysNQN, "stage2_multipath": "true"},
		VolumeContext:     map[string]string{"replicationFactor": "1", "stage2_multipath": "true"},
	})
	if c := connectCalls(mn.calls); len(c) != 0 {
		t.Fatalf("the reconcile connected %v with native multipath off (err=%v)", c, err)
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("NodeStageVolume (mounted): %v, want FailedPrecondition", err)
	}
	for _, call := range mn.calls {
		if strings.HasPrefix(call, "disconnect") {
			t.Fatalf("the refused reconcile disconnected something: %v", mn.calls)
		}
	}
}
