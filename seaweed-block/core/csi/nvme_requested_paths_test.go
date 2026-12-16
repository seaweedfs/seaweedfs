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

// INV-CSI-NVME-PORTALS-NEED-MULTIPATH-001 and
// INV-CSI-NVME-MOUNTED-PATH-FIXED-001, judged on what was REQUESTED: what sysfs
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

// The rule counts only single-replica portals. A replicated volume stages
// one path: with one portal it stages with native multipath off, and with
// several it is refused by the rule that was there before this one
// (refuseMultipathForReplicated), with the same answer in both modes and
// before the mode is even read.
func TestReplicatedNVMeStageDoesNotMeetTheNativeMultipathRule(t *testing.T) {
	stage := func(off bool, publish map[string]string) (*mockNVMeUtil, error) {
		mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
		mn.nativeMultipathOff = off
		_, err := newTestNodeWithNVMe(mi, mn, mm).NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
			VolumeId:          "v1",
			StagingTargetPath: t.TempDir(),
			VolumeCapability:  testVolumeCapability(),
			VolumeContext:     map[string]string{"replicationFactor": "2"},
			PublishContext:    publish,
		})
		return mn, err
	}
	one := map[string]string{"protocol": "nvme", "nvmeAddr": "127.0.0.1:4420", "nqn": nvmeSubsysNQN}
	mn, err := stage(true, one)
	if err != nil {
		t.Fatalf("a replicated volume with one portal and native multipath off: %v, want it staged", err)
	}
	if c := connectCalls(mn.calls); len(c) != 1 || mn.nativeMultipathAsked != 0 {
		t.Fatalf("connect calls %v, mode read %d times; want its one path and no read of the mode", c, mn.nativeMultipathAsked)
	}

	two := map[string]string{"protocol": "nvme", "nvmeAddrs": "127.0.0.1:4420,127.0.0.1:4421", "nqn": nvmeSubsysNQN}
	var answers []string
	for _, off := range []bool{false, true} {
		mn, err := stage(off, two)
		if status.Code(err) != codes.FailedPrecondition || strings.Contains(err.Error(), "nvme_core.multipath") {
			t.Fatalf("a replicated volume with two portals (native multipath off=%t): %v, want the replicated-multipath refusal", off, err)
		}
		if c := connectCalls(mn.calls); len(c) != 0 || mn.nativeMultipathAsked != 0 {
			t.Fatalf("native multipath off=%t: connect calls %v, mode read %d times; want neither", off, c, mn.nativeMultipathAsked)
		}
		answers = append(answers, err.Error())
	}
	if answers[0] != answers[1] || answers[0] != refuseMultipathForReplicated("2").Error() {
		t.Fatalf("the answers differ by mode or from the rule's own: %q / %q", answers[0], answers[1])
	}
}

// Without native NVMe multipath the mount is on the block device of the path
// the volume was staged over. A new path is another device, and dropping the
// staged path takes the mounted device away. So the mounted reconcile neither
// connects nor disconnects in that mode: it admits only the one requested
// portal as the volume's sole live path, and otherwise asks for a restage.
func TestMountedNVMeReconcileWithoutNativeMultipathChangesNoPath(t *testing.T) {
	a, b := "127.0.0.1:4420", "127.0.0.1:4421"
	for name, tc := range map[string]struct {
		set       func(*mockNVMeUtil)
		connected []string // portals with a live path before the reconcile
		desired   string   // the one portal the master now publishes
		refused   bool
	}{
		"the staged path, live, still published":      {func(m *mockNVMeUtil) { m.nativeMultipathOff = true }, []string{a}, a, false},
		"another portal is published now":             {func(m *mockNVMeUtil) { m.nativeMultipathOff = true }, []string{a}, b, true},
		"the staged path is gone":                     {func(m *mockNVMeUtil) { m.nativeMultipathOff = true }, nil, a, true},
		"a second path beside the staged one":         {func(m *mockNVMeUtil) { m.nativeMultipathOff = true }, []string{a, b}, a, true},
		"another portal is published, mode not known": {func(m *mockNVMeUtil) { m.nativeMultipathErr = errors.New("cannot read the parameter") }, []string{a}, b, true},
		"the staged path, live, mode not known":       {func(m *mockNVMeUtil) { m.nativeMultipathErr = errors.New("cannot read the parameter") }, []string{a}, a, false},
	} {
		t.Run(name, func(t *testing.T) {
			mn, mm := newMockNVMeUtil(), newMockMountUtil()
			tc.set(mn)
			mn.connected[nvmeSubsysNQN] = len(tc.connected) > 0
			for _, addr := range tc.connected {
				mn.connectedPaths[mockNVMePathKey(nvmeSubsysNQN, FrontendTransportTCP, addr)] = true
			}
			ns := NewNodeServer(NodeConfig{
				NodeID: "node-a", IQNPrefix: "iqn.2026-05.example.v3", NVMeUtil: mn, MountUtil: mm,
				Lookup: &sequenceLookup{targets: []PublishTarget{{
					VolumeID: "v1", ReplicaID: "r1", Protocol: ProtocolNVMe, NVMeAddr: tc.desired, NVMeAddrs: []string{tc.desired}, NQN: nvmeSubsysNQN, NSID: 1,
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
			before := &stagedVolumeInfo{nqn: nvmeSubsysNQN, nvmeAddr: a, nvmeAddrs: []string{a}, transport: transportNVMe, stagingPath: staging, replicationFactor: "1"}
			ns.staged["v1"] = before

			_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
				VolumeId:          "v1",
				StagingTargetPath: staging,
				VolumeCapability:  testVolumeCapability(),
				PublishContext:    map[string]string{"protocol": "nvme", "nvmeAddr": a, "nqn": nvmeSubsysNQN},
				VolumeContext:     map[string]string{"replicationFactor": "1"},
			})
			for _, call := range mn.calls {
				if strings.HasPrefix(call, "connect:") || strings.HasPrefix(call, "disconnect") {
					t.Fatalf("the reconcile changed a path without native multipath: %v (err=%v)", mn.calls, err)
				}
			}
			if tc.refused {
				if status.Code(err) != codes.FailedPrecondition {
					t.Fatalf("NodeStageVolume (mounted): %v, want FailedPrecondition", err)
				}
				for _, want := range []string{"unstage and restage", "nothing was connected or disconnected"} {
					if !strings.Contains(err.Error(), want) {
						t.Fatalf("the refusal does not say %q: %v", want, err)
					}
				}
				if ns.staged["v1"] != before {
					t.Fatalf("the staged record was rewritten after the refusal: %+v", ns.staged["v1"])
				}
				return
			}
			if err != nil {
				t.Fatalf("NodeStageVolume (mounted) over its unchanged sole path: %v", err)
			}
			if got := ns.staged["v1"]; got == nil || got.nvmeAddr != a || len(got.nvmeAddrs) != 1 {
				t.Fatalf("staged after the admitted reconcile: %+v, want the one portal %s", got, a)
			}
		})
	}
}
