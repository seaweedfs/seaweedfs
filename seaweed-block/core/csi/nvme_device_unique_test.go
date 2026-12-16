package csi

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// INV-CSI-NVME-DEVICE-UNIQUE-001: a volume's NVMe device on a node is exactly
// one block device. These tests run the real helper over a sysfs tree.

// lookupDevice runs GetDeviceByNQN with a short bound: an answer comes on the
// helper's first poll (200 ms); a helper that can only wait ends at the bound.
func lookupDevice(t *testing.T, entries map[string]string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return (&realNVMeUtil{sysRoot: plainSysfs(t, entries)}).GetDeviceByNQN(ctx, nvmeSubsysNQN)
}

func refusedNaming(t *testing.T, what, device string, err error, names ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: returned %q, want a refusal", what, device)
	}
	if device != "" {
		t.Fatalf("%s: returned %q with err=%v, want no device", what, device, err)
	}
	for _, n := range names {
		if !strings.Contains(err.Error(), n) {
			t.Fatalf("%s: the refusal does not name %q: %v", what, n, err)
		}
	}
}

// Controls: one path and one device is found with native multipath off, and
// two paths with one head are found with it on.
func TestNVMeDeviceOfOnePathOrOneHeadIsFound(t *testing.T) {
	for name, entries := range map[string]map[string]string{
		"multipath off, one path": {
			"module/nvme_core/parameters/multipath": "N\n",
			"class/nvme/nvme0/subsysnqn":            nvmeSubsysNQN + "\n",
			"block/nvme0n1/device/subsysnqn":        nvmeSubsysNQN + "\n",
			"class/nvme/nvme1/subsysnqn":            otherNQN + "\n",
			"block/nvme1n1/device/subsysnqn":        otherNQN + "\n",
		},
		"multipath on, two paths, one head": {
			"module/nvme_core/parameters/multipath": "Y\n",
			"class/nvme/nvme0/subsysnqn":            nvmeSubsysNQN + "\n",
			"class/nvme/nvme1/subsysnqn":            nvmeSubsysNQN + "\n",
			"block/nvme0n1/device/subsysnqn":        nvmeSubsysNQN + "\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			device, err := lookupDevice(t, entries)
			if want := filepath.Join("/dev", "nvme0n1"); err != nil || device != want {
				t.Fatalf("device %q err=%v, want %q", device, err, want)
			}
		})
	}
}

// Two paths with native multipath off are two block devices of the same
// namespace: staging one leaves the other an unmounted alias of a mounted
// disk. Refused, naming both.
func TestNVMeDeviceRefusedWhenTwoDevicesShareTheNQN(t *testing.T) {
	device, err := lookupDevice(t, map[string]string{
		"module/nvme_core/parameters/multipath": "N\n",
		"class/nvme/nvme0/subsysnqn":            nvmeSubsysNQN + "\n",
		"class/nvme/nvme1/subsysnqn":            nvmeSubsysNQN + "\n",
		"block/nvme0n1/device/subsysnqn":        nvmeSubsysNQN + "\n",
		"block/nvme1n1/device/subsysnqn":        nvmeSubsysNQN + "\n",
	})
	refusedNaming(t, "two devices of one NQN", device, err, "nvme0", "nvme1", "nvme_core.multipath=Y", "single path")
}

// The second path's namespace may not have appeared yet. Two controllers of
// the NQN with native multipath off are refused whatever the devices show.
func TestNVMeDeviceRefusedWhenTwoPathsHaveNoNativeMultipath(t *testing.T) {
	device, err := lookupDevice(t, map[string]string{
		"module/nvme_core/parameters/multipath": "N\n",
		"class/nvme/nvme0/subsysnqn":            nvmeSubsysNQN + "\n",
		"class/nvme/nvme1/subsysnqn":            nvmeSubsysNQN + "\n",
		"block/nvme0n1/device/subsysnqn":        nvmeSubsysNQN + "\n",
	})
	refusedNaming(t, "two paths, one device so far", device, err, "nvme0", "nvme1", "nvme_core.multipath=Y", "single path")
}

// With native multipath on, two namespace devices of one NQN are refused too.
func TestNVMeDeviceRefusedWhenTwoHeadsShareTheNQN(t *testing.T) {
	device, err := lookupDevice(t, map[string]string{
		"module/nvme_core/parameters/multipath": "Y\n",
		"class/nvme/nvme0/subsysnqn":            nvmeSubsysNQN + "\n",
		"block/nvme0n1/device/subsysnqn":        nvmeSubsysNQN + "\n",
		"block/nvme0n2/device/subsysnqn":        nvmeSubsysNQN + "\n",
	})
	refusedNaming(t, "two heads of one NQN", device, err, "nvme0n1", "nvme0n2")
}

// A namespace whose subsystem cannot be read may be the volume's second
// device: nothing is returned while it cannot be read.
func TestNVMeDeviceNotReturnedBesideAnUnreadableNamespace(t *testing.T) {
	device, err := lookupDevice(t, map[string]string{
		"module/nvme_core/parameters/multipath": "N\n",
		"class/nvme/nvme0/subsysnqn":            nvmeSubsysNQN + "\n",
		"block/nvme0n1/device/subsysnqn":        nvmeSubsysNQN + "\n",
		"block/nvme1n1/device/subsysnqn/":       "/", // a directory: the read fails
	})
	refusedNaming(t, "an unreadable namespace beside the volume's", device, err)
}

// The same for a controller whose subsystem cannot be read: it may be the
// volume's second path.
func TestNVMeDeviceNotReturnedBesideAnUnreadableController(t *testing.T) {
	device, err := lookupDevice(t, map[string]string{
		"module/nvme_core/parameters/multipath": "N\n",
		"class/nvme/nvme0/subsysnqn":            nvmeSubsysNQN + "\n",
		"class/nvme/nvme1/subsysnqn/":           "/", // a directory: the read fails
		"block/nvme0n1/device/subsysnqn":        nvmeSubsysNQN + "\n",
	})
	refusedNaming(t, "an unreadable controller beside the volume's", device, err, "nvme1")
}

// The stage answers the refusal as FailedPrecondition, formats and mounts
// nothing and records no staging. A single-replica volume's stage takes back
// the path it connected; a replicated volume's stage never disconnects
// anything (INV-CSI-ONE-STAGING-PATH-PER-REPLICATED-VOLUME-001), and a
// missing replicationFactor counts as replicated.
func TestNodeStageRefusesAVolumeWithSeveralNVMeDevices(t *testing.T) {
	for name, tc := range map[string]struct {
		replicationFactor string
		pathKept          bool
	}{
		"single replica":            {"1", false},
		"replication factor absent": {"", true},
	} {
		t.Run(name, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			mn.getDeviceErr = &nvmeDeviceNotUniqueError{nqn: nvmeSubsysNQN, what: "block devices", names: []string{"/dev/nvme0n1", "/dev/nvme1n1"}}
			ns := newTestNodeWithNVMe(mi, mn, mm)
			volume := map[string]string{}
			if tc.replicationFactor != "" {
				volume["replicationFactor"] = tc.replicationFactor
			}
			_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
				VolumeId:          "v1",
				StagingTargetPath: t.TempDir(),
				VolumeCapability:  testVolumeCapability(),
				VolumeContext:     volume,
				PublishContext:    map[string]string{"protocol": "nvme", "nvmeAddr": "127.0.0.1:4420", "nqn": nvmeSubsysNQN},
			})
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("NodeStageVolume: %v, want FailedPrecondition", err)
			}
			for _, want := range []string{"/dev/nvme0n1", "/dev/nvme1n1", "nvme_core.multipath=Y", "single path", "nothing was formatted or mounted"} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("the refusal does not say %q: %v", want, err)
				}
			}
			for _, call := range mm.calls {
				if strings.HasPrefix(call, "formatandmount:") || strings.HasPrefix(call, "bindmount:") {
					t.Fatalf("a mount after the refusal: %v", mm.calls)
				}
			}
			if ns.staged["v1"] != nil {
				t.Fatalf("a staging was recorded after the refusal: %+v", ns.staged["v1"])
			}
			if kept := len(mn.connectedPaths) != 0; kept != tc.pathKept {
				t.Fatalf("path kept=%t, want %t (connected %v, calls %v)", kept, tc.pathKept, mn.connectedPaths, mn.calls)
			}
		})
	}
}
