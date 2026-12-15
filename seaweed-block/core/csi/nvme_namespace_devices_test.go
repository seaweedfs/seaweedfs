package csi

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// plainSysfs builds a sysfs tree from relative paths as plain files and
// directories (a value ending in "/" is a directory). It has no symlinks and
// no ':' in a name, so it also runs where fakeSysfs skips.
func plainSysfs(t *testing.T, entries map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for rel, v := range entries {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if strings.HasSuffix(v, "/") {
			if err := os.MkdirAll(p, 0o755); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(v), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

const otherNQN = "nqn.2026-05.io.seaweedfs:other"

// With native NVMe multipath on, a subsystem's class directory lists its
// namespace head; the lookup finds it, and only for the NQN asked for.
func TestNVMeNamespaceDevicesWithNativeMultipathOn(t *testing.T) {
	sys := plainSysfs(t, map[string]string{
		"class/nvme-subsystem/nvme-subsys0/subsysnqn": nvmeSubsysNQN + "\n",
		"class/nvme-subsystem/nvme-subsys0/nvme0/":    "/",
		"class/nvme-subsystem/nvme-subsys0/nvme0n1/":  "/",
		"block/nvme0n1/device/subsysnqn":              nvmeSubsysNQN + "\n",
		"class/nvme-subsystem/nvme-subsys1/subsysnqn": otherNQN + "\n",
		"class/nvme-subsystem/nvme-subsys1/nvme1n1/":  "/",
		"block/nvme1n1/device/subsysnqn":              otherNQN + "\n",
		"block/sda/device/":                           "/",
	})
	want := []string{filepath.Join("/dev", "nvme0n1")}
	got, err := nvmeNamespaceDevices(sys, nvmeSubsysNQN)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("devices of %s: %v err=%v, want %v", nvmeSubsysNQN, got, err, want)
	}
	if got, err := nvmeNamespaceDevices(sys, "nqn.2026-05.io.seaweedfs:absent"); err != nil || len(got) != 0 {
		t.Fatalf("devices of an NQN that is not connected: %v err=%v, want none", got, err)
	}
}
