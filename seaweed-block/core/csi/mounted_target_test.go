package csi

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// fakeSysfs builds a sysfs tree under root from relative paths: a value
// ending in "/" is a directory, "->target" a symlink, anything else a file.
func fakeSysfs(t *testing.T, root string, entries map[string]string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("sysfs names hold ':' and need symlinks")
	}
	for rel, v := range entries {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		switch {
		case strings.HasSuffix(v, "/"):
			if err := os.MkdirAll(p, 0o755); err != nil {
				t.Fatal(err)
			}
		case strings.HasPrefix(v, "->"):
			if err := os.Symlink(filepath.Join(root, filepath.FromSlash(strings.TrimPrefix(v, "->"))), p); err != nil {
				t.Skipf("symlinks not available: %v", err)
			}
		default:
			if err := os.WriteFile(p, []byte(v), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func writeMountinfo(t *testing.T, staging string, numbers ...string) string {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(staging)
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	b.WriteString("22 1 0:21 / /proc rw - proc proc rw\n")
	for i, n := range numbers {
		b.WriteString(strings.Join([]string{"3" + string(rune('0'+i)), "1", n, "/", strings.ReplaceAll(resolved, " ", `\040`), "rw", "-", "ext4", "/dev/x", "rw"}, " ") + "\n")
	}
	p := filepath.Join(t.TempDir(), "mountinfo")
	if err := os.WriteFile(p, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

const (
	nvmeSubsysNQN = "nqn.2026-05.io.seaweedfs:v1"
	iscsiIQN      = "iqn.2026-05.example.v3:v1"
)

func TestMountedTargetReadsTheKernelFacts(t *testing.T) {
	for name, tc := range map[string]struct {
		sysfs     map[string]string
		number    string
		transport string
		target    string
	}{
		"nvme native multipath head": {map[string]string{
			"devices/virtual/nvme-subsystem/nvme-subsys0/subsysnqn": nvmeSubsysNQN + "\n",
			"devices/virtual/nvme-subsystem/nvme-subsys0/nvme0n1/":  "/",
			"dev/block/259:0": "->devices/virtual/nvme-subsystem/nvme-subsys0/nvme0n1",
		}, "259:0", transportNVMe, nvmeSubsysNQN},
		"nvme single path, partition": {map[string]string{
			"devices/virtual/nvme-fabrics/ctl/nvme0/subsysnqn":                   nvmeSubsysNQN,
			"devices/virtual/nvme-fabrics/ctl/nvme0/nvme0n1/nvme0n1p1/partition": "1",
			"dev/block/259:1": "->devices/virtual/nvme-fabrics/ctl/nvme0/nvme0n1/nvme0n1p1",
		}, "259:1", transportNVMe, nvmeSubsysNQN},
		"iscsi disk": {map[string]string{
			"devices/platform/host3/session1/iscsi_session/session1/targetname": iscsiIQN + "\n",
			"devices/platform/host3/session1/target3:0:0/3:0:0:1/block/sdb/":    "/",
			"dev/block/8:16": "->devices/platform/host3/session1/target3:0:0/3:0:0:1/block/sdb",
		}, "8:16", transportISCSI, iscsiIQN},
		"dm multipath over two sessions of one target": {map[string]string{
			"devices/platform/host3/session1/iscsi_session/session1/targetname": iscsiIQN,
			"devices/platform/host3/session1/target3:0:0/3:0:0:1/block/sdb/":    "/",
			"devices/platform/host4/session2/iscsi_session/session2/targetname": iscsiIQN,
			"devices/platform/host4/session2/target4:0:0/4:0:0:1/block/sdc/":    "/",
			"devices/virtual/block/dm-0/slaves/sdb":                             "->devices/platform/host3/session1/target3:0:0/3:0:0:1/block/sdb",
			"devices/virtual/block/dm-0/slaves/sdc":                             "->devices/platform/host4/session2/target4:0:0/4:0:0:1/block/sdc",
			"dev/block/253:0":                                                   "->devices/virtual/block/dm-0",
		}, "253:0", transportISCSI, iscsiIQN},
	} {
		t.Run(name, func(t *testing.T) {
			sys, staging := t.TempDir(), t.TempDir()
			fakeSysfs(t, sys, tc.sysfs)
			transport, target, err := mountedTarget(writeMountinfo(t, staging, tc.number), sys, staging)
			if err != nil || transport != tc.transport || target != tc.target {
				t.Fatalf("got %s %q err=%v, want %s %q", transport, target, err, tc.transport, tc.target)
			}
		})
	}
}

// A link to itself stands for the root of a filesystem that has shut down.
func TestMountedTargetOfAFilesystemThatHasShutDown(t *testing.T) {
	sys, staging := t.TempDir(), filepath.Join(t.TempDir(), "staging")
	if err := os.Mkdir(staging, 0o755); err != nil {
		t.Fatal(err)
	}
	mountinfo := writeMountinfo(t, staging, "8:16")
	if err := os.Remove(staging); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(staging, staging); err != nil {
		t.Fatal(err)
	}
	fakeSysfs(t, sys, map[string]string{
		"devices/platform/host3/session1/iscsi_session/session1/targetname": iscsiIQN,
		"devices/platform/host3/session1/target3:0:0/3:0:0:1/block/sdb/":    "/",
		"dev/block/8:16": "->devices/platform/host3/session1/target3:0:0/3:0:0:1/block/sdb",
	})
	if transport, target, err := mountedTarget(mountinfo, sys, staging); err != nil || transport != transportISCSI || target != iscsiIQN {
		t.Fatalf("got %s %q err=%v, want %s %q", transport, target, err, transportISCSI, iscsiIQN)
	}
}

func TestMountedTargetRefusesWhatItCannotProve(t *testing.T) {
	for name, tc := range map[string]struct {
		sysfs   map[string]string
		numbers []string
	}{
		"not mounted":     {map[string]string{}, nil},
		"stacked mounts":  {map[string]string{"dev/block/8:16/": "/"}, []string{"8:16", "8:32"}},
		"no device entry": {map[string]string{}, []string{"8:16"}},
		"neither nvme nor iscsi": {map[string]string{
			"devices/pci0000:00/ata1/host0/target0:0:0/0:0:0:0/block/sda/": "/",
			"dev/block/8:0": "->devices/pci0000:00/ata1/host0/target0:0:0/0:0:0:0/block/sda",
		}, []string{"8:0"}},
		"dm slaves of two targets": {map[string]string{
			"devices/platform/host3/session1/iscsi_session/session1/targetname": iscsiIQN,
			"devices/platform/host3/session1/target3:0:0/3:0:0:1/block/sdb/":    "/",
			"devices/platform/host4/session2/iscsi_session/session2/targetname": "iqn.2026-05.example.v3:v2",
			"devices/platform/host4/session2/target4:0:0/4:0:0:1/block/sdc/":    "/",
			"devices/virtual/block/dm-0/slaves/sdb":                             "->devices/platform/host3/session1/target3:0:0/3:0:0:1/block/sdb",
			"devices/virtual/block/dm-0/slaves/sdc":                             "->devices/platform/host4/session2/target4:0:0/4:0:0:1/block/sdc",
			"dev/block/253:0":                                                   "->devices/virtual/block/dm-0",
		}, []string{"253:0"}},
		"session without a target name": {map[string]string{
			"devices/platform/host3/session1/target3:0:0/3:0:0:1/block/sdb/": "/",
			"dev/block/8:16": "->devices/platform/host3/session1/target3:0:0/3:0:0:1/block/sdb",
		}, []string{"8:16"}},
	} {
		t.Run(name, func(t *testing.T) {
			sys, staging := t.TempDir(), t.TempDir()
			fakeSysfs(t, sys, tc.sysfs)
			if transport, target, err := mountedTarget(writeMountinfo(t, staging, tc.numbers...), sys, staging); err == nil {
				t.Fatalf("got %s %q, want an error", transport, target)
			}
		})
	}
}
