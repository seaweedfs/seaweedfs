package csi

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func TestParseISCSIMultipathDeviceForIQN_UsesRawDeviceMembership(t *testing.T) {
	out := `mpatha (36001405f7d3f3e5a) dm-0 LIO-ORG,sw-block
size=1G features='1 queue_if_no_path' hwhandler='1 alua' wp=rw
|-+- policy='service-time 0' prio=50 status=active
| ` + "`" + `- 5:0:0:0 sdb 8:16 active ready running
` + "`" + `-+- policy='service-time 0' prio=10 status=enabled
  ` + "`" + `- 6:0:0:0 sdc 8:32 active ready running
`

	dev, paths, err := parseISCSIMultipathDeviceForIQN(out, "iqn.2026-05.io.seaweedfs:v1", map[string]struct{}{
		"sdb": {},
		"sdc": {},
	})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if dev != "/dev/mapper/mpatha" || paths != 2 {
		t.Fatalf("dev=%q paths=%d", dev, paths)
	}
}

func TestParseISCSIMultipathDeviceForIQN_FallsBackToIQNLine(t *testing.T) {
	out := `mpathz (iqn.2026-05.io.seaweedfs:v1) dm-1 LIO-ORG,sw-block
` + "`" + `- 7:0:0:0 sdd 8:48 active ready running
`

	dev, paths, err := parseISCSIMultipathDeviceForIQN(out, "iqn.2026-05.io.seaweedfs:v1", nil)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if dev != "/dev/mapper/mpathz" || paths != 1 {
		t.Fatalf("dev=%q paths=%d", dev, paths)
	}
}

func TestParseISCSIMultipathDeviceForIQN_IgnoresUnrelatedMaps(t *testing.T) {
	out := `mpatha (36001405f7d3f3e5a) dm-0 LIO-ORG,sw-block
` + "`" + `- 5:0:0:0 sdb 8:16 active ready running
`

	dev, paths, err := parseISCSIMultipathDeviceForIQN(out, "iqn.2026-05.io.seaweedfs:v1", map[string]struct{}{
		"sdc": {},
	})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if dev != "" || paths != 0 {
		t.Fatalf("dev=%q paths=%d want empty", dev, paths)
	}
}

func TestNVMeSubsystemHasPathRequiresTargetAddressNotSourceAddress(t *testing.T) {
	doc := map[string]any{
		"Subsystems": []any{
			map[string]any{
				"NQN": "nqn.2026-05.io.seaweedfs:v1",
				"Paths": []any{
					map[string]any{
						"Address":   "traddr=192.168.1.181,trsvcid=4420,src_addr=192.168.1.184",
						"State":     "live",
						"Transport": "tcp",
					},
				},
			},
		},
	}
	if !nvmeSubsystemHasPath(doc, "nqn.2026-05.io.seaweedfs:v1", FrontendTransportTCP, "192.168.1.181:4420") {
		t.Fatal("expected exact traddr/trsvcid path to match")
	}
	if nvmeSubsystemHasPath(doc, "nqn.2026-05.io.seaweedfs:v1", FrontendTransportTCP, "192.168.1.184:4420") {
		t.Fatal("src_addr must not satisfy requested target traddr")
	}
	if nvmeSubsystemHasPath(doc, "nqn.2026-05.io.seaweedfs:v1", FrontendTransportRDMA, "192.168.1.181:4420") {
		t.Fatal("TCP path must not satisfy requested RDMA transport")
	}
	doc["Subsystems"].([]any)[0].(map[string]any)["Paths"].([]any)[0].(map[string]any)["State"] = "reconnecting"
	if nvmeSubsystemHasPath(doc, "nqn.2026-05.io.seaweedfs:v1", FrontendTransportTCP, "192.168.1.181:4420") {
		t.Fatal("reconnecting path must not satisfy a live-path check")
	}
}

func TestNVMeSubsystemPathsReturnsAddressAndController(t *testing.T) {
	doc := map[string]any{
		"Subsystems": []any{
			map[string]any{
				"NQN": "nqn.2026-05.io.seaweedfs:v1",
				"Paths": []any{
					map[string]any{
						"Name":      "nvme2",
						"Address":   "traddr=192.168.1.181,trsvcid=4420,src_addr=192.168.1.184",
						"State":     "live",
						"Transport": "tcp",
					},
					map[string]any{
						"Controller": "/dev/nvme3",
						"Address":    "traddr=192.168.1.184,trsvcid=4520",
						"State":      "live",
						"Transport":  "rdma",
					},
				},
			},
			map[string]any{
				"NQN": "nqn.2026-05.io.seaweedfs:other",
				"Paths": []any{
					map[string]any{
						"Name":      "nvme9",
						"Address":   "traddr=192.168.1.199,trsvcid=4420",
						"State":     "live",
						"Transport": "tcp",
					},
				},
			},
		},
	}

	paths := nvmeSubsystemPaths(doc, "nqn.2026-05.io.seaweedfs:v1")
	if len(paths) != 2 {
		t.Fatalf("paths=%+v", paths)
	}
	if paths[0].Addr != "192.168.1.181:4420" || paths[0].Controller != "/dev/nvme2" || paths[0].Transport != FrontendTransportTCP {
		t.Fatalf("path[0]=%+v", paths[0])
	}
	if paths[1].Addr != "192.168.1.184:4520" || paths[1].Controller != "/dev/nvme3" || paths[1].Transport != FrontendTransportRDMA {
		t.Fatalf("path[1]=%+v", paths[1])
	}
}

func TestNVMeConnectAlreadyConnectedIsIdempotentSuccess(t *testing.T) {
	for _, out := range []string{
		"Failed to write to /dev/nvme-fabrics: Already connected\n",
		"nvme connect: already connected",
	} {
		if !nvmeConnectAlreadyConnected(out) {
			t.Fatalf("output not recognized: %q", out)
		}
	}
	if nvmeConnectAlreadyConnected("connection refused") {
		t.Fatal("unrelated connect failure must not be ignored")
	}
}

// mountedAt is the real IsMounted check: mounted only when mountinfo lists
// the resolved target; a missing target is not mounted; an unreadable
// mountinfo is an error, never "not mounted". A target whose path cannot be
// resolved is an error too, and is mounted when mountinfo lists it.
func TestMountedAtReadsMountinfo(t *testing.T) {
	dir := t.TempDir()
	staging := filepath.Join(dir, "staging dir")
	other := filepath.Join(dir, "other")
	for _, d := range []string{staging, other} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	resolved, err := filepath.EvalSymlinks(staging)
	if err != nil {
		t.Fatal(err)
	}
	// Links to themselves stand for the mount points of a filesystem that has
	// shut down: both cannot be resolved, whoever asks.
	dead, unknown := filepath.Join(dir, "dead"), filepath.Join(dir, "unknown")
	for _, link := range []string{dead, unknown} {
		if err := os.Symlink(link, link); err != nil {
			t.Fatal(err)
		}
	}
	mountinfo := filepath.Join(dir, "mountinfo")
	line := "36 25 8:17 / " + strings.ReplaceAll(filepath.Clean(resolved), " ", `\040`) + " rw,relatime shared:1 - ext4 /dev/sdb1 rw\n"
	line += "37 25 8:33 / " + strings.ReplaceAll(filepath.Join(filepath.Dir(resolved), "dead"), " ", `\040`) + " rw,relatime shared:2 - xfs /dev/sdc rw\n"
	if err := os.WriteFile(mountinfo, []byte("25 1 0:21 / /proc rw - proc proc rw\n"+line), 0o644); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name, mountinfo, target string
		mounted, wantErr        bool
	}{
		{"listed", mountinfo, staging, true, false},
		{"not listed", mountinfo, other, false, false},
		{"missing target", mountinfo, filepath.Join(dir, "gone"), false, false},
		{"unreadable mountinfo", filepath.Join(dir, "no-mountinfo"), staging, false, true},
		{"listed, and its path cannot be resolved", mountinfo, dead, true, true},
		{"listed with a trailing slash, and its path cannot be resolved", mountinfo, dead + "/", true, true},
		{"not listed, and its path cannot be resolved", mountinfo, unknown, false, true},
		{"unreadable mountinfo, and its path cannot be resolved", filepath.Join(dir, "no-mountinfo"), dead, false, true},
		{"its directory cannot be resolved", mountinfo, filepath.Join(unknown, "mount"), false, true},
	}
	for _, c := range cases {
		mounted, err := mountedAt(c.mountinfo, c.target)
		if mounted != c.mounted || (err != nil) != c.wantErr {
			t.Errorf("%s: mounted=%v err=%v, want mounted=%v error=%v", c.name, mounted, err, c.mounted, c.wantErr)
		}
	}
}

// deviceMountPoints matches a device and its partitions by major:minor in
// mountinfo; an unreadable device is an error, never "not mounted".
func TestDeviceMountPointsReadsSysfsAndMountinfo(t *testing.T) {
	sys := t.TempDir()
	mk := func(dir, dev string) {
		if err := os.MkdirAll(filepath.Join(dir, "holders"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "dev"), []byte(dev+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	mk(filepath.Join(sys, "sdb"), "8:16")
	mk(filepath.Join(sys, "sdb", "sdb1"), "8:17")
	if err := os.WriteFile(filepath.Join(sys, "sdb", "sdb1", "partition"), []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mk(filepath.Join(sys, "sdc"), "8:32")
	mountinfo := "22 1 8:17 / /var/lib/kubelet/staging\\040a rw - ext4 /dev/sdb1 rw\n25 1 0:21 / /proc rw - proc proc rw\n"
	if got, err := deviceMountPoints(sys, "sdb", mountinfo); err != nil || len(got) != 1 || got[0] != "/var/lib/kubelet/staging a" {
		t.Errorf("sdb: %v %v, want its partition's mount point", got, err)
	}
	if got, err := deviceMountPoints(sys, "sdc", mountinfo); err != nil || len(got) != 0 {
		t.Errorf("sdc: %v %v, want none", got, err)
	}
	if _, err := deviceMountPoints(sys, "sdd", mountinfo); err == nil {
		t.Error("an unreadable device must be an error")
	}
}

// A partition whose marker cannot be looked up (an error other than "does not
// exist") is not skipped: deviceMountPoints reports the error instead of
// leaving out a partition that may be mounted.
func TestDeviceMountPointsReportsAPartitionLookupError(t *testing.T) {
	sys := t.TempDir()
	for dir, dev := range map[string]string{filepath.Join(sys, "sdb"): "8:16", filepath.Join(sys, "sdb", "sdb1"): "8:17"} {
		if err := os.MkdirAll(filepath.Join(dir, "holders"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "dev"), []byte(dev+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	saved := statPartitionMarker
	defer func() { statPartitionMarker = saved }()
	statPartitionMarker = func(string) (os.FileInfo, error) { return nil, syscall.EIO }
	mountinfo := "22 1 8:17 / /var/lib/kubelet/staging-a rw - ext4 /dev/sdb1 rw\n"
	if got, err := deviceMountPoints(sys, "sdb", mountinfo); err == nil {
		t.Fatalf("partition lookup failed but deviceMountPoints returned %v, nil", got)
	}
}

// A device (or partition) held by another block device, such as a device
// mapper map that may itself be mounted, is not proven unmounted by its own
// major:minor: deviceMountPoints reports it as an error.
func TestDeviceMountPointsReportsAHeldDevice(t *testing.T) {
	for _, held := range []string{"sdb", "sdb1"} {
		sys := t.TempDir()
		for dir, dev := range map[string]string{filepath.Join(sys, "sdb"): "8:16", filepath.Join(sys, "sdb", "sdb1"): "8:17"} {
			if err := os.MkdirAll(filepath.Join(dir, "holders"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "dev"), []byte(dev+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(sys, "sdb", "sdb1", "partition"), []byte("1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join(sys, "sdb")
		if held == "sdb1" {
			dir = filepath.Join(dir, "sdb1")
		}
		if err := os.MkdirAll(filepath.Join(dir, "holders", "dm-0"), 0o755); err != nil {
			t.Fatal(err)
		}
		mountinfo := "22 1 253:0 / /var/lib/kubelet/staging-a rw - ext4 /dev/mapper/x rw\n"
		if got, err := deviceMountPoints(sys, "sdb", mountinfo); err == nil {
			t.Errorf("%s held by dm-0: deviceMountPoints returned %v, nil", held, got)
		}
	}
}
