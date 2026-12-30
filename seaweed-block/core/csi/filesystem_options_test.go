package csi

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
)

func TestCreateVolumeCarriesTheMkfsOptionsToTheStage(t *testing.T) {
	create := func(params map[string]string) map[string]string {
		t.Helper()
		resp, err := NewControllerServerWithProvisioner(&stubLookup{}, &stubProvisioner{}).CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
			Name: "v1", CapacityRange: &csipb.CapacityRange{RequiredBytes: 1 << 30},
			VolumeCapabilities: []*csipb.VolumeCapability{testVolumeCapability()}, Parameters: params,
		})
		if err != nil {
			t.Fatal(err)
		}
		return resp.GetVolume().GetVolumeContext()
	}
	const options = "-m reflink=0 -K"
	if got := create(map[string]string{"sw-block.seaweedfs.com/mkfs-options": options})["mkfsOptions"]; got != options {
		t.Errorf("mkfsOptions in the volume context %q; want %q", got, options)
	}
	if got, ok := create(nil)["mkfsOptions"]; ok {
		t.Errorf("a StorageClass without mkfs options put %q in the volume context", got)
	}
}

func TestStageMakesTheFilesystemTheClaimAsksFor(t *testing.T) {
	node := func() (*NodeServer, *mockMountUtil) {
		mm := newMockMountUtil()
		mi := newMockISCSIUtil()
		mi.getDeviceResult = "/dev/sdb"
		return newTestNodeWithNVMe(mi, newMockNVMeUtil(), mm), mm
	}
	stage := func(t *testing.T, ns *NodeServer, staging string, protocol Protocol, fsType, mkfsOptions string, mountFlags []string) {
		t.Helper()
		publish := map[string]string{"protocol": "iscsi", "iscsiAddr": "127.0.0.1:3260", "iqn": "iqn.2026-05.example.v3:v1"}
		if protocol == ProtocolNVMe {
			publish = map[string]string{"protocol": "nvme", "nvmeAddr": "127.0.0.1:4420", "nqn": "nqn.2026-05.example.v3:v1"}
		}
		volumeContext := map[string]string{"replicationFactor": "1"}
		if mkfsOptions != "" {
			volumeContext["mkfsOptions"] = mkfsOptions
		}
		if _, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
			VolumeId: "v1", StagingTargetPath: staging, PublishContext: publish, VolumeContext: volumeContext,
			VolumeCapability: &csipb.VolumeCapability{
				AccessType: &csipb.VolumeCapability_Mount{Mount: &csipb.VolumeCapability_MountVolume{FsType: fsType, MountFlags: mountFlags}},
				AccessMode: testVolumeCapability().GetAccessMode(),
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, protocol := range []Protocol{ProtocolISCSI, ProtocolNVMe} {
		t.Run(string(protocol), func(t *testing.T) {
			ns, mm := node()
			staging := filepath.Join(t.TempDir(), "staging")
			stage(t, ns, staging, protocol, "xfs", " -m  bigtime=0 ", []string{"noatime", "logbufs=8"})
			if last := mm.calls[len(mm.calls)-1]; !strings.HasPrefix(last, "formatandmount:") || !strings.HasSuffix(last, ":xfs") {
				t.Errorf("last call %q; want an xfs format and mount", last)
			}
			if want := []string{"-m", "bigtime=0"}; !slices.Equal(mm.mkfsOptions, want) {
				t.Errorf("mkfs options %q; want %q", mm.mkfsOptions, want)
			}
			if want := []string{"noatime", "logbufs=8"}; !slices.Equal(mm.mountOptions, want) {
				t.Errorf("mount options %q; want %q", mm.mountOptions, want)
			}
			// Mounted already, a stage with other options changes nothing.
			before := len(mm.calls)
			stage(t, ns, staging, protocol, "xfs", "-f", []string{"ro"})
			if again := mm.calls[before:]; slices.ContainsFunc(again, func(c string) bool { return strings.HasPrefix(c, "formatandmount:") }) {
				t.Errorf("a stage of the mounted volume ran %q", again)
			}
			ns, mm = node()
			stage(t, ns, filepath.Join(t.TempDir(), "staging"), protocol, "", "", nil)
			if last := mm.calls[len(mm.calls)-1]; !strings.HasSuffix(last, ":ext4") || len(mm.mkfsOptions) != 0 || len(mm.mountOptions) != 0 {
				t.Errorf("a claim that asks for nothing: %q, mkfs %q, mount %q; want ext4 with no options", last, mm.mkfsOptions, mm.mountOptions)
			}
		})
	}
}

// The commands are the image's own; here they are stand-ins that write down
// how they were called.
func TestMkfsAndMountRunWithTheirOptions(t *testing.T) {
	bin := t.TempDir()
	calls := filepath.Join(bin, "calls")
	command := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	command("mkfs.xfs", `echo "mkfs.xfs $*" >> "`+calls+`"; case "$*" in *nonsense*) echo "unknown option -m nonsense"; exit 1;; esac`)
	command("mount", `echo "mount $*" >> "`+calls+`"; case "$*" in *nonsense*) echo "bad option"; exit 32;; esac`)
	t.Setenv("PATH", bin)
	device := filepath.Join(bin, "device") // reads empty, as a new volume does
	if err := os.WriteFile(device, make([]byte, 64<<10), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, blkid               string
		mkfsOptions, mountOptions []string
		want, wantErr             string
	}{
		{"a blank device", "exit 2", []string{"-m", "bigtime=0"}, []string{"noatime", "logbufs=8"},
			"mkfs.xfs -m bigtime=0 /dev/x\nmount -t xfs -o noatime,logbufs=8 /dev/x /staging\n", ""},
		{"a blank device, no options", "exit 2", nil, nil,
			"mkfs.xfs /dev/x\nmount -t xfs /dev/x /staging\n", ""},
		{"a device with a filesystem", `echo '/dev/x: TYPE="xfs"'`, []string{"-f"}, []string{"noatime"},
			"mount -t xfs -o noatime /dev/x /staging\n", ""},
		{"a device that blkid cannot read", "echo 'I/O error'; exit 1", []string{"-f"}, nil,
			"", "I/O error"},
		{"an option mkfs does not know", "exit 2", []string{"-m", "nonsense"}, []string{"noatime"},
			"mkfs.xfs -m nonsense /dev/x\n", "unknown option -m nonsense"},
		{"an option mount does not know", "exit 2", nil, []string{"nonsense"},
			"mkfs.xfs /dev/x\nmount -t xfs -o nonsense /dev/x /staging\n", "bad option"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			command("blkid", tc.blkid)
			if err := os.WriteFile(calls, nil, 0o644); err != nil {
				t.Fatal(err)
			}
			err := new(realMountUtil).FormatAndMount(context.Background(), device, "/staging", "xfs", tc.mkfsOptions, tc.mountOptions)
			if (err != nil) != (tc.wantErr != "") || err != nil && !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error %v; want one with %q", err, tc.wantErr)
			}
			got, err := os.ReadFile(calls)
			if err != nil {
				t.Fatal(err)
			}
			if ran := strings.ReplaceAll(string(got), device, "/dev/x"); ran != tc.want {
				t.Errorf("ran\n%swant\n%s", ran, tc.want)
			}
		})
	}
}
