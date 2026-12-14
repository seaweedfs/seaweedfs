package csi

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
)

// With no retained state and no record, NodeUnstage uses the target derived
// from the volume id.
func TestUnstageWithoutARecordUsesTheDerivedTarget(t *testing.T) {
	const otherNQN = "nqn.2026-05.io.seaweedfs:v2"
	mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	ns := newTestNodeWithNVMe(mi, mn, mm)
	staging := t.TempDir()
	mm.mounted[staging] = true
	mn.connected[otherNQN] = true
	// The volume root holds unrelated files.
	for name, value := range map[string]string{transportFile: transportNVMe, volumeFile: "v1", targetFile: otherNQN} {
		if err := os.WriteFile(filepath.Join(staging, name), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	_, _ = ns.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "v1", StagingTargetPath: staging})
	calls := append(append([]string(nil), mi.calls...), mn.calls...)
	for _, call := range calls {
		if strings.Contains(call, otherNQN) {
			t.Fatalf("unstage of v1 used a target other than its own: %v", calls)
		}
	}
}

// A fresh stage writes no files into the staging root.
func TestFreshStageWritesNoFilesToTheStagingRoot(t *testing.T) {
	for name, pub := range map[string]map[string]string{
		"iscsi": {"iqn": "iqn.2026-05.example.v3:v1", "iscsiAddr": "127.0.0.1:3260"},
		"nvme":  {"protocol": "nvme", "nvmeAddr": "127.0.0.1:4420", "nqn": "nqn.2026-05.io.seaweedfs:v1"},
	} {
		t.Run(name, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			ns := newTestNodeWithNVMe(mi, mn, mm)
			staging := t.TempDir()
			if _, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
				VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(), PublishContext: pub,
			}); err != nil {
				t.Fatalf("stage: %v", err)
			}
			entries, err := os.ReadDir(staging)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, e := range entries {
				names = append(names, e.Name())
			}
			if len(names) != 0 {
				t.Fatalf("staging root holds %v after a fresh stage, want nothing", names)
			}
		})
	}
}
