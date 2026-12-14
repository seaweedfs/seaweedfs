package csi

import (
	"context"
	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"os"
	"path/filepath"
	"testing"
)

// One staging path per volume per node for a replicated volume, and a target
// that contradicts its transport: a stage of v1 at an empty path B while v1 is
// still mounted at A (nvme, iscsi), and a mounted retry whose markers say NVMe
// but name an iSCSI target, are refused with A's paths untouched.
func TestStageOfAReplicatedVolumeElsewhereOrWithAContradictoryTargetIsRefused(t *testing.T) {
	for _, kind := range []string{"nvme", "iscsi", "markers"} {
		t.Run(kind, func(t *testing.T) {
			proto := transportNVMe
			if kind == "iscsi" {
				proto = transportISCSI
			}
			ns, mi, mn, mm, a, target := mountedReplicatedFixture(t, proto, "3")
			b := t.TempDir()
			if kind == "markers" {
				b = a
				delete(ns.staged, "v1")
				target = "iqn.2026-05.example.v3:v1"
				if err := writeTargetFile(a, target); err != nil {
					t.Fatal(err)
				}
				if err := writeReplicationFactorFile(a, "3"); err != nil {
					t.Fatal(err)
				}
			}
			mn.connected[target] = true
			mn.connectedPaths[mockNVMePathKey(target, FrontendTransportTCP, "127.0.0.1:4420")] = true
			mi.loggedIn[target+"@127.0.0.1:3260"] = true
			pub := map[string]string{"protocol": proto, "nqn": target, "nvmeAddr": "127.0.0.1:4421"}
			if kind == "iscsi" {
				pub = map[string]string{"protocol": proto, "iqn": target, "iscsiAddr": "127.0.0.1:3261"}
			}
			_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
				VolumeId: "v1", StagingTargetPath: b, VolumeCapability: testVolumeCapability(),
				VolumeContext: map[string]string{"replicationFactor": "3"}, PublishContext: pub})
			t.Logf("A mounted=%v result=%v nvme=%v iscsi=%v", mm.mounted[a], err, mn.calls, mi.calls)
			if status.Code(err) != codes.FailedPrecondition {
				t.Error("expected refusal")
			}
			assertNoPathChange(t, append(mi.calls, mn.calls...))
		})
	}
}

// Control: a retained record of another staging path that is proven
// unmounted does not block a fresh stage at the new path.
func TestStageOfAReplicatedVolumeAtANewPathAfterTheOldOneIsUnmounted(t *testing.T) {
	ns, _, mn, mm, a, nqn := mountedReplicatedFixture(t, transportNVMe, "3")
	mm.mounted[a] = false
	b := t.TempDir()
	_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId: "v1", StagingTargetPath: b, VolumeCapability: testVolumeCapability(),
		VolumeContext:  map[string]string{"replicationFactor": "3"},
		PublishContext: map[string]string{"protocol": transportNVMe, "nqn": nqn, "nvmeAddr": "127.0.0.1:4421"}})
	if err != nil {
		t.Fatalf("stage at a new path after the old one is unmounted: %v (calls %v)", err, mn.calls)
	}
	if !mm.mounted[b] {
		t.Fatal("the new staging path is not mounted")
	}
}

// After a node-plugin restart nothing in memory names A, but A is still
// mounted: a fresh stage of the replicated volume at B finds A's sessions or
// paths for the same target and, since the device behind them is mounted,
// refuses with nothing logged out or disconnected.
func TestStageAfterAPluginRestartDoesNotDropThePathsOfAStillMountedStage(t *testing.T) {
	for _, proto := range []string{transportNVMe, transportISCSI} {
		t.Run(proto, func(t *testing.T) {
			ns, mi, mn, mm, _, target := mountedReplicatedFixture(t, proto, "3")
			delete(ns.staged, "v1") // the plugin restarted
			mn.connected[target] = true
			mn.connectedPaths[mockNVMePathKey(target, FrontendTransportTCP, "127.0.0.1:4420")] = true
			mi.loggedIn[target+"@127.0.0.1:3260"] = true
			mm.devicesInUse = map[string]bool{}
			devs, _ := mi.SessionDevices(context.Background(), target)
			if proto == transportNVMe {
				devs, _ = mn.NamespaceDevices(context.Background(), target)
			}
			for _, d := range devs {
				mm.devicesInUse[d] = true
			}
			mi.calls, mn.calls = nil, nil
			pub := map[string]string{"protocol": proto, "nqn": target, "nvmeAddr": "127.0.0.1:4421"}
			if proto == transportISCSI {
				pub = map[string]string{"protocol": proto, "iqn": target, "iscsiAddr": "127.0.0.1:3261"}
			}
			_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
				VolumeId: "v1", StagingTargetPath: t.TempDir(), VolumeCapability: testVolumeCapability(),
				VolumeContext: map[string]string{"replicationFactor": "3"}, PublishContext: pub})
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("stage beside a mounted device after a restart: err=%v, calls=%v %v", err, mi.calls, mn.calls)
			}
			assertNoPathChange(t, append(mi.calls, mn.calls...))
		})
	}
}

// blockDeviceInUse reads a device and its partitions: mounted (by major:minor
// in mountinfo) or held (sysfs holders) is in use; unreadable is an error.
func TestBlockDeviceInUse(t *testing.T) {
	sys := t.TempDir()
	mk := func(dir, dev string, holders ...string) {
		if err := os.MkdirAll(filepath.Join(dir, "holders"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "dev"), []byte(dev+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		for _, h := range holders {
			if err := os.MkdirAll(filepath.Join(dir, "holders", h), 0o755); err != nil {
				t.Fatal(err)
			}
		}
	}
	mk(filepath.Join(sys, "sdb"), "8:16")
	mk(filepath.Join(sys, "sdb", "sdb1"), "8:17")
	if err := os.WriteFile(filepath.Join(sys, "sdb", "sdb1", "partition"), []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mk(filepath.Join(sys, "sdc"), "8:32", "dm-0")
	mk(filepath.Join(sys, "sdd"), "8:48")
	mountinfo := "22 1 8:17 / /var/lib/kubelet/staging rw - ext4 /dev/sdb1 rw\n25 1 0:21 / /proc rw - proc proc rw\n"
	for _, c := range []struct {
		name string
		want bool
	}{{"sdb", true}, {"sdc", true}, {"sdd", false}} {
		got, err := blockDeviceInUse(sys, c.name, mountinfo)
		if err != nil || got != c.want {
			t.Errorf("%s: in use=%v err=%v, want %v", c.name, got, err, c.want)
		}
	}
	if _, err := blockDeviceInUse(sys, "sde", mountinfo); err == nil {
		t.Error("an unreadable device must be an error, not unused")
	}
}
