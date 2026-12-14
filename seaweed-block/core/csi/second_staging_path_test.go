package csi

import (
	"context"
	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

// A fresh stage of a replicated volume never drops an existing session or
// path for its target, whatever made it (an earlier stage the restarted plugin
// no longer remembers, a hand-made connect, a stage at the same or another
// portal): it refuses with nothing logged out or disconnected.
func TestFreshStageOfAReplicatedVolumeWithALeftoverPathIsRefused(t *testing.T) {
	for _, c := range []struct {
		name, proto, leftover string
		restart               bool
	}{
		{"nvme other replica after restart", transportNVMe, "127.0.0.1:4420", true},
		{"nvme same replica after restart", transportNVMe, "127.0.0.1:4421", true},
		{"iscsi other replica after restart", transportISCSI, "127.0.0.1:3260", true},
		{"iscsi same replica after restart", transportISCSI, "127.0.0.1:3261", true},
		{"nvme hand-made path, nothing staged", transportNVMe, "127.0.0.1:4420", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			ns, mi, mn, mm, a, target := mountedReplicatedFixture(t, c.proto, "3")
			delete(ns.staged, "v1")
			if !c.restart {
				mm.mounted[a] = false
			}
			if c.proto == transportNVMe {
				mn.connected[target] = true
				mn.connectedPaths[mockNVMePathKey(target, FrontendTransportTCP, c.leftover)] = true
			} else {
				mi.loggedIn[target+"@"+c.leftover] = true
			}
			mi.calls, mn.calls = nil, nil
			pub := map[string]string{"protocol": c.proto, "nqn": target, "nvmeAddr": "127.0.0.1:4421"}
			if c.proto == transportISCSI {
				pub = map[string]string{"protocol": c.proto, "iqn": target, "iscsiAddr": "127.0.0.1:3261"}
			}
			_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
				VolumeId: "v1", StagingTargetPath: t.TempDir(), VolumeCapability: testVolumeCapability(),
				VolumeContext: map[string]string{"replicationFactor": "3"}, PublishContext: pub})
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("fresh stage beside a leftover path: err=%v, calls=%v %v", err, mi.calls, mn.calls)
			}
			assertNoPathChange(t, append(mi.calls, mn.calls...))
		})
	}
}
