package csi

import (
	"context"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Host multipath and the mounted NVMe path reconnect are refused for a volume
// with more than one replica (or an unknown replication factor): a promoted
// replica presents the same device, and the frontend does not fail a session
// opened before an unplanned promotion.

func TestCreateVolumeRefusesMultipathForAReplicatedVolume(t *testing.T) {
	s := NewControllerServerWithProvisioner(nil, &stubProvisioner{})
	for _, rf := range []string{"2", "3"} {
		_, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
			Name:               "pvc-a",
			CapacityRange:      &csipb.CapacityRange{RequiredBytes: 1048576},
			VolumeCapabilities: []*csipb.VolumeCapability{testVolumeCapability()},
			Parameters:         map[string]string{"protocol": "nvme", "replicationFactor": rf, "stage2_multipath": "true"},
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("replicationFactor=%s with stage2_multipath: err=%v, want InvalidArgument", rf, err)
		}
	}
}

func TestControllerPublishRefusesMultipathUnlessTheVolumeHasOneReplica(t *testing.T) {
	target := PublishTarget{
		VolumeID: "v1", ReplicaID: "r1", Protocol: ProtocolNVMe,
		NVMeAddr: "127.0.0.1:4420", NVMeAddrs: []string{"127.0.0.1:4420", "127.0.0.1:4421"},
		NQN: "nqn.2026-05.io.seaweedfs:v1", NSID: 1, Multipath: true,
	}
	for _, vc := range []map[string]string{
		{"stage2_multipath": "true", "replicationFactor": "3"},
		{"stage2_multipath": "true"}, // unknown replication factor: refused
	} {
		s := NewControllerServer(&stubLookup{target: target})
		_, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
			VolumeId: "v1", NodeId: "node-a", VolumeContext: vc,
		})
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("volume context %v: err=%v, want FailedPrecondition", vc, err)
		}
	}
	s := NewControllerServer(&stubLookup{target: target})
	if _, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId: "v1", NodeId: "node-a", VolumeContext: map[string]string{"stage2_multipath": "true", "replicationFactor": "1"},
	}); err != nil {
		t.Fatalf("one replica with multipath: %v", err)
	}
}

func TestNodeStageRefusesMultipathForAReplicatedVolume(t *testing.T) {
	for _, tc := range []struct {
		name    string
		publish map[string]string
	}{
		{"iscsi", map[string]string{"protocol": "iscsi", "stage2_multipath": "true", "iscsiAddrs": "127.0.0.1:3260,127.0.0.1:3261", "iscsiAddr": "127.0.0.1:3260", "iqn": "iqn.2026-05.example.v3:v1"}},
		{"nvme", map[string]string{"protocol": "nvme", "stage2_multipath": "true", "nvmeAddrs": "127.0.0.1:4420,127.0.0.1:4421", "nqn": "nqn.2026-05.io.seaweedfs:v1"}},
		{"nvme-two-addrs", map[string]string{"protocol": "nvme", "nvmeAddrs": "127.0.0.1:4420,127.0.0.1:4421", "nqn": "nqn.2026-05.io.seaweedfs:v1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			ns := newTestNodeWithNVMe(mi, mn, mm)
			_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
				VolumeId: "v1", StagingTargetPath: t.TempDir(), VolumeCapability: testVolumeCapability(),
				PublishContext: tc.publish,
				VolumeContext:  map[string]string{"replicationFactor": "3"},
			})
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("err=%v, want FailedPrecondition", err)
			}
			if len(mi.calls) != 0 || len(mn.calls) != 0 {
				t.Fatalf("refusal must come before any login or connect: iscsi=%v nvme=%v", mi.calls, mn.calls)
			}
		})
	}
}

func TestMountedNVMeReconnectOwnerSkipsAReplicatedVolume(t *testing.T) {
	_, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	nqn := "nqn.2026-05.io.seaweedfs:v1"
	oldAddr, newAddr := "127.0.0.1:4420", "127.0.0.1:4421"
	mn.connected[nqn] = true
	mn.connectedPaths[mockNVMePathKey(nqn, FrontendTransportTCP, oldAddr)] = true
	// After a promotion the refreshed publish target names the new primary.
	lookup := &sequenceLookup{targets: []PublishTarget{{
		VolumeID: "v1", ReplicaID: "r2", Protocol: ProtocolNVMe,
		NVMeAddr: newAddr, NQN: nqn, NSID: 1,
	}}}
	ns := NewNodeServer(NodeConfig{NodeID: "node-a", NVMeUtil: mn, MountUtil: mm, Lookup: lookup})
	staging := t.TempDir()
	mm.mounted[staging] = true
	for _, write := range []func() error{
		func() error { return writeTransportFile(staging, transportNVMe) },
		func() error { return writeVolumeFile(staging, "v1") },
		func() error { return writeTargetFile(staging, nqn) },
	} {
		if err := write(); err != nil {
			t.Fatal(err)
		}
	}
	ns.staged["v1"] = &stagedVolumeInfo{
		nqn: nqn, nvmeAddr: oldAddr, transport: transportNVMe, stagingPath: staging,
		replicationFactor: "3",
	}
	if _, err := ns.ReconcileMountedNVMeVolumes(context.Background()); err != nil {
		t.Fatalf("ReconcileMountedNVMeVolumes: %v", err)
	}
	for _, call := range mn.calls {
		if call == "connect:"+newAddr+":"+nqn {
			t.Fatalf("the reconnect owner connected a replicated volume to the promoted replica: calls=%v", mn.calls)
		}
	}
}
