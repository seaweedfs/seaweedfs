package csi

import (
	"context"
	"strings"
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

func indexOfCall(calls []string, want string) int {
	for i, c := range calls {
		if c == want {
			return i
		}
	}
	return -1
}

func TestMountedNodeStageRetryDoesNotReconnectAReplicatedVolume(t *testing.T) {
	nqn := "nqn.2026-05.io.seaweedfs:v1"
	oldAddr, newAddr := "127.0.0.1:4420", "127.0.0.1:4421"
	for _, vc := range []map[string]string{
		{"replicationFactor": "3"},
		{}, // no replicationFactor: treated as replicated
	} {
		_, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
		mn.connected[nqn] = true
		mn.connectedPaths[mockNVMePathKey(nqn, FrontendTransportTCP, oldAddr)] = true
		lookup := &sequenceLookup{targets: []PublishTarget{{
			VolumeID: "v1", ReplicaID: "r2", Protocol: ProtocolNVMe, NVMeAddr: newAddr, NQN: nqn, NSID: 1,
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
		if _, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
			VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
			PublishContext: map[string]string{"protocol": "nvme", "nvmeAddr": newAddr, "nqn": nqn},
			VolumeContext:  vc,
		}); err != nil {
			t.Fatalf("volume context %v: mounted retry: %v", vc, err)
		}
		for _, call := range mn.calls {
			if strings.HasPrefix(call, "connect:") || strings.HasPrefix(call, "disconnectpath:") {
				t.Fatalf("volume context %v: mounted retry changed the paths of a replicated volume: calls=%v", vc, mn.calls)
			}
		}
	}
}

func TestNodeStageOfAReplicatedVolumeDropsALeftoverControllerBeforeConnecting(t *testing.T) {
	nqn := "nqn.2026-05.io.seaweedfs:v1"
	oldAddr, newAddr := "127.0.0.1:4420", "127.0.0.1:4421"
	mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	mn.connected[nqn] = true
	mn.connectedPaths[mockNVMePathKey(nqn, FrontendTransportTCP, oldAddr)] = true
	ns := newTestNodeWithNVMe(mi, mn, mm)
	if _, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId: "v1", StagingTargetPath: t.TempDir(), VolumeCapability: testVolumeCapability(),
		PublishContext: map[string]string{"protocol": "nvme", "nvmeAddr": newAddr, "nqn": nqn},
		VolumeContext:  map[string]string{"replicationFactor": "3"},
	}); err != nil {
		t.Fatalf("NodeStageVolume: %v", err)
	}
	drop := indexOfCall(mn.calls, "disconnectpath:"+mockNVMeController(nqn, FrontendTransportTCP, oldAddr))
	connect := indexOfCall(mn.calls, "connect:"+newAddr+":"+nqn)
	if drop < 0 || connect < 0 || drop > connect {
		t.Fatalf("the leftover controller must be dropped before the new path connects: calls=%v", mn.calls)
	}
}

func TestNodeStageOfALegacyVolumeWithOnePathStillAttaches(t *testing.T) {
	mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	ns := newTestNodeWithNVMe(mi, mn, mm)
	if _, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId: "v1", StagingTargetPath: t.TempDir(), VolumeCapability: testVolumeCapability(),
		PublishContext: map[string]string{"protocol": "nvme", "nvmeAddr": "127.0.0.1:4420", "nqn": "nqn.2026-05.io.seaweedfs:v1"},
	}); err != nil {
		t.Fatalf("one-path attach without replicationFactor: %v", err)
	}
	if indexOfCall(mn.calls, "connect:127.0.0.1:4420:nqn.2026-05.io.seaweedfs:v1") < 0 {
		t.Fatalf("calls=%v", mn.calls)
	}
}

func TestISCSINodeStageOfAReplicatedVolumeLogsOutLeftoverSessionsBeforeLogin(t *testing.T) {
	iqn := "iqn.2026-05.example.v3:v1"
	mi, mm := newMockISCSIUtil(), newMockMountUtil()
	mi.loggedIn[iqn+"@127.0.0.1:3260"] = true // leftover session to the old primary
	ns := newTestNode(mi, mm)
	if _, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId: "v1", StagingTargetPath: t.TempDir(), VolumeCapability: testVolumeCapability(),
		PublishContext: map[string]string{"protocol": "iscsi", "iscsiAddr": "127.0.0.1:3261", "iqn": iqn},
		VolumeContext:  map[string]string{"replicationFactor": "3"},
	}); err != nil {
		t.Fatalf("NodeStageVolume: %v", err)
	}
	logout := indexOfCall(mi.calls, "logout:"+iqn)
	login := indexOfCall(mi.calls, "login:"+iqn+":127.0.0.1:3261")
	if logout < 0 || login < 0 || logout > login {
		t.Fatalf("leftover sessions must be logged out before the new login: calls=%v", mi.calls)
	}
}

func TestControllerPublishRefusesSeveralPortalsForAReplicatedVolumeWithoutTheFlag(t *testing.T) {
	for _, target := range []PublishTarget{
		{VolumeID: "v1", ReplicaID: "r1", Protocol: ProtocolNVMe, NVMeAddr: "127.0.0.1:4420",
			NVMeAddrs: []string{"127.0.0.1:4420", "127.0.0.1:4421"}, NQN: "nqn.2026-05.io.seaweedfs:v1", NSID: 1},
		{VolumeID: "v1", ReplicaID: "r1", Protocol: ProtocolISCSI, ISCSIAddr: "127.0.0.1:3260",
			ISCSIAddrs: []string{"127.0.0.1:3260", "127.0.0.1:3261"}, IQN: "iqn.2026-05.example.v3:v1"},
	} {
		s := NewControllerServer(&stubLookup{target: target})
		_, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
			VolumeId: "v1", NodeId: "node-a", VolumeContext: map[string]string{"replicationFactor": "3"},
		})
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("%s target with two portals: err=%v, want FailedPrecondition", target.Protocol, err)
		}
	}
}

func TestISCSINodeStageOfAReplicatedVolumeDropsALeftoverSessionWhenTheDesiredPortalIsLoggedIn(t *testing.T) {
	iqn := "iqn.2026-05.example.v3:v1"
	mi, mm := newMockISCSIUtil(), newMockMountUtil()
	mi.loggedIn[iqn+"@127.0.0.1:3260"] = true // old primary
	mi.loggedIn[iqn+"@127.0.0.1:3261"] = true // desired portal
	ns := newTestNode(mi, mm)
	staging := t.TempDir()
	if err := writeVolumeFile(staging, "v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
		PublishContext: map[string]string{"protocol": "iscsi", "iscsiAddr": "127.0.0.1:3261", "iqn": iqn},
		VolumeContext:  map[string]string{"replicationFactor": "3"},
	}); err != nil {
		t.Fatalf("NodeStageVolume: %v", err)
	}
	if mi.loggedIn[iqn+"@127.0.0.1:3260"] || !mi.loggedIn[iqn+"@127.0.0.1:3261"] {
		t.Fatalf("want only the desired portal logged in; loggedIn=%v calls=%v", mi.loggedIn, mi.calls)
	}
}

func TestMountedNodeStageOfAReplicatedVolumeWithTwoSessionsFailsClosed(t *testing.T) {
	iqn := "iqn.2026-05.example.v3:v1"
	mi, mm := newMockISCSIUtil(), newMockMountUtil()
	mi.loggedIn[iqn+"@127.0.0.1:3260"] = true
	mi.loggedIn[iqn+"@127.0.0.1:3261"] = true
	ns := newTestNode(mi, mm)
	staging := t.TempDir()
	mm.mounted[staging] = true
	for _, write := range []func() error{
		func() error { return writeTransportFile(staging, transportISCSI) },
		func() error { return writeVolumeFile(staging, "v1") },
		func() error { return writeTargetFile(staging, iqn) },
	} {
		if err := write(); err != nil {
			t.Fatal(err)
		}
	}
	_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
		PublishContext: map[string]string{"protocol": "iscsi", "iscsiAddr": "127.0.0.1:3261", "iqn": iqn},
		VolumeContext:  map[string]string{"replicationFactor": "3"},
	})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "restage") {
		t.Fatalf("err=%v, want FailedPrecondition with a stop/restage instruction", err)
	}
	if indexOfCall(mi.calls, "logout:"+iqn) >= 0 {
		t.Fatalf("an active mounted session must not be logged out in place: calls=%v", mi.calls)
	}
}

func TestMountedNodeStageOfAReplicatedNVMeVolumeWithTwoPathsFailsClosed(t *testing.T) {
	nqn := "nqn.2026-05.io.seaweedfs:v1"
	_, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	mn.connected[nqn] = true
	mn.connectedPaths[mockNVMePathKey(nqn, FrontendTransportTCP, "127.0.0.1:4420")] = true
	mn.connectedPaths[mockNVMePathKey(nqn, FrontendTransportTCP, "127.0.0.1:4421")] = true
	ns := NewNodeServer(NodeConfig{NodeID: "node-a", NVMeUtil: mn, MountUtil: mm})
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
	_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
		PublishContext: map[string]string{"protocol": "nvme", "nvmeAddr": "127.0.0.1:4421", "nqn": nqn},
		VolumeContext:  map[string]string{"replicationFactor": "3"},
	})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "restage") {
		t.Fatalf("err=%v, want FailedPrecondition with a stop/restage instruction", err)
	}
	for _, call := range mn.calls {
		if strings.HasPrefix(call, "disconnectpath:") || strings.HasPrefix(call, "connect:") {
			t.Fatalf("an active mounted path must not change in place: calls=%v", mn.calls)
		}
	}
}

const iscsiSessionP1 = "iSCSI Transport Class version 2.0-870\n" +
	"version 2.1.8\n" +
	"Target: iqn.2026-05.example.v3:v1 (non-flash)\n" +
	"\tCurrent Portal: 10.0.0.1:3260,1\n" +
	"\tPersistent Portal: 10.0.0.1:3260,1\n" +
	"\t\t**********\n" +
	"\t\tInterface:\n" +
	"\t\t**********\n" +
	"\t\tIface Name: default\n" +
	"\t\tSID: 1\n" +
	"\t\tiSCSI Connection State: LOGGED IN\n" +
	"\t\tiSCSI Session State: LOGGED_IN\n" +
	"\t\tInternal iscsid Session State: NO CHANGE\n" +
	"\tCurrent Portal: [fd00::1]:3260,1\n" +
	"\tPersistent Portal: [fd00::1]:3260,1\n" +
	"\t\tSID: 4\n" +
	"\t\tiSCSI Connection State: LOGGED IN\n" +
	"\t\tiSCSI Session State: LOGGED_IN\n" +
	"\tCurrent Portal: 10.0.0.2:3260,1\n" +
	"\tPersistent Portal: 10.0.0.2:3260,1\n" +
	"\t\tSID: 2\n" +
	"\t\tiSCSI Connection State: TRANSPORT WAIT\n" +
	"\t\tiSCSI Session State: FAILED\n" +
	"Target: iqn.2026-05.example.v3:v10 (non-flash)\n" +
	"\tCurrent Portal: 10.0.0.3:3260,1\n" +
	"\t\tiSCSI Session State: LOGGED_IN\n"

// One entry per session of the target, from `iscsiadm -m session -P 1`: the
// portal of a logged-in session, an empty entry for a session that is not
// logged in; another target's sessions (even a longer IQN) are not counted.
func TestISCSISessionPortalsParsesTheSessionList(t *testing.T) {
	got := iscsiSessionPortals(iscsiSessionP1, "iqn.2026-05.example.v3:v1")
	want := []string{"10.0.0.1:3260", "[fd00::1]:3260", ""}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("portals=%q want %q", got, want)
	}
}

// A mounted replicated volume whose target marker is missing (its write is
// not fatal) is checked against the retained staged target, or refused when
// the target cannot be proven; its paths are never changed in place.
func TestMountedNodeStageOfAReplicatedVolumeWithoutATargetMarker(t *testing.T) {
	iqn := "iqn.2026-05.example.v3:v1"
	nqn := "nqn.2026-05.io.seaweedfs:v1"
	for _, tc := range []struct {
		name      string
		transport string
		staged    *stagedVolumeInfo
		publish   map[string]string
	}{
		{"iscsi-no-staged-state", transportISCSI, nil,
			map[string]string{"protocol": "iscsi", "iscsiAddr": "127.0.0.1:3261", "iqn": iqn}},
		{"iscsi-staged-target", transportISCSI, &stagedVolumeInfo{iqn: iqn, iscsiAddr: "127.0.0.1:3260", transport: transportISCSI, replicationFactor: "3"},
			map[string]string{"protocol": "iscsi", "iscsiAddr": "127.0.0.1:3261", "iqn": iqn}},
		{"nvme-no-staged-state", transportNVMe, nil,
			map[string]string{"protocol": "nvme", "nvmeAddr": "127.0.0.1:4421", "nqn": nqn}},
		{"nvme-staged-target", transportNVMe, &stagedVolumeInfo{nqn: nqn, nvmeAddr: "127.0.0.1:4420", transport: transportNVMe, replicationFactor: "3"},
			map[string]string{"protocol": "nvme", "nvmeAddr": "127.0.0.1:4421", "nqn": nqn}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			mi.loggedIn[iqn+"@127.0.0.1:3260"] = true
			mi.loggedIn[iqn+"@127.0.0.1:3261"] = true
			mn.connected[nqn] = true
			mn.connectedPaths[mockNVMePathKey(nqn, FrontendTransportTCP, "127.0.0.1:4420")] = true
			mn.connectedPaths[mockNVMePathKey(nqn, FrontendTransportTCP, "127.0.0.1:4421")] = true
			ns := newTestNodeWithNVMe(mi, mn, mm)
			staging := t.TempDir()
			mm.mounted[staging] = true
			if err := writeTransportFile(staging, tc.transport); err != nil {
				t.Fatal(err)
			}
			if err := writeVolumeFile(staging, "v1"); err != nil {
				t.Fatal(err)
			}
			if tc.staged != nil {
				tc.staged.stagingPath = staging
				ns.staged["v1"] = tc.staged
			}
			_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
				VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
				PublishContext: tc.publish, VolumeContext: map[string]string{"replicationFactor": "3"},
			})
			if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "restage") {
				t.Fatalf("err=%v, want FailedPrecondition with a stop/restage instruction", err)
			}
			for _, call := range append(append([]string(nil), mi.calls...), mn.calls...) {
				if strings.HasPrefix(call, "logout:") || strings.HasPrefix(call, "login:") ||
					strings.HasPrefix(call, "disconnectpath:") || strings.HasPrefix(call, "connect:") {
					t.Fatalf("mounted paths changed in place: iscsi=%v nvme=%v", mi.calls, mn.calls)
				}
			}
		})
	}
}

// The mounted check of a replicated volume inventories the transport the
// volume was staged with, never a conflicting transport from a stale publish
// context.
func TestMountedNodeStageOfAReplicatedVolumeIgnoresAStalePublishTransport(t *testing.T) {
	iqn := "iqn.2026-05.example.v3:v1"
	for _, publish := range []map[string]string{
		{"protocol": "nvme", "iscsiAddr": "127.0.0.1:3261", "iqn": iqn},
		{"protocol": "nvme"},
	} {
		mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
		mi.loggedIn[iqn+"@127.0.0.1:3260"] = true
		mi.loggedIn[iqn+"@127.0.0.1:3261"] = true
		ns := newTestNodeWithNVMe(mi, mn, mm)
		staging := t.TempDir()
		mm.mounted[staging] = true
		for _, write := range []func() error{
			func() error { return writeTransportFile(staging, transportISCSI) },
			func() error { return writeVolumeFile(staging, "v1") },
			func() error { return writeTargetFile(staging, iqn) },
		} {
			if err := write(); err != nil {
				t.Fatal(err)
			}
		}
		_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
			VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
			PublishContext: publish, VolumeContext: map[string]string{"replicationFactor": "3"},
		})
		if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "restage") {
			t.Fatalf("publish %v: err=%v, want FailedPrecondition with a stop/restage instruction", publish, err)
		}
		for _, call := range append(append([]string(nil), mi.calls...), mn.calls...) {
			if strings.HasPrefix(call, "logout:") || strings.HasPrefix(call, "login:") ||
				strings.HasPrefix(call, "disconnectpath:") || strings.HasPrefix(call, "connect:") {
				t.Fatalf("mounted paths changed in place: iscsi=%v nvme=%v", mi.calls, mn.calls)
			}
		}
	}
}
