package csi

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Mounted retries of a replicated volume take the replication factor only
// from the node's own staged facts for the same staging path, and accept only
// a complete live inventory that proves exactly one path.

func mountedReplicatedFixture(t *testing.T, protocol, rf string) (*NodeServer, *mockISCSIUtil, *mockNVMeUtil, *mockMountUtil, string, string) {
	t.Helper()
	mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	ns := newTestNodeWithNVMe(mi, mn, mm)
	staging := t.TempDir()
	target := "nqn.2026-05.io.seaweedfs:v1"
	info := &stagedVolumeInfo{transport: protocol, stagingPath: staging, replicationFactor: rf,
		nvmeTransport: FrontendTransportTCP, nvmeAddr: "127.0.0.1:4420"}
	if protocol == transportISCSI {
		target = "iqn.2026-05.example.v3:v1"
		info.iqn = target
	} else {
		info.nqn = target
	}
	for _, write := range []func() error{
		func() error { return writeTransportFile(staging, protocol) },
		func() error { return writeVolumeFile(staging, "v1") },
		func() error { return writeTargetFile(staging, target) },
	} {
		if err := write(); err != nil {
			t.Fatal(err)
		}
	}
	ns.staged["v1"] = info
	mm.mounted[staging] = true
	return ns, mi, mn, mm, staging, target
}

func assertNoPathChange(t *testing.T, calls []string) {
	t.Helper()
	for _, call := range calls {
		if strings.HasPrefix(call, "connect:") || strings.HasPrefix(call, "disconnect") ||
			strings.HasPrefix(call, "login:") || strings.HasPrefix(call, "logout:") {
			t.Errorf("mounted paths mutated: %v", calls)
			return
		}
	}
}

func TestMountedRetryRequestRF1CannotOverrideTheStagedRF3(t *testing.T) {
	for _, protocol := range []string{transportISCSI, transportNVMe} {
		t.Run(protocol, func(t *testing.T) {
			ns, mi, mn, _, staging, target := mountedReplicatedFixture(t, protocol, "3")
			publish := map[string]string{"protocol": protocol}
			if protocol == transportISCSI {
				mi.loggedIn[target+"@127.0.0.1:3260"] = true
				mi.loggedIn[target+"@127.0.0.1:3261"] = true
				publish["iqn"], publish["iscsiAddr"] = target, "127.0.0.1:3260"
			} else {
				mn.connected[target] = true
				mn.connectedPaths[mockNVMePathKey(target, FrontendTransportTCP, "127.0.0.1:4420")] = true
				publish["nqn"], publish["nvmeAddr"] = target, "127.0.0.1:4420"
				publish["nvmeAddrs"] = "127.0.0.1:4420,127.0.0.1:4421"
				publish["stage2_multipath"] = "true"
			}
			_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
				VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
				PublishContext: publish, VolumeContext: map[string]string{"replicationFactor": "1"},
			})
			t.Logf("code=%v retainedRF=%q iscsi=%v nvme=%v", status.Code(err), ns.staged["v1"].replicationFactor, mi.calls, mn.calls)
			if status.Code(err) != codes.FailedPrecondition {
				t.Errorf("known staged RF3 accepted request RF1: %v", err)
			}
			assertNoPathChange(t, append(mi.calls, mn.calls...))
		})
	}
}

func TestMountedRetryCannotBorrowRF1FromAnotherStagingPath(t *testing.T) {
	ns, mi, mn, _, staging, target := mountedReplicatedFixture(t, transportNVMe, "3")
	ns.staged["v1"].stagingPath = t.TempDir()
	ns.staged["v1"].replicationFactor = "1"
	mn.connected[target] = true
	mn.connectedPaths[mockNVMePathKey(target, FrontendTransportTCP, "127.0.0.1:4420")] = true
	_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
		PublishContext: map[string]string{"protocol": transportNVMe, "nqn": target,
			"nvmeAddrs": "127.0.0.1:4420,127.0.0.1:4421", "nvmeAddr": "127.0.0.1:4420"},
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("borrowed RF1 from a different staging path: code=%v calls=%v", status.Code(err), mn.calls)
	}
	assertNoPathChange(t, append(mi.calls, mn.calls...))
}

type fixedISCSIInventory struct {
	*mockISCSIUtil
	err error
}

func (m *fixedISCSIInventory) SessionPortals(context.Context, string) ([]string, error) {
	return nil, m.err
}

type fixedNVMeInventory struct {
	*mockNVMeUtil
	err   error
	paths []NVMeConnectedPath
}

func (m *fixedNVMeInventory) ListPaths(context.Context, string) ([]NVMeConnectedPath, error) {
	return m.paths, m.err
}

func TestMountedRetryWithAnUnprovenInventoryFailsPrecondition(t *testing.T) {
	for _, protocol := range []string{transportISCSI, transportNVMe} {
		for _, fault := range []string{"empty", "error"} {
			t.Run(protocol+"-"+fault, func(t *testing.T) {
				ns, mi, mn, _, staging, _ := mountedReplicatedFixture(t, protocol, "3")
				var inventoryErr error
				if fault == "error" {
					inventoryErr = errors.New("live inventory unavailable")
				}
				ns.iscsiUtil = &fixedISCSIInventory{mockISCSIUtil: mi, err: inventoryErr}
				ns.nvmeUtil = &fixedNVMeInventory{mockNVMeUtil: mn, err: inventoryErr}
				_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
					VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
					VolumeContext: map[string]string{"replicationFactor": "3"},
				})
				if status.Code(err) != codes.FailedPrecondition {
					t.Errorf("unproven inventory: code=%v err=%v", status.Code(err), err)
				}
				assertNoPathChange(t, append(mi.calls, mn.calls...))
			})
		}
	}
}

func TestMountedRetryDoesNotDropAnUnparseableNVMePath(t *testing.T) {
	ns, mi, mn, _, staging, target := mountedReplicatedFixture(t, transportNVMe, "3")
	doc := map[string]any{"NQN": target, "Paths": []any{
		map[string]any{"Name": "nvme1", "Transport": "tcp", "State": "live", "Address": "traddr=127.0.0.1,trsvcid=4420"},
		map[string]any{"Transport": "tcp", "State": "live"},
	}}
	paths := nvmeSubsystemPaths(doc, target)
	ns.nvmeUtil = &fixedNVMeInventory{mockNVMeUtil: mn, paths: paths}
	_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
		VolumeContext: map[string]string{"replicationFactor": "3"},
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("2 raw paths, %d parsed: accepted incomplete kernel inventory, err=%v", len(paths), err)
	}
	assertNoPathChange(t, append(mi.calls, mn.calls...))
}

func TestMountedRetrySupportedCases(t *testing.T) {
	t.Run("RF1-multipath-still-works", func(t *testing.T) {
		ns, _, mn, _, staging, target := mountedReplicatedFixture(t, transportNVMe, "1")
		mn.connected[target] = true
		mn.connectedPaths[mockNVMePathKey(target, FrontendTransportTCP, "127.0.0.1:4420")] = true
		_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
			VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
			PublishContext: map[string]string{"protocol": transportNVMe, "nqn": target,
				"nvmeAddr": "127.0.0.1:4420", "nvmeAddrs": "127.0.0.1:4420,127.0.0.1:4421", "stage2_multipath": "true"},
			VolumeContext: map[string]string{"replicationFactor": "1"},
		})
		if err != nil || indexOfCall(mn.calls, "connect:127.0.0.1:4421:"+target) < 0 {
			t.Fatalf("RF1 must retain multipath: err=%v calls=%v", err, mn.calls)
		}
	})
	for _, protocol := range []string{transportISCSI, transportNVMe} {
		t.Run("RF3-one-path-stale-context-"+protocol, func(t *testing.T) {
			ns, mi, mn, _, staging, target := mountedReplicatedFixture(t, protocol, "3")
			if protocol == transportISCSI {
				mi.loggedIn[target+"@127.0.0.1:3260"] = true
			} else {
				mn.connected[target] = true
				mn.connectedPaths[mockNVMePathKey(target, FrontendTransportTCP, "127.0.0.1:4420")] = true
			}
			_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
				VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
				PublishContext: map[string]string{"protocol": "untrusted", "nqn": "other-target", "iqn": "other-target"},
				VolumeContext:  map[string]string{"replicationFactor": "3"},
			})
			if err != nil {
				t.Fatal(err)
			}
			assertNoPathChange(t, append(mi.calls, mn.calls...))
		})
	}
}

func TestNodePublishOfAReplicatedVolumeWithTwoSessionsIsRefused(t *testing.T) {
	ns, mi, mn, _, staging, target := mountedReplicatedFixture(t, transportISCSI, "3")
	mi.loggedIn[target+"@127.0.0.1:3260"] = true
	mi.loggedIn[target+"@127.0.0.1:3261"] = true
	_, err := ns.NodePublishVolume(context.Background(), &csipb.NodePublishVolumeRequest{
		VolumeId: "v1", StagingTargetPath: staging, TargetPath: t.TempDir(),
		VolumeCapability: testVolumeCapability(), VolumeContext: map[string]string{"replicationFactor": "3"},
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("published mounted RF3 with two sessions, code=%v calls=%v", status.Code(err), mi.calls)
	}
	assertNoPathChange(t, append(mi.calls, mn.calls...))
}

func TestISCSISessionPortalsKeepsAnUnparseableSessionOfTheTarget(t *testing.T) {
	out := "tcp: [1] 10.0.0.1:3260,1 iqn.2026-05.example.v3:v1 (non-flash)\n" +
		"iqn.2026-05.example.v3:v1\n" +
		"tcp: [3] 10.0.0.3:3260,1 iqn.2026-05.example.v3:v10 (non-flash)\n"
	got := iscsiSessionPortals(out, "iqn.2026-05.example.v3:v1")
	if len(got) != 2 || got[0] != "10.0.0.1:3260" || got[1] != "" {
		t.Fatalf("portals=%q, want the parsed portal and one unidentified entry", got)
	}
}

// The one NVMe path of a mounted replicated volume must be live: a single
// controller that is connecting or resetting proves no path.
func TestMountedReplicatedVolumeWithItsOnlyNVMePathNotLiveFailsPrecondition(t *testing.T) {
	for _, op := range []string{"stage retry", "publish"} {
		t.Run(op, func(t *testing.T) {
			ns, _, mn, _, staging, nqn := mountedReplicatedFixture(t, transportNVMe, "3")
			key := mockNVMePathKey(nqn, FrontendTransportTCP, "127.0.0.1:4420")
			mn.connected[nqn] = true
			mn.connectedPaths[key] = true
			mn.pathStates = map[string]string{key: "connecting"}
			var err error
			if op == "stage retry" {
				_, err = ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
					VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
					VolumeContext: map[string]string{"replicationFactor": "3"},
				})
			} else {
				_, err = ns.NodePublishVolume(context.Background(), &csipb.NodePublishVolumeRequest{
					VolumeId: "v1", StagingTargetPath: staging, TargetPath: filepath.Join(t.TempDir(), "pod"),
					VolumeCapability: testVolumeCapability(),
				})
			}
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("%s with a non-live only path: err=%v, want FailedPrecondition", op, err)
			}
			assertNoPathChange(t, mn.calls)
		})
	}
}
