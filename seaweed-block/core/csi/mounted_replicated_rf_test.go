package csi

import (
	"context"
	"errors"
	"os"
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
	err      error
	sessions []string
}

func (m *fixedISCSIInventory) SessionPortals(context.Context, string) ([]string, error) {
	return m.sessions, m.err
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

// A session of the target whose portal or state cannot be read is kept as
// an empty entry, never dropped; so is a target block with no session lines.
func TestISCSISessionPortalsKeepsAnUnparseableSessionOfTheTarget(t *testing.T) {
	out := "Target: iqn.2026-05.example.v3:v1 (non-flash)\n" +
		"\tCurrent Portal: 10.0.0.1:3260,1\n" +
		"\t\tSID: 1\n" +
		"\t\tiSCSI Session State: LOGGED_IN\n" +
		"\tCurrent Portal: \n" +
		"\t\tSID: 2\n" +
		"\t\tiSCSI Session State: LOGGED_IN\n" +
		"\tCurrent Portal: 10.0.0.5:3260,1\n" +
		"\t\tSID: 3\n" +
		"Target: iqn.2026-05.example.v3:v1 (non-flash)\n" +
		"Target: iqn.2026-05.example.v3:v10 (non-flash)\n" +
		"\tCurrent Portal: 10.0.0.3:3260,1\n" +
		"\t\tSID: 9\n" +
		"\t\tiSCSI Session State: LOGGED_IN\n"
	got := iscsiSessionPortals(out, "iqn.2026-05.example.v3:v1")
	want := []string{"10.0.0.1:3260", "", "", ""}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("portals=%q want %q", got, want)
	}
}

// A mounted replicated iSCSI volume whose only session is not logged in
// (connection recovery) has no proven path.
func TestMountedReplicatedISCSIVolumeWithItsOnlySessionNotLoggedInFailsPrecondition(t *testing.T) {
	ns, mi, mn, _, staging, _ := mountedReplicatedFixture(t, transportISCSI, "3")
	ns.iscsiUtil = &fixedISCSIInventory{mockISCSIUtil: mi, sessions: iscsiSessionPortals(
		"Target: iqn.2026-05.example.v3:v1 (non-flash)\n\tCurrent Portal: 10.0.0.1:3260,1\n\t\tSID: 1\n\t\tiSCSI Session State: FAILED\n",
		"iqn.2026-05.example.v3:v1")}
	_, err := ns.NodePublishVolume(context.Background(), &csipb.NodePublishVolumeRequest{
		VolumeId: "v1", StagingTargetPath: staging, TargetPath: filepath.Join(t.TempDir(), "pod"),
		VolumeCapability: testVolumeCapability(),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("publish with a not-logged-in only session: err=%v, want FailedPrecondition", err)
	}
	assertNoPathChange(t, append(mi.calls, mn.calls...))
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

// iscsiadm prints the Current Portal header only when the portal changes, so
// two sessions to the same portal share one header; each has its own SID and
// is counted, and a failed second session is not hidden behind the first.
func TestISCSISessionPortalsCountsEverySessionUnderASharedPortalHeader(t *testing.T) {
	out := "Target: iqn.2026-05.example.v3:v1 (non-flash)\n" +
		"\tCurrent Portal: 10.0.0.1:3260,1\n" +
		"\tPersistent Portal: 10.0.0.1:3260,1\n" +
		"\t\tSID: 1\n" +
		"\t\tiSCSI Session State: LOGGED_IN\n" +
		"\t\tSID: 2\n" +
		"\t\tiSCSI Session State: FAILED\n"
	got := iscsiSessionPortals(out, "iqn.2026-05.example.v3:v1")
	if strings.Join(got, "|") != "10.0.0.1:3260|" {
		t.Fatalf("portals=%q, want one logged-in entry and one empty entry", got)
	}
}

// A volume staged before the replication-factor marker existed (no marker, no
// retained state after the plugin restart) takes the request's value: RF=1
// keeps its several paths, RF=3 or no value is still refused.
func TestMountedVolumeStagedWithoutTheMarkerTakesTheRequestRF(t *testing.T) {
	nqn := "nqn.2026-05.io.seaweedfs:v1"
	for _, tc := range []struct {
		rf      string
		refused bool
	}{{"1", false}, {"3", true}, {"", true}} {
		t.Run("rf="+tc.rf, func(t *testing.T) {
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
			volumeContext := map[string]string{"stage2_multipath": "true"}
			if tc.rf != "" {
				volumeContext["replicationFactor"] = tc.rf
			}
			_, err := ns.NodePublishVolume(context.Background(), &csipb.NodePublishVolumeRequest{
				VolumeId: "v1", StagingTargetPath: staging, TargetPath: filepath.Join(t.TempDir(), "target"),
				VolumeCapability: testVolumeCapability(), VolumeContext: volumeContext,
			})
			if tc.refused {
				if status.Code(err) != codes.FailedPrecondition {
					t.Fatalf("publish of an unrecorded staging with request RF %q: err=%v, want FailedPrecondition", tc.rf, err)
				}
			} else if err != nil {
				t.Fatalf("RF=1 staging made before the marker existed: publish refused: %v", err)
			}
			assertNoPathChange(t, mn.calls)
		})
	}
}

// Only a missing marker falls back to the request: a marker that cannot be
// read refuses, even when the request says RF=1.
func TestMountedVolumeWithAnUnreadableMarkerIsRefused(t *testing.T) {
	nqn := "nqn.2026-05.io.seaweedfs:v1"
	_, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	mn.connected[nqn] = true
	mn.connectedPaths[mockNVMePathKey(nqn, FrontendTransportTCP, "127.0.0.1:4420")] = true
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
	// A directory in place of the marker fails the read with EISDIR.
	if err := os.Mkdir(filepath.Join(staging, replicationFactorFile), 0o700); err != nil {
		t.Fatal(err)
	}
	_, err := ns.NodePublishVolume(context.Background(), &csipb.NodePublishVolumeRequest{
		VolumeId: "v1", StagingTargetPath: staging, TargetPath: filepath.Join(t.TempDir(), "target"),
		VolumeCapability: testVolumeCapability(), VolumeContext: map[string]string{"replicationFactor": "1"},
	})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "replication-factor marker") {
		t.Fatalf("publish with an unreadable marker: err=%v, want FailedPrecondition naming the marker", err)
	}
	assertNoPathChange(t, mn.calls)
}
