package csi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	stateNQNPrefix = "nqn.2026-05.io.seaweedfs"
	stateV1NQN     = stateNQNPrefix + ":v1"
	stateV2NQN     = stateNQNPrefix + ":v2"
)

func newStateNode(t *testing.T, stateDir string, mi *mockISCSIUtil, mn *mockNVMeUtil, mm *mockMountUtil) *NodeServer {
	t.Helper()
	ns := NewNodeServer(NodeConfig{NodeID: "node-a", IQNPrefix: "iqn.2026-05.example.v3", NQNPrefix: stateNQNPrefix,
		ISCSIUtil: mi, NVMeUtil: mn, MountUtil: mm, StateDir: stateDir})
	if ns.stateErr != nil {
		t.Fatal(ns.stateErr)
	}
	return ns
}

// legacyNVMeStaging is what a plugin that kept its state in the volume left
// behind: a mounted staging path holding state files, and v1's NVMe paths.
func legacyNVMeStaging(t *testing.T, mn *mockNVMeUtil, mm *mockMountUtil, files map[string]string, addrs ...string) string {
	t.Helper()
	staging := t.TempDir()
	for name, value := range files {
		if err := os.WriteFile(filepath.Join(staging, name), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	mn.connected[stateV1NQN] = true
	for _, addr := range addrs {
		mn.connectedPaths[mockNVMePathKey(stateV1NQN, FrontendTransportTCP, addr)] = true
	}
	mm.mounted[staging] = true
	return staging
}

func publishAndMountedRetry(ns *NodeServer, staging string, vc, pub map[string]string) (error, error) {
	_, pubErr := ns.NodePublishVolume(context.Background(), &csipb.NodePublishVolumeRequest{
		VolumeId: "v1", StagingTargetPath: staging, TargetPath: filepath.Join(filepath.Dir(staging), "target-"+filepath.Base(staging)),
		VolumeCapability: testVolumeCapability(), VolumeContext: vc, PublishContext: pub,
	})
	_, stageErr := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
		VolumeContext: vc, PublishContext: pub,
	})
	return pubErr, stageErr
}

var twoPathPublish = map[string]string{"protocol": "nvme", "nvmeAddrs": "127.0.0.1:4420,127.0.0.1:4421", "nqn": stateV1NQN}

func TestReplicationFactorComesFromTheNodeRecordOrRequest(t *testing.T) {
	// A request with no replicationFactor counts as replicated.
	for _, requested := range []string{"3", ""} {
		t.Run("request rf="+requested, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			staging := legacyNVMeStaging(t, mn, mm, map[string]string{transportFile: transportNVMe, volumeFile: "v1",
				targetFile: stateV1NQN, replicationFactorFile: "1"}, "127.0.0.1:4420", "127.0.0.1:4421")
			mm.mountedTargets = map[string][2]string{staging: {transportNVMe, stateV1NQN}}
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			mn.calls = nil
			vc := map[string]string{"stage2_multipath": "true"}
			if requested != "" {
				vc["replicationFactor"] = requested
			}
			pubErr, stageErr := publishAndMountedRetry(ns, staging, vc, twoPathPublish)
			if status.Code(pubErr) != codes.FailedPrecondition || status.Code(stageErr) != codes.FailedPrecondition {
				t.Fatalf("replicated with two paths: publish=%v mounted retry=%v, want both FailedPrecondition", pubErr, stageErr)
			}
			assertNoPathChange(t, append(mi.calls, mn.calls...))
		})
	}
}

func TestARecordlessMountIsAdoptedOnlyWhenItsDeviceIsTheVolumesTarget(t *testing.T) {
	for name, setup := range map[string]func(mm *mockMountUtil, staging string){
		"target mismatch": func(mm *mockMountUtil, staging string) {
			mm.mountedTargets = map[string][2]string{staging: {transportNVMe, stateV2NQN}}
		},
		"another transport": func(mm *mockMountUtil, staging string) {
			mm.mountedTargets = map[string][2]string{staging: {transportISCSI, "iqn.2026-05.example.v3:v1"}}
		},
		"unreadable": func(mm *mockMountUtil, staging string) { mm.mountedTargetErr = errors.New("ambiguous") },
	} {
		t.Run(name, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			staging := legacyNVMeStaging(t, mn, mm, map[string]string{transportFile: transportNVMe, volumeFile: "v1", targetFile: stateV1NQN},
				"127.0.0.1:4420")
			setup(mm, staging)
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			mn.calls = nil
			pub := map[string]string{"protocol": "nvme", "nvmeAddr": "127.0.0.1:4420", "nqn": stateV1NQN}
			pubErr, stageErr := publishAndMountedRetry(ns, staging, map[string]string{"replicationFactor": "1"}, pub)
			if status.Code(pubErr) != codes.FailedPrecondition || status.Code(stageErr) != codes.FailedPrecondition {
				t.Fatalf("publish=%v mounted retry=%v, want both FailedPrecondition", pubErr, stageErr)
			}
			if _, state, _ := ns.state.read("v1"); state != recordAbsent {
				t.Fatalf("record state %v after a refused adoption, want absent", state)
			}
			assertNoPathChange(t, append(mi.calls, mn.calls...))
		})
	}
}

func TestAnUpgradedVolumeIsAdoptedFromTheRequest(t *testing.T) {
	for _, rf := range []string{"1", "3"} {
		t.Run("rf="+rf, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			staging := legacyNVMeStaging(t, mn, mm, map[string]string{transportFile: transportNVMe, volumeFile: "v1", targetFile: stateV1NQN},
				"127.0.0.1:4420", "127.0.0.1:4421")
			mm.mountedTargets = map[string][2]string{staging: {transportNVMe, stateV1NQN}}
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			mn.calls = nil
			pubErr, stageErr := publishAndMountedRetry(ns, staging, map[string]string{"replicationFactor": rf, "stage2_multipath": "true"}, twoPathPublish)
			if rf == "3" {
				if status.Code(pubErr) != codes.FailedPrecondition || status.Code(stageErr) != codes.FailedPrecondition {
					t.Fatalf("RF=3 multipath after the upgrade: publish=%v mounted retry=%v, want both FailedPrecondition", pubErr, stageErr)
				}
				assertNoPathChange(t, append(mi.calls, mn.calls...))
				return
			}
			if pubErr != nil || stageErr != nil {
				t.Fatalf("RF=1 multipath after the upgrade: publish=%v mounted retry=%v", pubErr, stageErr)
			}
			rec, state, err := ns.state.read("v1")
			if state != recordValid || rec.Target != stateV1NQN || rec.Transport != transportNVMe || rec.StagingPath != staging || rec.ReplicationFactor != "1" {
				t.Fatalf("record after adoption: %+v state=%v err=%v", rec, state, err)
			}
			for _, name := range legacyStateFiles {
				if _, err := os.Stat(filepath.Join(staging, name)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("%s still in the staging root after adoption (err=%v)", name, err)
				}
			}
		})
	}
}

func TestARecordWriteFailureAfterTheMountKeepsReplicatedPaths(t *testing.T) {
	for _, tc := range []struct {
		rf          string
		unmountFail bool
	}{{"1", false}, {"3", false}, {"1", true}, {"3", true}} {
		t.Run("rf="+tc.rf+map[bool]string{true: "/unmount fails", false: ""}[tc.unmountFail], func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			ns.state.afterTempWrite = func() error { return errors.New("disk full") }
			if tc.unmountFail {
				mm.unmountErr = errors.New("busy")
			}
			staging := t.TempDir()
			req := &csipb.NodeStageVolumeRequest{
				VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
				VolumeContext:  map[string]string{"replicationFactor": tc.rf},
				PublishContext: map[string]string{"protocol": "nvme", "nvmeAddr": "127.0.0.1:4420", "nqn": stateV1NQN},
			}
			_, err := ns.NodeStageVolume(context.Background(), req)
			if status.Code(err) != codes.Aborted || !strings.Contains(err.Error(), "record the stage") {
				t.Fatalf("stage whose record could not be written: %v, want Aborted", err)
			}
			if tc.unmountFail {
				// The retry finds the staging mounted and fails at the record again.
				mm.mountedTargets = map[string][2]string{staging: {transportNVMe, stateV1NQN}}
				_, err := ns.NodeStageVolume(context.Background(), req)
				if status.Code(err) != codes.Aborted || !strings.Contains(err.Error(), "record the adopted staging") {
					t.Fatalf("retry at the mounted staging: %v, want Aborted", err)
				}
			}
			if mm.mounted[staging] != tc.unmountFail {
				t.Fatalf("staging mounted=%v after the failed stage, want %v", mm.mounted[staging], tc.unmountFail)
			}
			if tc.rf != "1" || tc.unmountFail {
				for _, call := range mn.calls {
					if strings.HasPrefix(call, "disconnect") {
						t.Fatalf("RF=%s unmountFail=%v: a path was dropped: %v", tc.rf, tc.unmountFail, mn.calls)
					}
				}
			}
		})
	}
}

func TestUnstageOfAStaleRecordUsesTheRecordedTarget(t *testing.T) {
	mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	stateDir, staging := privateDir(t), t.TempDir()
	st, err := newNodeStateStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.write(nodeRecord{VolumeID: "v1", Transport: transportNVMe, Target: stateV1NQN, StagingPath: staging, ReplicationFactor: "3"}); err != nil {
		t.Fatal(err)
	}
	ns := newStateNode(t, stateDir, mi, mn, mm)
	if _, err := ns.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "v1", StagingTargetPath: staging}); err != nil {
		t.Fatalf("unstage: %v", err)
	}
	found := false
	for _, call := range mn.calls {
		found = found || call == "disconnect:"+stateV1NQN
	}
	if !found || len(mi.calls) != 0 {
		t.Fatalf("unstage of a recorded NVMe volume: nvme=%v iscsi=%v", mn.calls, mi.calls)
	}
	if _, state, _ := ns.state.read("v1"); state != recordAbsent {
		t.Fatalf("record state %v after unstage, want absent", state)
	}
}

func TestUnstageWithAnUnreadableRecordTouchesNothing(t *testing.T) {
	mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	ns := newStateNode(t, privateDir(t), mi, mn, mm)
	if err := os.WriteFile(ns.state.path("v1"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	staging := t.TempDir()
	mm.mounted[staging] = true
	_, err := ns.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "v1", StagingTargetPath: staging})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unstage with an unreadable record: %v, want FailedPrecondition", err)
	}
	if len(mi.calls)+len(mn.calls) != 0 || !mm.mounted[staging] {
		t.Fatalf("unstage touched something: iscsi=%v nvme=%v mount=%v", mi.calls, mn.calls, mm.calls)
	}
}

func TestNodeRecordsRequireUniqueStagingPaths(t *testing.T) {
	mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	stateDir := privateDir(t)
	staging := legacyNVMeStaging(t, mn, mm, nil, "127.0.0.1:4420")
	st, err := newNodeStateStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.write(nodeRecord{VolumeID: "v1", Transport: transportNVMe, Target: stateV1NQN, StagingPath: staging, ReplicationFactor: "1"}); err != nil {
		t.Fatal(err)
	}
	mm.mountedTargets = map[string][2]string{staging: {transportNVMe, stateV2NQN}}
	ns := newStateNode(t, stateDir, mi, mn, mm)
	_, err = ns.NodePublishVolume(context.Background(), &csipb.NodePublishVolumeRequest{
		VolumeId: "v2", StagingTargetPath: staging, TargetPath: filepath.Join(t.TempDir(), "target"),
		VolumeCapability: testVolumeCapability(), VolumeContext: map[string]string{"replicationFactor": "1"},
		PublishContext: map[string]string{"protocol": "nvme", "nvmeAddr": "127.0.0.1:4420", "nqn": stateV2NQN},
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("publish of v2 at v1's recorded staging path: %v, want FailedPrecondition", err)
	}
}

func TestUnstageWithoutARecordDisconnectsNothingWhenThePrefixDiffers(t *testing.T) {
	mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	ns := NewNodeServer(NodeConfig{NodeID: "node-a", NQNPrefix: "nqn.2000-01.example.other", ISCSIUtil: mi, NVMeUtil: mn, MountUtil: mm, StateDir: privateDir(t)})
	mn.connected[stateV1NQN] = true
	staging := t.TempDir()
	_, _ = ns.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "v1", StagingTargetPath: staging})
	for _, call := range mn.calls {
		if strings.HasPrefix(call, "disconnect") {
			t.Fatalf("unstage disconnected with a mismatched prefix: %v", mn.calls)
		}
	}
}

func TestUnstageWhoseUnmountFailsKeepsSessionsPathsAndRecord(t *testing.T) {
	for name, rec := range map[string]nodeRecord{
		"nvme":  {VolumeID: "v1", Transport: transportNVMe, Target: stateV1NQN, ReplicationFactor: "1"},
		"iscsi": {VolumeID: "v1", Transport: transportISCSI, Target: "iqn.2026-05.example.v3:v1", ReplicationFactor: "1"},
	} {
		t.Run(name, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			staging := t.TempDir()
			rec.StagingPath = staging
			if err := ns.state.write(rec); err != nil {
				t.Fatal(err)
			}
			mm.mounted[staging] = true
			mm.unmountErr = errors.New("target is busy")
			_, err := ns.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "v1", StagingTargetPath: staging})
			if status.Code(err) != codes.Internal {
				t.Fatalf("unstage with a failed unmount: %v, want Internal", err)
			}
			if len(mi.calls)+len(mn.calls) != 0 {
				t.Fatalf("a session or path was dropped under a mounted filesystem: iscsi=%v nvme=%v", mi.calls, mn.calls)
			}
			if _, state, _ := ns.state.read("v1"); state != recordValid {
				t.Fatalf("record state %v after a failed unstage, want valid", state)
			}
		})
	}
}

func TestPublishNeedsTheStagingPathMountedEvenWithARecord(t *testing.T) {
	for _, mounted := range []bool{false, true} {
		t.Run(fmt.Sprintf("staging mounted=%v", mounted), func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			staging := t.TempDir()
			if err := ns.state.write(nodeRecord{VolumeID: "v1", Transport: transportNVMe, Target: stateV1NQN,
				StagingPath: staging, ReplicationFactor: "1"}); err != nil {
				t.Fatal(err)
			}
			mm.mounted[staging] = mounted
			if mounted {
				mm.mountedTargets = map[string][2]string{staging: {transportNVMe, stateV1NQN}}
			}
			target := filepath.Join(t.TempDir(), "target")
			_, err := ns.NodePublishVolume(context.Background(), &csipb.NodePublishVolumeRequest{
				VolumeId: "v1", StagingTargetPath: staging, TargetPath: target,
				VolumeCapability: testVolumeCapability(), VolumeContext: map[string]string{"replicationFactor": "1"},
			})
			bound := false
			for _, c := range mm.calls {
				if strings.HasPrefix(c, "bindmount:") {
					bound = true
				}
			}
			if mounted {
				if err != nil || !bound {
					t.Fatalf("publish of a mounted staging: err=%v bound=%v", err, bound)
				}
				return
			}
			if status.Code(err) != codes.FailedPrecondition || bound {
				t.Fatalf("publish of an unmounted staging: err=%v bound=%v, want FailedPrecondition and no bind", err, bound)
			}
		})
	}
}

func TestUnstageAtAPathOtherThanTheRecordedOneTouchesNothing(t *testing.T) {
	mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	ns := newStateNode(t, privateDir(t), mi, mn, mm)
	recorded, requested := t.TempDir(), t.TempDir()
	if err := ns.state.write(nodeRecord{VolumeID: "v1", Transport: transportNVMe, Target: stateV1NQN,
		StagingPath: recorded, ReplicationFactor: "1"}); err != nil {
		t.Fatal(err)
	}
	mm.mounted[requested] = true
	_, err := ns.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "v1", StagingTargetPath: requested})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unstage at a path other than the recorded one: %v, want FailedPrecondition", err)
	}
	for _, c := range mm.calls {
		if strings.HasPrefix(c, "unmount:") {
			t.Fatalf("unmounted: %v", mm.calls)
		}
	}
	if len(mi.calls)+len(mn.calls) != 0 {
		t.Fatalf("dropped a session or path: iscsi=%v nvme=%v", mi.calls, mn.calls)
	}
	if _, state, _ := ns.state.read("v1"); state != recordValid {
		t.Fatalf("record state %v, want valid", state)
	}
}

func TestARecordAdmitsAMountedStagingOnlyWithItsOwnKernelTarget(t *testing.T) {
	cases := map[string]*[2]string{
		"own target":         {transportNVMe, stateV1NQN},
		"target mismatch":    {transportNVMe, stateNQNPrefix + ":v9"},
		"transport mismatch": {transportISCSI, stateV1NQN},
		"no kernel evidence": nil,
	}
	for name, mountedAs := range cases {
		t.Run(name, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			staging := t.TempDir()
			if err := ns.state.write(nodeRecord{VolumeID: "v1", Transport: transportNVMe, Target: stateV1NQN,
				StagingPath: staging, ReplicationFactor: "1"}); err != nil {
				t.Fatal(err)
			}
			mm.mounted[staging] = true
			if mountedAs != nil {
				mm.mountedTargets = map[string][2]string{staging: *mountedAs}
			}
			vc := map[string]string{"replicationFactor": "1"}
			pubErr, stageErr := publishAndMountedRetry(ns, staging, vc, map[string]string{"protocol": "nvme", "nqn": stateV1NQN, "nvmeAddrs": "127.0.0.1:4420"})
			bound := false
			for _, c := range mm.calls {
				if strings.HasPrefix(c, "bindmount:") {
					bound = true
				}
			}
			if name == "own target" {
				if pubErr != nil || !bound {
					t.Fatalf("publish: err=%v bound=%v", pubErr, bound)
				}
				return
			}
			if status.Code(pubErr) != codes.FailedPrecondition || bound {
				t.Fatalf("publish: err=%v bound=%v, want FailedPrecondition and no bind", pubErr, bound)
			}
			if status.Code(stageErr) != codes.FailedPrecondition {
				t.Fatalf("mounted retry: %v, want FailedPrecondition", stageErr)
			}
			if len(mi.calls)+len(mn.calls) != 0 {
				t.Fatalf("touched a session or path: iscsi=%v nvme=%v", mi.calls, mn.calls)
			}
		})
	}
}

func TestUnstageAtAPathOtherThanTheRetainedOneTouchesNothing(t *testing.T) {
	mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	ns := newStateNode(t, privateDir(t), mi, mn, mm)
	retained, requested := t.TempDir(), t.TempDir()
	ns.staged["v1"] = &stagedVolumeInfo{nqn: stateV1NQN, transport: transportNVMe, stagingPath: retained, replicationFactor: "1"}
	mm.mounted[requested] = true
	_, err := ns.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "v1", StagingTargetPath: requested})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unstage at a path other than the retained one: %v, want FailedPrecondition", err)
	}
	for _, c := range mm.calls {
		if strings.HasPrefix(c, "unmount:") {
			t.Fatalf("unmounted: %v", mm.calls)
		}
	}
	if len(mi.calls)+len(mn.calls) != 0 {
		t.Fatalf("dropped a session or path: iscsi=%v nvme=%v", mi.calls, mn.calls)
	}
	if ns.staged["v1"] == nil {
		t.Fatal("retained state was dropped")
	}
}

// The node derives a volume's target exactly as the master names it: the
// prefix and the raw volume id. Ids that differ only in case, '.', '_' or '-'
// have different targets, so an unstage without a record never reaches another
// volume's target.
func TestUnstageWithoutARecordDerivesTheMastersTargetName(t *testing.T) {
	const iqnPrefix = "iqn.2026-05.example.v3"
	for _, pair := range [][2]string{{"a_b", "a-b"}, {"A", "a"}, {"v.1", "v-1"}} {
		id, other := pair[0], pair[1]
		t.Run(id, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			own := stateNQNPrefix + ":" + id
			mn.connected[own] = true
			mn.connected[stateNQNPrefix+":"+other] = true
			staging := t.TempDir()
			mm.mounted[staging] = true
			if _, err := ns.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: id, StagingTargetPath: staging}); err != nil {
				t.Fatalf("unstage %q: %v", id, err)
			}
			calls := append(append([]string(nil), mi.calls...), mn.calls...)
			for _, call := range calls {
				if strings.HasSuffix(call, ":"+other) {
					t.Fatalf("unstage of %q reached the target of %q: %v", id, other, calls)
				}
			}
			if !slices.Contains(mn.calls, "disconnect:"+own) || !slices.Contains(mi.calls, "logout:"+iqnPrefix+":"+id) {
				t.Fatalf("unstage of %q did not act on its own targets: %v", id, calls)
			}
		})
	}
}

// An id the master would not accept has no derived target: an unstage without
// a record logs out and disconnects nothing.
func TestUnstageWithoutARecordDerivesNoTargetForAnIDTheMasterRejects(t *testing.T) {
	for _, id := range []string{"a b", "a/b", "a:b"} {
		t.Run(id, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			mn.connected[stateNQNPrefix+":a-b"] = true
			mn.connected[stateNQNPrefix+":"+id] = true
			staging := t.TempDir()
			mm.mounted[staging] = true
			_, _ = ns.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: id, StagingTargetPath: staging})
			for _, call := range append(append([]string(nil), mi.calls...), mn.calls...) {
				if strings.HasPrefix(call, "logout:") || strings.HasPrefix(call, "disconnect") {
					t.Fatalf("unstage of %q acted on a derived target: %v %v", id, mi.calls, mn.calls)
				}
			}
		})
	}
}

// The derived target is the master's name, prefix:volume id, for both transports.
func TestTheDerivedTargetIsTheMastersName(t *testing.T) {
	mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	ns := newStateNode(t, privateDir(t), mi, mn, mm)
	for _, id := range []string{"v1", "V1", "a_b", "v.1", "pvc-0a1b"} {
		if got, want := ns.derivedTarget(transportNVMe, id), stateNQNPrefix+":"+id; got != want {
			t.Fatalf("NVMe target of %q = %q, want %q", id, got, want)
		}
		if got, want := ns.derivedTarget(transportISCSI, id), "iqn.2026-05.example.v3:"+id; got != want {
			t.Fatalf("iSCSI target of %q = %q, want %q", id, got, want)
		}
	}
}

// A recordless mount of a volume whose id has uppercase letters or
// punctuation is adopted when the kernel shows the master's target for it.
func TestARecordlessMountIsAdoptedForAnIDWithUppercaseOrPunctuation(t *testing.T) {
	for _, id := range []string{"V1", "v.1", "a_b"} {
		t.Run(id, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			nqn := stateNQNPrefix + ":" + id
			staging := t.TempDir()
			mm.mounted[staging] = true
			mn.connected[nqn] = true
			mn.connectedPaths[mockNVMePathKey(nqn, FrontendTransportTCP, "127.0.0.1:4420")] = true
			mm.mountedTargets = map[string][2]string{staging: {transportNVMe, nqn}}
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
				VolumeId: id, StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
				VolumeContext:  map[string]string{"replicationFactor": "1"},
				PublishContext: map[string]string{"protocol": "nvme", "nvmeAddr": "127.0.0.1:4420", "nqn": nqn},
			})
			if err != nil {
				t.Fatalf("mounted retry of %q: %v", id, err)
			}
			if rec, state, err := ns.state.read(id); state != recordValid || rec.Target != nqn {
				t.Fatalf("record of %q after adoption: %+v state=%v err=%v", id, rec, state, err)
			}
		})
	}
}

// A record whose rename succeeded but whose directory sync failed is visible
// but not durable. A mounted retry that finds it settles it (syncs the
// directory) before succeeding, and refuses, keeping the mount and its paths,
// while it cannot.
func TestAMountedRetrySettlesARecordWhoseCommitFailed(t *testing.T) {
	mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	ns := newStateNode(t, privateDir(t), mi, mn, mm)
	orig := syncDirPath
	t.Cleanup(func() { syncDirPath = orig })
	syncDirPath = func(string) error { return errors.New("io error") }
	mm.unmountErr = errors.New("busy")
	staging := t.TempDir()
	req := &csipb.NodeStageVolumeRequest{
		VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
		VolumeContext:  map[string]string{"replicationFactor": "1"},
		PublishContext: map[string]string{"protocol": "nvme", "nvmeAddr": "127.0.0.1:4420", "nqn": stateV1NQN},
	}
	if _, err := ns.NodeStageVolume(context.Background(), req); err == nil {
		t.Fatal("stage succeeded although its record commit failed")
	}
	if !mm.mounted[staging] {
		t.Fatal("the mount was not kept after its unmount failed")
	}
	if _, state, _ := ns.state.read("v1"); state != recordValid {
		t.Fatalf("record state %v after a failed directory sync, want visible", state)
	}
	mm.mountedTargets = map[string][2]string{staging: {transportNVMe, stateV1NQN}}
	mi.calls, mn.calls = nil, nil
	if _, err := ns.NodeStageVolume(context.Background(), req); err == nil {
		t.Fatal("mounted retry succeeded although the record is still not durable")
	}
	assertNoPathChange(t, append(mi.calls, mn.calls...))
	synced := 0
	syncDirPath = func(string) error { synced++; return nil }
	if _, err := ns.NodeStageVolume(context.Background(), req); err != nil {
		t.Fatalf("mounted retry once the directory syncs: %v", err)
	}
	if synced == 0 {
		t.Fatal("the mounted retry succeeded without settling the record")
	}
}

// A refusal for an unusable record names the record's file, so an operator
// can clear it.
func TestARefusalForAnUnusableRecordNamesItsFile(t *testing.T) {
	mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
	ns := newStateNode(t, privateDir(t), mi, mn, mm)
	if err := os.WriteFile(ns.state.path("v1"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	staging := t.TempDir()
	mm.mounted[staging] = true
	_, err := ns.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{VolumeId: "v1", StagingTargetPath: staging})
	if err == nil || !strings.Contains(err.Error(), ns.state.path("v1")) {
		t.Fatalf("refusal %v does not name the record file %s", err, ns.state.path("v1"))
	}
}

// A fresh stage whose record cannot be written refuses before it logs in,
// connects or mounts: an unusable state directory, an unusable record, or a
// staging path another volume's record holds.
func TestAFreshStageRefusesBeforeAttachingWhenItsRecordCannotBeWritten(t *testing.T) {
	cases := []struct {
		name string
		node func(t *testing.T, mi *mockISCSIUtil, mn *mockNVMeUtil, mm *mockMountUtil, staging string) *NodeServer
	}{
		{"unusable state directory", func(t *testing.T, mi *mockISCSIUtil, mn *mockNVMeUtil, mm *mockMountUtil, staging string) *NodeServer {
			ns := NewNodeServer(NodeConfig{NodeID: "node-a", IQNPrefix: "iqn.2026-05.example.v3", NQNPrefix: stateNQNPrefix,
				ISCSIUtil: mi, NVMeUtil: mn, MountUtil: mm, StateDir: filepath.Join(t.TempDir(), "missing", "state")})
			if ns.stateErr == nil {
				t.Fatal("the state directory opened although its parent is missing")
			}
			return ns
		}},
		{"own record unusable", func(t *testing.T, mi *mockISCSIUtil, mn *mockNVMeUtil, mm *mockMountUtil, staging string) *NodeServer {
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			if err := os.WriteFile(ns.state.path("v1"), []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
			return ns
		}},
		{"another volume's record unusable", func(t *testing.T, mi *mockISCSIUtil, mn *mockNVMeUtil, mm *mockMountUtil, staging string) *NodeServer {
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			if err := os.WriteFile(ns.state.path("v2"), []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
			return ns
		}},
		{"own record usable, a later one unusable", func(t *testing.T, mi *mockISCSIUtil, mn *mockNVMeUtil, mm *mockMountUtil, staging string) *NodeServer {
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			if err := ns.state.write(nodeRecord{VolumeID: "v1", Transport: transportNVMe, Target: stateV1NQN, StagingPath: staging, ReplicationFactor: "1"}); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(ns.state.path("v2"), []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
			return ns
		}},
		{"staging path recorded for another volume", func(t *testing.T, mi *mockISCSIUtil, mn *mockNVMeUtil, mm *mockMountUtil, staging string) *NodeServer {
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			if err := ns.state.write(nodeRecord{VolumeID: "v2", Transport: transportNVMe, Target: stateV2NQN, StagingPath: staging, ReplicationFactor: "1"}); err != nil {
				t.Fatal(err)
			}
			return ns
		}},
	}
	publish := map[string]map[string]string{
		"iscsi": {"iscsiAddr": "127.0.0.1:3260", "iqn": "iqn.2026-05.example.v3:v1"},
		"nvme":  {"protocol": "nvme", "nvmeAddr": "127.0.0.1:4420", "nqn": stateV1NQN},
	}
	for _, tc := range cases {
		for _, transport := range []string{"iscsi", "nvme"} {
			for _, rf := range []string{"1", "3"} {
				t.Run(tc.name+"/"+transport+"/rf="+rf, func(t *testing.T) {
					mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
					staging := t.TempDir()
					ns := tc.node(t, mi, mn, mm, staging)
					_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
						VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
						VolumeContext: map[string]string{"replicationFactor": rf}, PublishContext: publish[transport],
					})
					if status.Code(err) != codes.FailedPrecondition {
						t.Fatalf("fresh stage: %v, want FailedPrecondition", err)
					}
					for _, call := range slices.Concat(mi.calls, mn.calls, mm.calls) {
						for _, attach := range []string{"discovery:", "login:", "connect:", "formatandmount:"} {
							if strings.HasPrefix(call, attach) {
								t.Fatalf("the refused stage attached the volume: iscsi=%v nvme=%v mount=%v", mi.calls, mn.calls, mm.calls)
							}
						}
					}
				})
			}
		}
	}
}
