package csi

import (
	"context"
	"errors"
	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"strings"
	"testing"
	"time"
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
// no longer remembers, a hand-made connect): one to another replica refuses
// the stage with nothing logged out or disconnected.
func TestFreshStageOfAReplicatedVolumeWithALeftoverPathIsRefused(t *testing.T) {
	for _, c := range []struct {
		name, proto, leftover string
		restart               bool
	}{
		{"nvme other replica after restart", transportNVMe, "127.0.0.1:4420", true},
		{"iscsi other replica after restart", transportISCSI, "127.0.0.1:3260", true},
		{"nvme hand-made path to another replica, nothing staged", transportNVMe, "127.0.0.1:4420", false},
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

// A session or path to exactly the target address is reused, not refused and
// not dropped: a kubelet retry after a stage that connected and then failed
// (here: the mount failed, or the plugin died before its cleanup) succeeds.
func TestRetryOfAReplicatedStageReusesItsOwnSessionOrPath(t *testing.T) {
	for _, proto := range []string{transportNVMe, transportISCSI} {
		t.Run(proto+" mount failed", func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			ns := newTestNodeWithNVMe(mi, mn, mm)
			req := replicatedStageRequest(t, proto)
			mm.formatAndMountErr = errors.New("mkfs failed")
			if _, err := ns.NodeStageVolume(context.Background(), req); err == nil {
				t.Fatal("first stage: want the mount failure")
			}
			mm.formatAndMountErr = nil
			if _, err := ns.NodeStageVolume(context.Background(), req); err != nil {
				t.Fatalf("retry after a mount failure: %v (calls %v %v)", err, mi.calls, mn.calls)
			}
		})
		t.Run(proto+" left connected", func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			ns := newTestNodeWithNVMe(mi, mn, mm)
			req := replicatedStageRequest(t, proto)
			if proto == transportNVMe {
				mn.connected["nqn.2026-05.io.seaweedfs:v1"] = true
				mn.connectedPaths[mockNVMePathKey("nqn.2026-05.io.seaweedfs:v1", FrontendTransportTCP, "127.0.0.1:4421")] = true
			} else {
				mi.loggedIn["iqn.2026-05.example.v3:v1@127.0.0.1:3261"] = true
			}
			if _, err := ns.NodeStageVolume(context.Background(), req); err != nil {
				t.Fatalf("stage beside its own session or path: %v (calls %v %v)", err, mi.calls, mn.calls)
			}
			assertNoPathChange(t, append(mi.calls, mn.calls...))
		})
	}
}

// The session or path that a failed stage leaves is dropped by the unstage. A
// target that takes one host at a time refuses every other node until then.
func TestUnstageAfterAFailedStageLeavesNothingOnTheNode(t *testing.T) {
	for _, proto := range []string{transportNVMe, transportISCSI} {
		t.Run(proto, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			req := replicatedStageRequest(t, proto)
			mm.formatAndMountErr = errors.New("mount: structure needs cleaning")
			_, err := ns.NodeStageVolume(context.Background(), req)
			if status.Code(err) != codes.Aborted || !strings.Contains(err.Error(), "structure needs cleaning") {
				t.Fatalf("stage: err=%v, want Aborted with the reason", err)
			}
			if len(mi.loggedIn)+len(mn.connectedPaths) != 1 {
				t.Fatalf("the stage keeps its session or path for a retry: %v %v", mi.loggedIn, mn.connectedPaths)
			}
			// Twice: kubelet calls again after an answer it did not get.
			for range 2 {
				if _, err := ns.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{
					VolumeId: "v1", StagingTargetPath: req.StagingTargetPath}); err != nil {
					t.Fatalf("unstage: %v", err)
				}
				if len(mi.loggedIn)+len(mn.connectedPaths) != 0 {
					t.Fatalf("left on the node: %v %v", mi.loggedIn, mn.connectedPaths)
				}
			}
		})
	}
}

// A failure after this stage's login or connect is not final, also where the
// same failure before it refuses.
func TestAFailureAfterTheLoginOrConnectIsNotFinal(t *testing.T) {
	const nqn, iqn = "nqn.2026-05.io.seaweedfs:v1", "iqn.2026-05.example.v3:v1"
	for name, c := range map[string]struct {
		setup   func(mi *mockISCSIUtil, mn *mockNVMeUtil)
		publish map[string]string
		reason  string
	}{
		"nvme stale path that cannot be disconnected": {
			func(_ *mockISCSIUtil, mn *mockNVMeUtil) {
				mn.afterConnect = func() {
					mn.extraPaths = []NVMeConnectedPath{{Addr: "127.0.0.1:4999", Transport: FrontendTransportTCP, State: "live"}}
				}
			},
			map[string]string{"protocol": "nvme", "nqn": nqn, "nvmeAddr": "127.0.0.1:4421"},
			"no controller for scoped disconnect",
		},
		"iscsi device that does not come up": {
			func(mi *mockISCSIUtil, _ *mockNVMeUtil) { mi.getDeviceErr = errors.New("timeout waiting for device") },
			map[string]string{"protocol": "iscsi", "iqn": iqn, "iscsiAddr": "127.0.0.1:3260"},
			"timeout waiting for device",
		},
	} {
		t.Run(name, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			c.setup(mi, mn)
			ns := newTestNodeWithNVMe(mi, mn, mm)
			_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
				VolumeId: "v1", StagingTargetPath: t.TempDir(), VolumeCapability: testVolumeCapability(),
				VolumeContext: map[string]string{"replicationFactor": "1"}, PublishContext: c.publish})
			if status.Code(err) != codes.Aborted || !strings.Contains(err.Error(), c.reason) {
				t.Fatalf("stage: err=%v, want Aborted with %q", err, c.reason)
			}
		})
	}
}

type unreadableSessions struct{ *mockISCSIUtil }

func (unreadableSessions) SessionPortals(context.Context, string) ([]string, error) {
	return nil, errors.New("inventory unreadable")
}

type unreadablePaths struct{ *mockNVMeUtil }

func (unreadablePaths) ListPaths(context.Context, string) ([]NVMeConnectedPath, error) {
	return nil, errors.New("inventory unreadable")
}

// A stage that cannot read what is on the node stays final: the session or path
// there may be another's, and an unstage would drop it.
func TestAStageThatCannotReadTheInventoryIsNotUnstaged(t *testing.T) {
	for _, proto := range []string{transportNVMe, transportISCSI} {
		t.Run(proto, func(t *testing.T) {
			mi, mn := newMockISCSIUtil(), newMockNVMeUtil()
			ns := newTestNodeWithNVMe(mi, mn, newMockMountUtil())
			ns.iscsiUtil, ns.nvmeUtil = unreadableSessions{mi}, unreadablePaths{mn}
			_, err := ns.NodeStageVolume(context.Background(), replicatedStageRequest(t, proto))
			if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "inventory unreadable") {
				t.Fatalf("stage: err=%v, want Internal", err)
			}
			if len(mi.loggedIn)+len(mn.connectedPaths) != 0 {
				t.Fatalf("the stage attached: %v %v", mi.loggedIn, mn.connectedPaths)
			}
		})
	}
}

// Kubelet drops a volume it holds as possibly staged on any final code. So a
// retry of a failed stage is not final either when it cannot read the node,
// until the unstage.
func TestARetryOfAFailedStageThatCannotReadTheInventoryIsNotFinal(t *testing.T) {
	for _, proto := range []string{transportNVMe, transportISCSI} {
		t.Run(proto, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			ns := newStateNode(t, privateDir(t), mi, mn, mm)
			req := replicatedStageRequest(t, proto)
			stage := func(req *csipb.NodeStageVolumeRequest, want codes.Code, reason string) {
				t.Helper()
				if _, err := ns.NodeStageVolume(context.Background(), req); status.Code(err) != want || !strings.Contains(err.Error(), reason) {
					t.Fatalf("stage: err=%v, want %v with %q", err, want, reason)
				}
			}
			mm.formatAndMountErr = errors.New("mkfs failed")
			stage(req, codes.Aborted, "mkfs failed")
			ns.iscsiUtil, ns.nvmeUtil = unreadableSessions{mi}, unreadablePaths{mn}
			stage(replicatedStageRequest(t, proto), codes.Internal, "inventory unreadable") // another staging path
			stage(req, codes.Aborted, "inventory unreadable")
			if _, err := ns.NodeUnstageVolume(context.Background(), &csipb.NodeUnstageVolumeRequest{
				VolumeId: "v1", StagingTargetPath: req.StagingTargetPath}); err != nil {
				t.Fatalf("unstage: %v", err)
			}
			if len(mi.loggedIn)+len(mn.connectedPaths) != 0 {
				t.Fatalf("left on the node: %v %v", mi.loggedIn, mn.connectedPaths)
			}
			stage(req, codes.Internal, "inventory unreadable")
		})
	}
}

// A session or path that was there before the stage may serve a mount at
// another staging path that the node has no record of. An unstage would drop
// it, so a failure is final until its device is known to be mounted nowhere.
func TestAReusedSessionOrPathIsNotUnstagedBeforeItsDeviceIsKnown(t *testing.T) {
	const nqn, iqn = "nqn.2026-05.io.seaweedfs:v1", "iqn.2026-05.example.v3:v1"
	for _, v := range []struct{ proto, rf string }{{transportNVMe, "3"}, {transportNVMe, "1"}, {transportISCSI, "3"}} {
		for _, c := range []struct {
			name  string
			setup func(mi *mockISCSIUtil, mn *mockNVMeUtil, mm *mockMountUtil)
			want  codes.Code
		}{
			{"device lookup fails", func(mi *mockISCSIUtil, mn *mockNVMeUtil, _ *mockMountUtil) {
				mi.getDeviceErr, mn.getDeviceErr = errors.New("no device"), errors.New("no device")
			}, codes.Internal},
			{"several devices", func(mi *mockISCSIUtil, mn *mockNVMeUtil, _ *mockMountUtil) {
				mi.getDeviceErr, mn.getDeviceErr = errors.New("no device"), &nvmeDeviceNotUniqueError{}
			}, codes.Internal},
			{"mounted nowhere, mount fails", func(_ *mockISCSIUtil, _ *mockNVMeUtil, mm *mockMountUtil) {
				mm.formatAndMountErr = errors.New("mkfs failed")
			}, codes.Aborted},
			{"mounted elsewhere, mount fails", func(mi *mockISCSIUtil, mn *mockNVMeUtil, mm *mockMountUtil) {
				mm.formatAndMountErr = errors.New("mkfs failed")
				mm.deviceMounts = map[string][]string{mi.getDeviceResult: {"/other"}, mn.getDeviceResult: {"/other"}}
			}, map[string]codes.Code{"1": codes.Internal, "3": codes.FailedPrecondition}[v.rf]},
		} {
			t.Run(v.proto+" rf "+v.rf+" "+c.name, func(t *testing.T) {
				mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
				req := replicatedStageRequest(t, v.proto)
				req.VolumeContext["replicationFactor"] = v.rf
				if v.proto == transportNVMe {
					mn.connected[nqn], mn.connectedPaths[mockNVMePathKey(nqn, FrontendTransportTCP, "127.0.0.1:4421")] = true, true
				} else {
					mi.loggedIn[iqn+"@127.0.0.1:3261"] = true
				}
				c.setup(mi, mn, mm)
				if _, err := newTestNodeWithNVMe(mi, mn, mm).NodeStageVolume(context.Background(), req); status.Code(err) != c.want {
					t.Fatalf("stage: err=%v, want %v", err, c.want)
				}
			})
		}
	}
}

// A single-replica volume staged at one portal keeps that session when a stage
// of it elsewhere, over two other portals, fails at its second login.
func TestAFailedLoginKeepsASessionAtAnotherPortal(t *testing.T) {
	const iqn, first, second, third = "iqn.2026-05.example.v3:v1", "127.0.0.1:3260", "127.0.0.1:3261", "127.0.0.1:3262"
	mi := newMockISCSIUtil()
	ns := newTestNodeWithNVMe(mi, newMockNVMeUtil(), newMockMountUtil())
	stage := func(publish map[string]string) error {
		publish["protocol"], publish["iqn"] = "iscsi", iqn
		_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
			VolumeId: "v1", StagingTargetPath: t.TempDir(), VolumeCapability: testVolumeCapability(),
			VolumeContext: map[string]string{"replicationFactor": "1"}, PublishContext: publish})
		return err
	}
	if err := stage(map[string]string{"iscsiAddr": first}); err != nil {
		t.Fatal(err)
	}
	mi.afterLogin = func() { mi.loginErr = errors.New("connection refused") }
	err := stage(map[string]string{"iscsiAddrs": second + "," + third, "stage2_multipath": "true"})
	if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "connection refused") {
		t.Fatalf("second stage: err=%v, want Internal: an unstage would drop the first one's session", err)
	}
	if len(mi.loggedIn) != 1 || !mi.loggedIn[iqn+"@"+first] {
		t.Fatalf("sessions %v, want only the one at %s", mi.loggedIn, first)
	}
}

// A single-replica stage over two portals leaves no session of its own: it
// refuses a session it does not know before its first login, and a login that
// fails takes back the one before it. So the retry does not find its own
// session and refuse it.
func TestAFailedMultipathStageLeavesNoSessionOfItsOwn(t *testing.T) {
	const iqn, first, second = "iqn.2026-05.example.v3:v1", "127.0.0.1:3260", "127.0.0.1:3261"
	stageTwice := func(t *testing.T, mi *mockISCSIUtil, want codes.Code, left int) {
		ns := newTestNodeWithNVMe(mi, newMockNVMeUtil(), newMockMountUtil())
		req := &csipb.NodeStageVolumeRequest{
			VolumeId: "v1", StagingTargetPath: t.TempDir(), VolumeCapability: testVolumeCapability(),
			VolumeContext:  map[string]string{"replicationFactor": "1"},
			PublishContext: map[string]string{"protocol": "iscsi", "iqn": iqn, "iscsiAddrs": first + "," + second, "stage2_multipath": "true"}}
		for try := range 2 {
			if _, err := ns.NodeStageVolume(context.Background(), req); status.Code(err) != want {
				t.Fatalf("try %d: err=%v, want %v", try, err, want)
			}
			if len(mi.loggedIn) != left {
				t.Fatalf("try %d: sessions %v, want %d", try, mi.loggedIn, left)
			}
		}
	}
	t.Run("the second portal has a session", func(t *testing.T) {
		mi := newMockISCSIUtil()
		mi.loggedIn[iqn+"@"+second] = true
		stageTwice(t, mi, codes.FailedPrecondition, 1)
		for _, call := range mi.calls {
			if strings.HasPrefix(call, "login:") || strings.HasPrefix(call, "logout:") {
				t.Fatalf("the refused stage touched a session: %v", mi.calls)
			}
		}
	})
	t.Run("the second login fails", func(t *testing.T) {
		mi := newMockISCSIUtil()
		mi.afterLogin = func() { mi.loginErr = errors.New("connection refused") }
		stageTwice(t, mi, codes.Aborted, 0)
	})
}

// A path that does not come up fails the stage, it does not refuse it.
func TestAPathThatDoesNotComeUpIsAFailure(t *testing.T) {
	ns := newTestNodeWithNVMe(newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil())
	err := ns.waitForNVMePathsConnected(context.Background(), "nqn.2026-05.io.seaweedfs:v1", FrontendTransportTCP, []string{"127.0.0.1:4421"}, time.Millisecond)
	if status.Code(err) != codes.Internal {
		t.Fatalf("err=%v, want Internal, which the stage answers as Aborted", err)
	}
}

func replicatedStageRequest(t *testing.T, proto string) *csipb.NodeStageVolumeRequest {
	pub := map[string]string{"protocol": proto, "nqn": "nqn.2026-05.io.seaweedfs:v1", "nvmeAddr": "127.0.0.1:4421"}
	if proto == transportISCSI {
		pub = map[string]string{"protocol": proto, "iqn": "iqn.2026-05.example.v3:v1", "iscsiAddr": "127.0.0.1:3261"}
	}
	return &csipb.NodeStageVolumeRequest{
		VolumeId: "v1", StagingTargetPath: t.TempDir(), VolumeCapability: testVolumeCapability(),
		VolumeContext: map[string]string{"replicationFactor": "3"}, PublishContext: pub}
}

// A fresh replicated stage never disconnects or logs out anything at any step:
// not after a failed connect or login, not after a failed device lookup or
// mount, and not when another replica's path or session arrives beside its own
// connect (then it refuses and leaves it).
func TestReplicatedStageNeverDropsAPathAtAnyStep(t *testing.T) {
	const nqn, iqn = "nqn.2026-05.io.seaweedfs:v1", "iqn.2026-05.example.v3:v1"
	for _, c := range []struct {
		name, proto string
		setup       func(mi *mockISCSIUtil, mn *mockNVMeUtil, mm *mockMountUtil)
		refused     bool
	}{
		{"nvme connect fails after making its path", transportNVMe, func(_ *mockISCSIUtil, mn *mockNVMeUtil, _ *mockMountUtil) {
			mn.connectErr, mn.connectCreatesPathOnError = errors.New("connect timed out"), true
		}, false},
		{"nvme device lookup fails", transportNVMe, func(_ *mockISCSIUtil, mn *mockNVMeUtil, _ *mockMountUtil) {
			mn.getDeviceErr = errors.New("no namespace")
		}, false},
		{"nvme mount fails", transportNVMe, func(_ *mockISCSIUtil, _ *mockNVMeUtil, mm *mockMountUtil) {
			mm.formatAndMountErr = errors.New("mkfs failed")
		}, false},
		{"nvme another replica's path arrives beside the connect", transportNVMe, func(_ *mockISCSIUtil, mn *mockNVMeUtil, _ *mockMountUtil) {
			mn.afterConnect = func() { mn.connectedPaths[mockNVMePathKey(nqn, FrontendTransportTCP, "127.0.0.1:4420")] = true }
		}, true},
		{"iscsi login fails", transportISCSI, func(mi *mockISCSIUtil, _ *mockNVMeUtil, _ *mockMountUtil) {
			mi.loginErr = errors.New("login failed")
		}, false},
		{"iscsi device lookup fails", transportISCSI, func(mi *mockISCSIUtil, _ *mockNVMeUtil, _ *mockMountUtil) {
			mi.getDeviceErr = errors.New("no device")
		}, false},
		{"iscsi mount fails", transportISCSI, func(_ *mockISCSIUtil, _ *mockNVMeUtil, mm *mockMountUtil) {
			mm.formatAndMountErr = errors.New("mkfs failed")
		}, false},
		{"iscsi another replica's session arrives beside the login", transportISCSI, func(mi *mockISCSIUtil, _ *mockNVMeUtil, _ *mockMountUtil) {
			mi.afterLogin = func() { mi.loggedIn[iqn+"@127.0.0.1:3260"] = true }
		}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			c.setup(mi, mn, mm)
			ns := newTestNodeWithNVMe(mi, mn, mm)
			_, err := ns.NodeStageVolume(context.Background(), replicatedStageRequest(t, c.proto))
			if err == nil {
				t.Fatal("stage: want an error")
			}
			if c.refused && status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("stage: err=%v, want FailedPrecondition", err)
			}
			if !c.refused && status.Code(err) != codes.Aborted {
				t.Fatalf("stage: err=%v, want Aborted: after another code kubelet does not unstage the volume", err)
			}
			for _, call := range append(mi.calls, mn.calls...) {
				if strings.HasPrefix(call, "disconnect") || strings.HasPrefix(call, "logout:") {
					t.Fatalf("a replicated stage dropped a path: %v", append(mi.calls, mn.calls...))
				}
			}
		})
	}
}

// The final check after its own connect or login needs exactly one identified
// session or live path to the target: a second session at the same portal (a
// second SID), a second controller at the same address, no entry at all, or a
// path that is not live refuses the stage, with nothing logged out or
// disconnected. The initial inventory admits no duplicate either.
func TestReplicatedStageNeedsExactlyOneSessionOrLivePathAtItsFinalCheck(t *testing.T) {
	const nqn, iqn = "nqn.2026-05.io.seaweedfs:v1", "iqn.2026-05.example.v3:v1"
	key := mockNVMePathKey(nqn, FrontendTransportTCP, "127.0.0.1:4421")
	for _, c := range []struct {
		name, proto string
		setup       func(mi *mockISCSIUtil, mn *mockNVMeUtil)
	}{
		{"iscsi second SID at the same portal during login", transportISCSI, func(mi *mockISCSIUtil, _ *mockNVMeUtil) {
			mi.afterLogin = func() { mi.extraSessions = []string{"127.0.0.1:3261"} }
		}},
		{"iscsi session gone at the final check", transportISCSI, func(mi *mockISCSIUtil, _ *mockNVMeUtil) {
			mi.afterLogin = func() { delete(mi.loggedIn, iqn+"@127.0.0.1:3261") }
		}},
		{"iscsi two sessions at the same portal before the stage", transportISCSI, func(mi *mockISCSIUtil, _ *mockNVMeUtil) {
			mi.loggedIn[iqn+"@127.0.0.1:3261"] = true
			mi.extraSessions = []string{"127.0.0.1:3261"}
		}},
		{"nvme second controller at the same address during connect", transportNVMe, func(_ *mockISCSIUtil, mn *mockNVMeUtil) {
			mn.afterConnect = func() {
				mn.extraPaths = []NVMeConnectedPath{{Addr: "127.0.0.1:4421", Controller: "/dev/nvme9", Transport: FrontendTransportTCP, State: "live"}}
			}
		}},
		{"nvme path not live at the final check", transportNVMe, func(_ *mockISCSIUtil, mn *mockNVMeUtil) {
			mn.afterConnect = func() { mn.pathStates = map[string]string{key: "connecting"} }
		}},
		{"nvme two controllers at the same address before the stage", transportNVMe, func(_ *mockISCSIUtil, mn *mockNVMeUtil) {
			mn.connected[nqn] = true
			mn.connectedPaths[key] = true
			mn.extraPaths = []NVMeConnectedPath{{Addr: "127.0.0.1:4421", Controller: "/dev/nvme9", Transport: FrontendTransportTCP, State: "live"}}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
			c.setup(mi, mn)
			ns := newTestNodeWithNVMe(mi, mn, mm)
			_, err := ns.NodeStageVolume(context.Background(), replicatedStageRequest(t, c.proto))
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("stage: err=%v, want FailedPrecondition (calls %v %v)", err, mi.calls, mn.calls)
			}
			for _, call := range append(append([]string{}, mi.calls...), mn.calls...) {
				if strings.HasPrefix(call, "disconnect") || strings.HasPrefix(call, "logout:") || strings.HasPrefix(call, "formatandmount:") {
					t.Fatalf("a refused stage changed paths or mounted: %v %v %v", mi.calls, mn.calls, mm.calls)
				}
			}
			for _, call := range mm.calls {
				if strings.HasPrefix(call, "formatandmount:") {
					t.Fatalf("a refused stage mounted: %v", mm.calls)
				}
			}
		})
	}
}

// After a plugin restart a fresh stage of a replicated volume may find its
// exact-target session or path and reuse it, but if the device behind it is
// already mounted (at A, a staging path the node no longer remembers), or the
// mount table cannot be read, it refuses before formatting or mounting,
// touching nothing.
func TestReplicatedStageRefusesADeviceAlreadyMountedElsewhere(t *testing.T) {
	for _, proto := range []string{transportNVMe, transportISCSI} {
		for _, unreadable := range []bool{false, true} {
			name := proto + " mounted at A"
			if unreadable {
				name = proto + " mount table unreadable"
			}
			t.Run(name, func(t *testing.T) {
				mi, mn, mm := newMockISCSIUtil(), newMockNVMeUtil(), newMockMountUtil()
				device := "/dev/nvme1n1"
				if proto == transportNVMe {
					mn.connected["nqn.2026-05.io.seaweedfs:v1"] = true
					mn.connectedPaths[mockNVMePathKey("nqn.2026-05.io.seaweedfs:v1", FrontendTransportTCP, "127.0.0.1:4421")] = true
				} else {
					device = "/dev/sda"
					mi.loggedIn["iqn.2026-05.example.v3:v1@127.0.0.1:3261"] = true
				}
				if unreadable {
					mm.deviceMountsErr = errors.New("mountinfo unreadable")
				} else {
					mm.deviceMounts = map[string][]string{device: {"/var/lib/kubelet/staging-a"}}
				}
				ns := newTestNodeWithNVMe(mi, mn, mm)
				_, err := ns.NodeStageVolume(context.Background(), replicatedStageRequest(t, proto))
				if status.Code(err) != codes.FailedPrecondition {
					t.Fatalf("stage of a device mounted elsewhere: err=%v (mount calls %v)", err, mm.calls)
				}
				for _, call := range mm.calls {
					if strings.HasPrefix(call, "formatandmount:") {
						t.Fatalf("formatted or mounted a device mounted elsewhere: %v", mm.calls)
					}
				}
				assertNoPathChange(t, append(mi.calls, mn.calls...))
			})
		}
	}
}
