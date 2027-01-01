package csi

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
)

type lookupFunc func(context.Context, string, string) (PublishTarget, error)

func (f lookupFunc) LookupPublishTarget(ctx context.Context, volume, node string) (PublishTarget, error) {
	return f(ctx, volume, node)
}

// The reconnect loop holds the volume's operation lock from its read of the
// staged state through connect, prune and the staged-state write, so an
// Unstage + Stage of the same volume cannot land between its check and its
// act: the loop never connects the old address under the new mount or
// overwrites the new staged state.
func TestReconnectLoopDoesNotActOnAVolumeRestagedAfterItsCheck(t *testing.T) {
	ns, _, mn, mm, staging, target := mountedReplicatedFixture(t, transportNVMe, "1")
	mn.connected[target] = true
	mn.connectedPaths[mockNVMePathKey(target, FrontendTransportTCP, "127.0.0.1:4420")] = true
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a := PublishTarget{VolumeID: "v1", Protocol: ProtocolNVMe, NQN: target, NVMeAddr: "127.0.0.1:4420", NSID: 1}
	b := a
	b.NVMeAddr = "127.0.0.1:4421"
	restaged := make(chan error, 1)
	calls := 0
	// The restage below runs on the test's context: the lookup's context is
	// the reconnect pass's own, which ends with the pass.
	ns.lookup = lookupFunc(func(_ context.Context, volume, node string) (PublishTarget, error) {
		calls++
		if calls != 1 {
			return b, nil
		}
		// The loop passed its RF1 check and waits here. Another actor
		// unstages the volume and stages it again as RF3 at address B.
		go func() {
			if _, err := ns.NodeUnstageVolume(ctx, &csipb.NodeUnstageVolumeRequest{VolumeId: "v1", StagingTargetPath: staging}); err != nil {
				restaged <- err
				return
			}
			_, err := ns.NodeStageVolume(ctx, &csipb.NodeStageVolumeRequest{
				VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
				PublishContext: publishContext(b), VolumeContext: map[string]string{"replicationFactor": "3"},
			})
			restaged <- err
		}()
		select {
		case err := <-restaged:
			// No lock: the restage completed inside the loop's window.
			restaged <- err
		case <-time.After(200 * time.Millisecond):
		}
		return a, nil
	})
	if _, err := ns.ReconcileMountedNVMeVolumes(ctx); err != nil {
		t.Logf("reconcile: %v", err)
	}
	if err := <-restaged; err != nil {
		t.Fatalf("restage: %v", err)
	}
	ns.stagedMu.Lock()
	info := ns.staged["v1"]
	ns.stagedMu.Unlock()
	if info == nil || info.replicationFactor != "3" || info.nvmeAddr != "127.0.0.1:4421" {
		t.Fatalf("staged state after the restage = %+v, want RF3 at 127.0.0.1:4421", info)
	}
	if !mm.mounted[staging] {
		t.Fatal("the new mount is gone")
	}
	if mn.connectedPaths[mockNVMePathKey(target, FrontendTransportTCP, "127.0.0.1:4420")] ||
		!mn.connectedPaths[mockNVMePathKey(target, FrontendTransportTCP, "127.0.0.1:4421")] {
		t.Fatalf("paths after the restage = %v, want only 127.0.0.1:4421; calls=%v", mn.connectedPaths, mn.calls)
	}
}

type blockingConnectNVMe struct {
	*mockNVMeUtil
	entered chan struct{}
	release chan struct{}
}

func (b *blockingConnectNVMe) Connect(ctx context.Context, transport FrontendTransport, addr, nqn string, replicated bool) error {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.release:
		return nil
	}
}

// A reconnect pass that hangs in the kernel (a blocked nvme connect) gives the
// volume's lock back within its own deadline, so an Unstage of the volume is
// not held until the caller gives up.
func TestAHungReconnectReleasesTheVolumeLockWithinItsDeadline(t *testing.T) {
	prev := mountedNVMeReconcileTimeout
	mountedNVMeReconcileTimeout = 200 * time.Millisecond
	defer func() { mountedNVMeReconcileTimeout = prev }()

	ns, _, mn, _, staging, target := mountedReplicatedFixture(t, transportNVMe, "1")
	mn.connected[target] = true // the published path itself is missing
	blocking := &blockingConnectNVMe{mockNVMeUtil: mn, entered: make(chan struct{}, 1), release: make(chan struct{})}
	defer close(blocking.release)
	ns.nvmeUtil = blocking
	ns.lookup = lookupFunc(func(context.Context, string, string) (PublishTarget, error) {
		return PublishTarget{VolumeID: "v1", Protocol: ProtocolNVMe, NQN: target, NVMeAddr: "127.0.0.1:4420", NSID: 1}, nil
	})

	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		_, _ = ns.ReconcileMountedNVMeVolumes(context.Background())
	}()
	select {
	case <-blocking.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the reconnect pass did not reach nvme connect")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := ns.NodeUnstageVolume(ctx, &csipb.NodeUnstageVolumeRequest{VolumeId: "v1", StagingTargetPath: staging}); err != nil {
		t.Fatalf("Unstage behind a hung reconnect pass: %v", err)
	}
	select {
	case <-loopDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the reconnect pass did not end")
	}
}

// publishWindowMount runs a hook when NodePublishVolume asks whether its target
// is mounted, which it does after its replicated-path check and before the
// bind, and records whether a bind happened after the hook's restage landed.
type publishWindowMount struct {
	MountUtil
	target      string
	inWindow    func()
	restaged    func() bool
	staleBind   bool
	windowCalls int
}

func (p *publishWindowMount) IsMounted(ctx context.Context, target string) (bool, error) {
	if target == p.target {
		p.windowCalls++
		if p.windowCalls == 1 {
			p.inWindow()
		}
	}
	return p.MountUtil.IsMounted(ctx, target)
}

func (p *publishWindowMount) BindMount(ctx context.Context, source, target string, readOnly bool) error {
	if target == p.target && p.restaged() {
		p.staleBind = true
	}
	return p.MountUtil.BindMount(ctx, source, target, readOnly)
}

// NodePublishVolume holds the volume's operation lock from its check through
// the bind: an Unstage + Stage of the volume as RF3 cannot land between them,
// so a pod is never bound to a mount the check did not see.
func TestNodePublishDoesNotBindAVolumeRestagedAfterItsCheck(t *testing.T) {
	ns, _, mn, mm, staging, nqn := mountedReplicatedFixture(t, transportNVMe, "1")
	if err := writeReplicationFactorFile(staging, "1"); err != nil {
		t.Fatal(err)
	}
	podTarget := filepath.Join(t.TempDir(), "pod")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b := PublishTarget{VolumeID: "v1", Protocol: ProtocolNVMe, NQN: nqn, NVMeAddr: "127.0.0.1:4421", NSID: 1}
	var done atomic.Bool
	restaged := make(chan error, 1)
	window := &publishWindowMount{MountUtil: mm, target: podTarget, restaged: done.Load}
	window.inWindow = func() {
		go func() {
			if _, err := ns.NodeUnstageVolume(ctx, &csipb.NodeUnstageVolumeRequest{VolumeId: "v1", StagingTargetPath: staging}); err != nil {
				restaged <- err
				return
			}
			_, err := ns.NodeStageVolume(ctx, &csipb.NodeStageVolumeRequest{
				VolumeId: "v1", StagingTargetPath: staging, VolumeCapability: testVolumeCapability(),
				PublishContext: publishContext(b), VolumeContext: map[string]string{"replicationFactor": "3"},
			})
			if err == nil {
				// The new RF3 mount then holds two paths.
				mn.connectedPaths[mockNVMePathKey(nqn, FrontendTransportTCP, "127.0.0.1:4422")] = true
				done.Store(true)
			}
			restaged <- err
		}()
		select {
		case err := <-restaged:
			restaged <- err
		case <-time.After(200 * time.Millisecond):
		}
	}
	ns.mountUtil = window

	_, publishErr := ns.NodePublishVolume(ctx, &csipb.NodePublishVolumeRequest{
		VolumeId: "v1", StagingTargetPath: staging, TargetPath: podTarget,
		VolumeCapability: testVolumeCapability(),
	})
	if err := <-restaged; err != nil {
		t.Fatalf("restage: %v", err)
	}
	if window.staleBind {
		t.Fatalf("the pod was bound after the volume was restaged as RF3 behind the check (publish err=%v)", publishErr)
	}
}
