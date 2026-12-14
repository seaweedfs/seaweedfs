package csi

import (
	"context"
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
	ns.lookup = lookupFunc(func(ctx context.Context, volume, node string) (PublishTarget, error) {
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
