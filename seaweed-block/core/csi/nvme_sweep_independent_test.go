package csi

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// One pass of the mounted NVMe reconnect covers every mounted volume: a volume
// that is refused keeps its refusal and does not end the pass for the others.
// Here the native multipath mode cannot be read for the first volume the pass
// reaches and can be read again for the second, whose second path is missing.
func TestMountedNVMeReconnectPassGoesOnAfterARefusedVolume(t *testing.T) {
	const a, b = "127.0.0.1:4420", "127.0.0.1:4421"
	nqns := map[string]string{"v1": nvmeSubsysNQN, "v2": nvmeSubsysNQN + "-2"}
	mn, mm := newMockNVMeUtil(), newMockMountUtil()
	mn.nativeMultipathAnswers = []nativeMultipathAnswer{{err: errors.New("read multipath: input/output error")}}
	ns := NewNodeServer(NodeConfig{NodeID: "node-a", IQNPrefix: "iqn.2026-05.example.v3", NVMeUtil: mn, MountUtil: mm, EventReporter: &recordingEventReporter{}})
	for id, nqn := range nqns {
		mn.connected[nqn] = true
		mn.connectedPaths[mockNVMePathKey(nqn, FrontendTransportTCP, a)] = true
		staging := t.TempDir()
		mm.mounted[staging] = true
		for _, err := range []error{writeTransportFile(staging, transportNVMe), writeVolumeFile(staging, id), writeTargetFile(staging, nqn)} {
			if err != nil {
				t.Fatal(err)
			}
		}
		ns.staged[id] = &stagedVolumeInfo{nqn: nqn, nvmeAddr: a, nvmeAddrs: []string{a, b}, multipath: true, transport: transportNVMe, stagingPath: staging, replicationFactor: "1"}
	}

	res, err := ns.ReconcileMountedNVMeVolumes(context.Background())
	if err == nil || !strings.Contains(err.Error(), "not known") {
		t.Fatalf("the refused volume's reason is lost: %v", err)
	}
	if res.Checked != 2 || res.Failed != 1 || res.Reconnected != 1 {
		t.Fatalf("checked=%d failed=%d reconnected=%d (err=%v), want 2 checked, 1 failed, 1 reconnected", res.Checked, res.Failed, res.Reconnected, err)
	}
	if c := connectCalls(mn.calls); len(c) != 1 || !strings.Contains(c[0], b) {
		t.Fatalf("connects %v, want the other volume's missing path %s", c, b)
	}
}

// Only the end of the pass's own context stops the pass: with it ended, no
// further volume is checked and the reason is returned.
func TestMountedNVMeReconnectPassStopsWhenItsContextEnds(t *testing.T) {
	ns, _, _, _, _, _ := mountedReplicatedFixture(t, transportNVMe, "1")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	res, err := ns.ReconcileMountedNVMeVolumes(ctx)
	if !errors.Is(err, context.Canceled) || res.Checked != 0 {
		t.Fatalf("checked=%d err=%v, want nothing checked and context.Canceled", res.Checked, err)
	}
}
