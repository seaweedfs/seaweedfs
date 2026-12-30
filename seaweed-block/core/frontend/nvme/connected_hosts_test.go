package nvme_test

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

func waitHosts(t *testing.T, got func() int, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for got() != want && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := got(); n != want {
		t.Fatalf("ConnectedHosts = %d; want %d", n, want)
	}
}

// ConnectedHosts counts the host connected now. A second login of the same host
// replaces the first; the count is down again when its connections are closed.
func TestTargetConnectedHostsFollowsAdminQueues(t *testing.T) {
	rec := testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})
	tg := nvme.NewTarget(nvme.TargetConfig{
		Listen:    "127.0.0.1:0",
		SubsysNQN: "nqn.2026-04.example.v3:subsys",
		VolumeID:  "v1",
		Provider:  testback.NewStaticProvider(rec),
	})
	addr, err := tg.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tg.Close() })
	waitHosts(t, tg.ConnectedHosts, 0)
	first := dialAndConnect(t, addr)
	waitHosts(t, tg.ConnectedHosts, 1)
	second := dialAndConnect(t, addr)
	closedByPeer(t, first.admin, "the admin connection of the replaced login")
	closedByPeer(t, first.io, "the I/O connection of the replaced login")
	waitHosts(t, tg.ConnectedHosts, 1)
	first.close()
	ioRoundTrip(t, second, 1, 0x11, "the second login")
	waitHosts(t, tg.ConnectedHosts, 1)
	second.close()
	waitHosts(t, tg.ConnectedHosts, 0)
}
