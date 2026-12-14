package master

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// A node's last_heartbeat_at is its newest heartbeat, not its registration
// time: after a master restart the registration's SeenAt stays put while the
// node heartbeats on.
func TestObservationNodesReportTheNewestHeartbeat(t *testing.T) {
	registered := time.Date(2026, 12, 3, 8, 55, 33, 0, time.UTC)
	heartbeat := registered.Add(6*time.Minute + 39*time.Second)
	nodes := []lifecycle.NodeRegistration{{ServerID: "s1", SeenAt: registered}, {ServerID: "s2", SeenAt: registered}}
	latest := func(server string) (time.Time, bool) {
		if server == "s1" {
			return heartbeat, true
		}
		return time.Time{}, false
	}
	got := map[string]time.Time{}
	for _, n := range observationNodes(nodes, nil, latest) {
		got[n.NodeName] = n.LastHeartbeatAt
	}
	if !got["s1"].Equal(heartbeat) {
		t.Fatalf("s1 last heartbeat %v, want its newest heartbeat %v (not the registration %v)", got["s1"], heartbeat, registered)
	}
	if !got["s2"].Equal(registered) {
		t.Fatalf("s2 without a held heartbeat: %v, want the registration time %v", got["s2"], registered)
	}
}
