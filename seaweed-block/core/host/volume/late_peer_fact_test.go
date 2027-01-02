package volume

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/replication"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// The master sends the primary its line again once a replica that the line left
// out reports. The host passes the repeated line on, and the replica becomes a
// peer. The line without it, sent again, removes no peer.
func TestTheSameLineSentAgainAttachesTheReplicaItLeftOut(t *testing.T) {
	h, _, _ := newStubbedHost(t, "vol1", "r1", &orderingRecorder{})
	v := replication.NewReplicationVolume("vol1", storage.NewBlockStore(64, 4096))
	t.Cleanup(func() { _ = v.Close() })
	h.replication = v
	peer := func(id string) *control.ReplicaDescriptor {
		return &control.ReplicaDescriptor{ReplicaId: id, Epoch: 5, EndpointVersion: 2, DataAddr: "127.0.0.1:1", CtrlAddr: "127.0.0.1:1"}
	}
	for i, step := range []struct {
		named []*control.ReplicaDescriptor
		peers int
	}{
		{nil, 0},
		{[]*control.ReplicaDescriptor{peer("r2")}, 1},
		{[]*control.ReplicaDescriptor{peer("r2"), peer("r3")}, 2},
		{[]*control.ReplicaDescriptor{peer("r3")}, 2},
	} {
		h.applyFixtureFact(&control.AssignmentFact{VolumeId: "vol1", ReplicaId: "r1", Epoch: 5, EndpointVersion: 2,
			DataAddr: "127.0.0.1:2", CtrlAddr: "127.0.0.1:2", Peers: step.named, PeerSetGeneration: 5<<32 | 2})
		if got := v.PeerCount(); got != step.peers {
			t.Fatalf("delivery %d of the line names %d replicas: the primary has %d peers, want %d", i+1, len(step.named), got, step.peers)
		}
	}
}
