package topology

import (
	"testing"

	"github.com/seaweedfs/raft"

	"github.com/seaweedfs/seaweedfs/weed/sequence"
)

type raftInState struct {
	raft.Server
	state, leader string
}

func (r raftInState) Name() string   { return "a:9333" }
func (r raftInState) State() string  { return r.state }
func (r raftInState) Leader() string { return r.leader }

func TestStoppedLeaderIsNoLeader(t *testing.T) {
	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	for _, c := range []struct {
		raftInState
		leads bool
		known string
	}{
		{raftInState{state: raft.Leader, leader: "a:9333"}, true, "a:9333"},
		{raftInState{state: raft.Stopped, leader: "a:9333"}, false, ""},
		{raftInState{state: raft.Stopped, leader: "b:9333"}, false, "b:9333"},
	} {
		topo.RaftServer = c.raftInState
		if leads := topo.IsLeader(); leads != c.leads {
			t.Errorf("%s with leader %s: leads %v", c.state, c.leader, leads)
		}
		if known, err := topo.MaybeLeader(); err != nil || string(known) != c.known {
			t.Errorf("%s with leader %s: knows %q, %v", c.state, c.leader, known, err)
		}
	}
}
