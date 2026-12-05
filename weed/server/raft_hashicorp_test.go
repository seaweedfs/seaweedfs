package weed_server

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/hashicorp/go-metrics"
	"github.com/hashicorp/raft"
	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

func TestRaftServerID(t *testing.T) {
	tests := []struct {
		name string
		addr pb.ServerAddress
		want string
	}{
		{
			name: "without grpc suffix",
			addr: pb.ServerAddress("master-0:9333"),
			want: "master-0:9333",
		},
		{
			name: "with grpc suffix",
			addr: pb.NewServerAddress("master-0", 9333, 19333),
			want: "master-0:9333",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := raftServerID(tt.addr); got != tt.want {
				t.Fatalf("raftServerID(%q) = %q, want %q", tt.addr, got, tt.want)
			}
		})
	}
}

func TestAddPeersConfigurationUsesCanonicalIDs(t *testing.T) {
	rs := &RaftServer{
		peers: map[string]pb.ServerAddress{
			"master-0:9333": pb.ServerAddress("master-0:9333"),
			"master-1:9333": pb.ServerAddress("master-1:9333"),
			"master-2:9333": pb.ServerAddress("master-2:9333"),
		},
	}

	cfg := rs.AddPeersConfiguration()
	if len(cfg.Servers) != 3 {
		t.Fatalf("len(cfg.Servers) = %d, want 3", len(cfg.Servers))
	}

	var ids []string
	var addrs []string
	for _, s := range cfg.Servers {
		if s.Suffrage != raft.Voter {
			t.Fatalf("server %q has suffrage %q, want %q", s.ID, s.Suffrage, raft.Voter)
		}
		ids = append(ids, string(s.ID))
		addrs = append(addrs, string(s.Address))
	}
	sort.Strings(ids)
	sort.Strings(addrs)

	wantIDs := []string{"master-0:9333", "master-1:9333", "master-2:9333"}
	wantAddrs := []string{"master-0:19333", "master-1:19333", "master-2:19333"}
	for i := range wantIDs {
		if ids[i] != wantIDs[i] {
			t.Fatalf("ids[%d] = %q, want %q", i, ids[i], wantIDs[i])
		}
		if addrs[i] != wantAddrs[i] {
			t.Fatalf("addrs[%d] = %q, want %q", i, addrs[i], wantAddrs[i])
		}
	}
}

func TestRaftMetricsReachPrometheus(t *testing.T) {
	reg := prom.NewRegistry()
	if err := registerRaftMetrics(reg); err != nil {
		t.Fatal(err)
	}
	// raft reports through the hashicorp/go-metrics global
	metrics.SetGauge([]string{"raft", "peers"}, 3)

	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() == stats.Namespace+"_raft_peers" {
			if got := f.GetMetric()[0].GetGauge().GetValue(); got != 3 {
				t.Fatalf("raft_peers = %v, want 3", got)
			}
			return
		}
	}
	t.Fatalf("%s_raft_peers was not gathered", stats.Namespace)
}

func TestLeaderReplicatesTopologyIdFromMirrorFile(t *testing.T) {
	mirror := filepath.Join(t.TempDir(), "max_volume_id")
	state, err := json.Marshal(&topology.MaxVolumeIdCommand{MaxVolumeId: 7, TopologyId: "cluster-a", StartedAt: time.Now().Unix()})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(mirror, state, 0644); err != nil {
		t.Fatal(err)
	}
	leaderTopo := topology.NewTopology("leader", nil, 128*1024*1024, 0, false)
	leaderTopo.SetMaxVolumeIdFile(mirror)

	newNode := func(id string, topo *topology.Topology) (*raft.Raft, raft.ServerAddress, *raft.InmemTransport) {
		conf := raft.DefaultConfig()
		conf.LocalID = raft.ServerID(id)
		conf.HeartbeatTimeout = 50 * time.Millisecond
		conf.ElectionTimeout = 50 * time.Millisecond
		conf.LeaderLeaseTimeout = 25 * time.Millisecond
		conf.CommitTimeout = 5 * time.Millisecond
		addr, transport := raft.NewInmemTransport(raft.ServerAddress(id))
		r, err := raft.NewRaft(conf, &StateMachine{topo: topo},
			raft.NewInmemStore(), raft.NewInmemStore(), raft.NewInmemSnapshotStore(), transport)
		if err != nil {
			t.Fatalf("new raft %s: %v", id, err)
		}
		t.Cleanup(func() { r.Shutdown() })
		return r, addr, transport
	}
	leader, leaderAddr, leaderTransport := newNode("master-0:9333", leaderTopo)
	leaderTopo.HashicorpRaft = leader
	if err := leader.BootstrapCluster(raft.Configuration{
		Servers: []raft.Server{{Suffrage: raft.Voter, ID: "master-0:9333", Address: leaderAddr}},
	}).Error(); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}

	followerTopo := topology.NewTopology("follower", nil, 128*1024*1024, 0, false)
	follower, followerAddr, followerTransport := newNode("master-1:9333", followerTopo)
	followerTopo.HashicorpRaft = follower
	leaderTransport.Connect(followerAddr, followerTransport)
	followerTransport.Connect(leaderAddr, leaderTransport)
	for deadline := time.Now().Add(10 * time.Second); leader.State() != raft.Leader; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no leader elected")
		}
	}
	if err := leader.AddVoter("master-1:9333", followerAddr, 0, 5*time.Second).Error(); err != nil {
		t.Fatalf("add voter: %v", err)
	}
	(&RaftServer{RaftHashicorp: leader, topo: leaderTopo}).syncRaftForTopologyId()

	for deadline := time.Now().Add(10 * time.Second); followerTopo.GetTopologyId() != "cluster-a"; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("follower TopologyId = %q, want the leader's mirrored cluster-a in the raft log", followerTopo.GetTopologyId())
		}
	}

	// The original master restarting hands leadership to a master that never
	// read the mirror; it must keep the id rather than mint a new one.
	if err := leader.LeadershipTransferToServer("master-1:9333", followerAddr).Error(); err != nil {
		t.Fatalf("leadership transfer: %v", err)
	}
	for deadline := time.Now().Add(10 * time.Second); follower.State() != raft.Leader; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("master-1 did not take leadership")
		}
	}
	(&RaftServer{RaftHashicorp: follower, topo: followerTopo}).syncRaftForTopologyId()
	EnsureTopologyId(followerTopo, func() bool { return follower.State() == raft.Leader }, func(topologyId string) error {
		b, err := json.Marshal(topology.NewMaxVolumeIdCommand(followerTopo.GetMaxVolumeId(), topologyId))
		if err != nil {
			return err
		}
		return follower.Apply(b, 5*time.Second).Error()
	})
	if got := followerTopo.GetTopologyId(); got != "cluster-a" {
		t.Fatalf("new leader TopologyId = %q, want cluster-a", got)
	}
}
