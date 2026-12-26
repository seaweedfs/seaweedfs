package weed_server

import (
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

// While a cluster is upgraded from before 4.12, the log and the snapshots of its
// leader name the masters host:port. The upgraded ones know them as
// host:port.grpcPort, and each has to stay one peer.
func TestRaftPeerAddedUnderItsFormerName(t *testing.T) {
	const self, b, c = "127.0.0.1:9333.19333", "127.0.0.1:9334.19334", "127.0.0.1:9335.19335"
	s, err := NewRaftServer(&RaftServerOption{
		GrpcDialOption:    grpc.WithTransportCredentials(insecure.NewCredentials()),
		Peers:             map[string]pb.ServerAddress{self: self, b: b, c: c},
		ServerAddr:        self,
		DataDir:           t.TempDir(),
		Topo:              topology.NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false),
		HeartbeatInterval: time.Minute,
		ElectionTimeout:   time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.raftServer.Stop()

	add := func(names ...string) {
		for _, name := range names {
			if err := s.raftServer.AddPeer(name, pb.ServerAddress(name).ToGrpcAddress()); err != nil {
				t.Fatal(err)
			}
		}
	}
	remove := func(names ...string) {
		for _, name := range names {
			if err := s.raftServer.RemovePeer(name); err != nil {
				t.Fatal(err)
			}
		}
	}
	addAt := func(name, address string) {
		if err := s.raftServer.AddPeer(name, address); err != nil {
			t.Fatal(err)
		}
	}
	for _, step := range []struct {
		name string
		do   func()
		want []string
	}{
		{"a peer in the log", func() { add("127.0.0.1:9334") }, []string{b, c}},
		{"this master in the log", func() { add("127.0.0.1:9333") }, []string{b, c}},
		{"a snapshot, which replaces the peers", func() {
			remove(b, c)
			add("127.0.0.1:9333", "127.0.0.1:9334", "127.0.0.1:9335")
		}, []string{b, c}},
		{"a master the leader admitted", func() { add("127.0.0.1:9336") }, []string{b, c, "127.0.0.1:9336"}},
		{"one admitted with an address of its own", func() {
			addAt("127.0.0.1:9334", "127.0.0.1:29334")
		}, []string{"127.0.0.1:9334", b, c, "127.0.0.1:9336"}},
		{"the known name admitted with an address of its own", func() {
			remove("127.0.0.1:9334", b)
			addAt(b, "127.0.0.1:29334")
			add("127.0.0.1:9334")
		}, []string{"127.0.0.1:9334", b, c, "127.0.0.1:9336"}},
	} {
		step.do()
		got := s.Peers()
		slices.Sort(got)
		if !slices.Equal(got, step.want) {
			t.Errorf("%s: peers %v, want %v", step.name, got, step.want)
		}
	}
}
