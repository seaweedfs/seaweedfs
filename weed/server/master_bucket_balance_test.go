package weed_server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

func TestCopiesOfAFilerThatIsGone(t *testing.T) {
	const f1, f2, f3, f4 = "a1:8888", "a2:8888", "a3:8888", "a4:8888"
	ms := &MasterServer{Cluster: cluster.NewCluster(), Topo: topology.NewTopology("topo", sequence.NewMemorySequencer(), 1024, 5, false)}
	ms.bucketLeases.lead(1)
	join := func(filer string) {
		ms.Cluster.AddClusterNode("", cluster.FilerType, "", "", pb.ServerAddress(filer+".18888"), "")
		ms.bucketLeases.heard(&master_pb.LeaseBucketShardsRequest{Filer: filer, HasBucketLogs: true})
	}
	leave := func(filer string) {
		ms.Cluster.RemoveClusterNode("", cluster.FilerType, pb.ServerAddress(filer+".18888"))
	}
	b, now := newBucketBalance(), time.Now()
	next := func(s topology.BucketShard, after time.Duration) []string {
		s.Bucket, s.Owner = "b", f1
		nodes := ms.Cluster.ListClusterNode("", cluster.FilerType)
		return ms.nextCopies(b, s, b.connectedFilers("", nodes, []topology.BucketShard{s}, now.Add(after)), now.Add(after))
	}
	join(f1)
	join(f2)
	both := topology.BucketShard{Copies: []string{f2, f3}, UpToDate: []string{f2}}
	require.Equal(t, both.Copies, next(both, 0))
	join(f4)
	require.Equal(t, both.Copies, next(both, bucketCopyGone-time.Second), "it may only restart")
	join(f3)
	require.Equal(t, both.Copies, next(both, bucketCopyGone))
	leave(f3)
	require.Equal(t, both.Copies, next(both, bucketCopyGone+time.Second), "the time starts again")
	later := 2*bucketCopyGone + time.Second
	require.Equal(t, []string{f2, f3, f4 + ".18888"}, next(both, later))
	require.Equal(t, []string{f2, f4 + ".18888"}, next(topology.BucketShard{Copies: []string{f2}}, later), "it never had two")

	three := topology.BucketShard{Copies: []string{f2, f3, f4}, UpToDate: []string{f2}}
	require.Equal(t, three.Copies, next(three, later), "the new one is behind")
	three.UpToDate = []string{f2, f4}
	require.Equal(t, []string{f2, f4}, next(three, later))
	three.Home = f3
	require.Equal(t, three.Copies, next(three, later), "it was given the bucket by hand")
	ms.Topo.BucketShards.Apply(&topology.MaxVolumeIdCommand{BucketAssignment: &topology.BucketAssignment{Assignment: topology.AssignAuto}})
	require.Equal(t, []string{f2, f4}, next(three, later))
	three.Home = f4
	require.Equal(t, three.Copies, next(three, later), "it moves")
	three.Home, three.Starting = "", true
	require.Equal(t, three.Copies, next(three, later))
	three.Starting = false
	join(f3)
	three.UpToDate = three.Copies
	require.Len(t, next(three, later), 2, "all are there: one too many")
	leave(f1)
	require.Equal(t, three.Copies, next(three, later), "another filer takes over first")
}

func TestMoveThatIsGivenUpWaits(t *testing.T) {
	const f1, f2, f3 = "f1:8888", "f2:8888", "f3:8888"
	ms := &MasterServer{Cluster: cluster.NewCluster(), Topo: topology.NewTopology("topo", sequence.NewMemorySequencer(), 1024, 5, false)}
	ms.Topo.BucketShards.Apply(&topology.MaxVolumeIdCommand{BucketAssignment: &topology.BucketAssignment{Assignment: topology.AssignAuto}})
	b, now := newBucketBalance(), time.Now()
	shards := []topology.BucketShard{{Bucket: "b", Owner: f1, Copies: []string{f2, f3}, Home: f3}}
	require.True(t, ms.isMoving(t.Context(), b, "", shards, []string{f1, f2, f3}, now))
	require.True(t, ms.isMoving(t.Context(), b, "", shards, []string{f1, f2, f3}, now.Add(bucketMoveLimit-time.Second)))
	require.NotContains(t, b.moved, "/b")
	later := now.Add(bucketMoveLimit)
	ms.isMoving(t.Context(), b, "", shards, []string{f1, f2, f3}, later)
	require.Equal(t, later, b.moved["/b"], "another bucket moves first")
}

func TestBucketToMove(t *testing.T) {
	const f1, f2, f3 = "f1:8888", "f2:8888", "f3:8888"
	shard := func(bucket, owner string, upToDate ...string) topology.BucketShard {
		return topology.BucketShard{Bucket: bucket, Owner: owner + ".18888", UpToDate: upToDate}
	}
	for _, test := range []struct {
		name         string
		from, to     float64
		rates        map[string]float64
		shards       []topology.BucketShard
		stays, large string
		want         string
	}{
		{"half of the difference", 9000, 1000, map[string]float64{"a": 500, "b": 3500, "c": 5000}, []topology.BucketShard{shard("a", f1, f2), shard("b", f1, f2), shard("c", f1, f2)}, "", "", "b"},
		{"the others leave the busy one", 9000, 1000, map[string]float64{"a": 7000, "b": 200, "c": 900}, []topology.BucketShard{shard("a", f1, f2), shard("b", f1, f2), shard("c", f1, f2)}, "", "", "c"},
		{"only the busy one", 9000, 1000, map[string]float64{"a": 9000, "b": 10}, []topology.BucketShard{shard("a", f1, f2), shard("b", f1, f2)}, "", "", ""},
		{"a copy first", 9000, 1000, map[string]float64{"a": 4000, "b": 2000}, []topology.BucketShard{shard("a", f1, f3), shard("b", f1, f2)}, "", "", "b"},
		{"no copy", 9000, 1000, map[string]float64{"a": 4000}, []topology.BucketShard{shard("a", f1, f3)}, "", "", "a"},
		{"too large to copy", 9000, 1000, map[string]float64{"a": 4000}, []topology.BucketShard{shard("a", f1, f3)}, "", "a", ""},
		{"large but copied", 9000, 1000, map[string]float64{"a": 4000}, []topology.BucketShard{shard("a", f1, f2)}, "", "a", "a"},
		{"chosen by hand", 9000, 1000, map[string]float64{"a": 4000, "b": 1000}, []topology.BucketShard{shard("a", f1, f2), shard("b", f1, f2)}, "a", "", "b"},
		{"of another filer", 9000, 1000, map[string]float64{"a": 4000}, []topology.BucketShard{shard("a", f3, f2)}, "", "", ""},
		{"all are busy", 9000, 7000, map[string]float64{"a": 1000}, []topology.BucketShard{shard("a", f1, f2)}, "", "", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			found := bucketToMove(test.shards, f1, f2+".18888", test.from, test.to, func(s topology.BucketShard) (float64, bool, bool) {
				return test.rates[s.Bucket], s.Bucket != test.stays, s.Bucket != test.large
			})
			if test.want == "" {
				require.Nil(t, found)
				return
			}
			require.NotNil(t, found)
			require.Equal(t, test.want, found.Bucket)
		})
	}
}

func TestBusiestFiler(t *testing.T) {
	var l bucketLoads
	now := time.Now()
	busiest := func(at time.Duration, requests map[string]uint64) string {
		for filer, perSecond := range requests {
			l.report(&master_pb.LeaseBucketShardsRequest{Filer: filer, LoadsMs: 1000, Loads: map[string]*master_pb.BucketLoad{"b": {Requests: perSecond}}}, now.Add(at))
		}
		busy, loads := l.busiest("", now.Add(at))
		require.Len(t, loads, 2)
		return busy
	}
	busy := map[string]uint64{"f1:8888": filerBusyRate + 1, "f2:8888": filerBusyRate + 2}
	require.Empty(t, busiest(0, busy))
	require.Empty(t, busiest(20*time.Second, busy))
	require.Empty(t, busiest(40*time.Second, map[string]uint64{"f1:8888": filerBusyRate + 1, "f2:8888": 5}))
	require.Equal(t, "f1:8888", busiest(bucketAssignSeen, busy), "the other one was not busy in between")
	require.Equal(t, "f1:8888", busiest(bucketAssignSeen+20*time.Second, busy))
	require.Equal(t, "f1:8888", busiest(bucketAssignSeen+40*time.Second, busy))
	require.Equal(t, "f2:8888", busiest(2*bucketAssignSeen, busy))
}
