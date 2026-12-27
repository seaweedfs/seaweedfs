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
