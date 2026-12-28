package multi_master

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// onLeader runs fn on the leader until it returns no error, for as long as an
// election and the lease of an unheard filer take.
func onLeader(t *testing.T, mc *MasterCluster, fn func(ctx context.Context, client master_pb.SeaweedClient) error) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.NoError(c, askLeader(mc, fn))
	}, 2*waitTimeout, 200*time.Millisecond)
}

func askLeader(mc *MasterCluster, fn func(ctx context.Context, client master_pb.SeaweedClient) error) error {
	i, _ := mc.FindLeader()
	if i < 0 {
		return fmt.Errorf("no leader")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(mc.NodeGRPCAddress(i), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	return fn(ctx, master_pb.NewSeaweedClient(conn))
}

func TestBucketShards(t *testing.T) {
	for _, hashicorp := range []bool{false, true} {
		t.Run(fmt.Sprintf("hashicorp=%v", hashicorp), func(t *testing.T) {
			t.Parallel()
			testBucketShards(t, hashicorp)
		})
	}
}

func testBucketShards(t *testing.T, hashicorp bool) {
	mc := NewMasterCluster(t, hashicorp)
	if hashicorp {
		mc.SetRaftBootstrap(0)
	}
	const f1, f2, f3 = "127.0.0.1:18881", "127.0.0.1:18882", "127.0.0.1:18883"
	lookup := func() (shard *master_pb.BucketShard) {
		onLeader(t, mc, func(ctx context.Context, client master_pb.SeaweedClient) error {
			resp, err := client.LookupBucketShard(ctx, &master_pb.LookupBucketShardRequest{Buckets: []string{"b", "none"}})
			if err == nil && len(resp.Shards) != 1 {
				err = fmt.Errorf("shards %v", resp.Shards)
			}
			if err == nil {
				shard = resp.Shards[0]
			}
			return err
		})
		return shard
	}
	update := func(filer string, shard *master_pb.BucketShard) (resp *master_pb.UpdateBucketShardResponse, err error) {
		err = askLeader(mc, func(ctx context.Context, client master_pb.SeaweedClient) error {
			resp, err = client.UpdateBucketShard(ctx, &master_pb.UpdateBucketShardRequest{Filer: filer, Shard: shard})
			return err
		})
		return resp, err
	}
	// a filer names itself with its gRPC port, and a shard may not
	fullName := func(filer string) string { return filer + ".2" + filer[len(filer)-4:] }
	lease := func(filer string, known uint64, busy ...string) (resp *master_pb.LeaseBucketShardsResponse) {
		onLeader(t, mc, func(ctx context.Context, client master_pb.SeaweedClient) (err error) {
			resp, err = client.LeaseBucketShards(ctx, &master_pb.LeaseBucketShardsRequest{Filer: fullName(filer), TableVersion: known, BusyBuckets: busy, HasBucketLogs: true})
			if err == nil && resp.LeaseMs <= 1000 {
				err = fmt.Errorf("lease of %d ms", resp.LeaseMs)
			}
			return err
		})
		return resp
	}

	// a master that is down may be of a version that drops the shards; it is
	// not the first of the sorted peers, which starts the cluster
	down := 2
	if mc.NodeAddress(2) < mc.NodeAddress(0) && mc.NodeAddress(2) < mc.NodeAddress(1) {
		down = 1
	}
	for i := range 3 {
		if i != down {
			mc.StartNode(i)
		}
	}
	if !hashicorp {
		require.NoError(t, mc.WaitForLeader(leaderElectionTimeout))
		_, err := update(f1, &master_pb.BucketShard{Bucket: "b", Owner: f1})
		require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	}
	mc.StartNode(down)
	require.NoError(t, mc.WaitForLeader(leaderElectionTimeout))

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, err := update(f1, &master_pb.BucketShard{Bucket: "b", Owner: f1})
		assert.ErrorContains(c, err, "no filers of group")
	}, 2*waitTimeout, 200*time.Millisecond)
	masters := make(map[string]pb.ServerAddress)
	for i := range 3 {
		masters[mc.NodeAddress(i)] = pb.ServerAddress(mc.NodeAddress(i))
	}
	for _, filer := range []string{f1, f2, f3} {
		filerClient := wdclient.NewMasterClient(grpc.WithTransportCredentials(insecure.NewCredentials()), "", cluster.FilerType, pb.ServerAddress(fullName(filer)), "", "", *pb.NewServiceDiscoveryFromMap(masters))
		go filerClient.KeepConnectedToMaster(t.Context())
	}
	var first *master_pb.BucketShard
	onLeader(t, mc, func(ctx context.Context, client master_pb.SeaweedClient) error {
		resp, err := client.UpdateBucketShard(ctx, &master_pb.UpdateBucketShardRequest{Filer: f1,
			Shard: &master_pb.BucketShard{Bucket: "b", Owner: f1, Copies: []string{f2, f3}, UpToDate: []string{f2, f3}}})
		if err == nil {
			first = resp.Shard
		}
		return err
	})
	require.Equal(t, first.Version, first.Term)

	// the first owner starts once no filer serves the bucket any more
	require.True(t, first.Starting)
	require.Empty(t, lease(f1, first.Version).ReadyBuckets, "the others may not know yet")
	lease(f2, first.Version)
	lease(f3, first.Version, "b")
	require.Empty(t, lease(f1, first.Version).ReadyBuckets, "one still serves it")
	lease(f3, first.Version)
	require.Empty(t, lease(f2, first.Version).ReadyBuckets, "not the owner")
	require.Equal(t, []string{"b"}, lease(f1, first.Version).ReadyBuckets)
	started, err := update(f2, first)
	require.NoError(t, err)
	require.True(t, started.Shard.Starting)
	started.Shard.Starting = false
	started, err = update(f2, started.Shard)
	require.NoError(t, err)
	require.True(t, started.Shard.Starting, "only the owner knows")
	started.Shard.Starting = false
	started, err = update(f1, started.Shard)
	require.NoError(t, err)
	require.False(t, started.Shard.Starting)
	first.Version = started.Shard.Version
	resp, err := update(f2, &master_pb.BucketShard{Bucket: "b", Owner: f2})
	require.NoError(t, err)
	require.True(t, resp.Conflict)
	require.Equal(t, f1, resp.Shard.Owner)

	_, err = update(f3, &master_pb.BucketShard{Bucket: "b", Version: first.Version, Owner: f1, Copies: []string{f2, f3}, UpToDate: []string{f3}})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)

	leased := lease(f1, 0)
	require.LessOrEqual(t, leased.LeaseMs, int64(10_000))
	require.Len(t, leased.Shards, 1)
	require.Empty(t, lease(f1, leased.TableVersion).Shards)

	// others wait for the lease of the owner, also on a new leader
	takeOver := &master_pb.BucketShard{Bucket: "b", Version: first.Version, Owner: f2, Copies: []string{f1, f3}, UpToDate: []string{f3}}
	_, err = update(f2, takeOver)
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	require.Empty(t, lease(f2, 0).LapsedOwners)
	leader, leaderAddress := mc.FindLeader()
	renewed := time.Now()
	lease(f1, 0)
	mc.StopNode(leader)
	_, _, err = mc.WaitForNewLeader(leaderAddress, leaderElectionTimeout)
	require.NoError(t, err)
	require.Equal(t, first.Version, lookup().Version)
	onLeader(t, mc, func(ctx context.Context, client master_pb.SeaweedClient) error {
		resp, err := client.UpdateBucketShard(ctx, &master_pb.UpdateBucketShardRequest{Filer: f2, Shard: takeOver})
		if err == nil {
			takeOver = resp.Shard
		}
		return err
	})
	require.Greater(t, time.Since(renewed), 9*time.Second)
	require.Equal(t, []string{f2}, lease(f3, 0).LapsedOwners, "the new owner has not asked for a lease yet")
	require.Greater(t, takeOver.Term, first.Term)

	_, err = update(f3, &master_pb.BucketShard{Bucket: "b", Version: takeOver.Version, Owner: f3, Copies: []string{f1, f2}, UpToDate: []string{f1}})
	require.ErrorContains(t, err, "are up to date")

	for _, forced := range []*master_pb.BucketShard{
		{Bucket: "b", Version: takeOver.Version, Owner: f2, Copies: []string{f1, f3}, UpToDate: []string{f1, f3}},
		{Bucket: "b", Version: takeOver.Version, Owner: f1, Copies: []string{f2, f3}, UpToDate: []string{f3}},
	} {
		err = askLeader(mc, func(ctx context.Context, client master_pb.SeaweedClient) error {
			_, err := client.UpdateBucketShard(ctx, &master_pb.UpdateBucketShardRequest{Filer: f1, Force: true, Shard: forced})
			return err
		})
		require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	}

	// the owner hands over at once
	lease(f2, 0)
	resp, err = update(f2, &master_pb.BucketShard{Bucket: "b", Version: takeOver.Version, Owner: f3, Copies: []string{f1, f2}, UpToDate: []string{f2}})
	require.NoError(t, err)
	require.False(t, resp.Conflict)

	for i := range 3 {
		mc.StopNode(i)
	}
	for i := range 3 {
		mc.StartNode(i)
	}
	kept := lookup()
	require.Equal(t, f3, kept.Owner)
	require.Equal(t, resp.Shard.Version, kept.Version)

	removed := &master_pb.BucketShard{Bucket: "b", Version: kept.Version}
	_, err = update(f1, removed)
	require.ErrorContains(t, err, "is owned by")
	_, err = update(f3, removed)
	require.NoError(t, err)
	require.Empty(t, lease(f1, kept.Version).Shards)
}

// Three filers report their loads, and do what the master asks for.
func TestMasterMovesBucketsOffABusyFiler(t *testing.T) {
	mc := NewMasterCluster(t, false)
	masters := make(map[string]pb.ServerAddress)
	for i := range 3 {
		mc.StartNode(i)
		masters[mc.NodeAddress(i)] = pb.ServerAddress(mc.NodeAddress(i))
	}
	require.NoError(t, mc.WaitForLeader(leaderElectionTimeout))
	filers := []string{"127.0.0.1:18891", "127.0.0.1:18892", "127.0.0.1:18893"}
	join := func(filer string) {
		filerClient := wdclient.NewMasterClient(grpc.WithTransportCredentials(insecure.NewCredentials()), "", cluster.FilerType, pb.ServerAddress(filer), "", "", *pb.NewServiceDiscoveryFromMap(masters))
		go filerClient.KeepConnectedToMaster(t.Context())
	}
	rates := map[string]uint64{"hot": 9000, "warm": 3000, "cool": 50, "fixed": 4000}
	var shards []*master_pb.BucketShard
	step := func(joined []string) {
		onLeader(t, mc, func(ctx context.Context, client master_pb.SeaweedClient) error {
			resp, err := client.LookupBucketShard(ctx, &master_pb.LookupBucketShardRequest{})
			if err != nil {
				return err
			}
			shards = resp.Shards
			for _, filer := range joined {
				loads := make(map[string]*master_pb.BucketLoad)
				for _, s := range shards {
					if s.Owner == filer {
						loads[s.Bucket] = &master_pb.BucketLoad{Requests: rates[s.Bucket]}
					}
				}
				if _, err = client.LeaseBucketShards(ctx, &master_pb.LeaseBucketShardsRequest{Filer: filer, HasBucketLogs: true, Loads: loads, LoadsMs: 1000}); err != nil {
					return err
				}
			}
			for _, s := range shards {
				owner, next := s.Owner, &master_pb.BucketShard{Bucket: s.Bucket, Version: s.Version, Owner: s.Owner, Copies: s.Copies, UpToDate: s.Copies, Home: s.Home}
				switch {
				case s.Home != "":
					next.Owner, next.Home, next.Copies = s.Home, "", []string{s.Owner}
					for _, copied := range s.Copies {
						if copied != s.Home {
							next.Copies = append(next.Copies, copied)
						}
					}
					next.UpToDate = next.Copies
				case !s.Starting && len(s.UpToDate) == len(s.Copies):
					continue
				}
				if _, err = client.UpdateBucketShard(ctx, &master_pb.UpdateBucketShardRequest{Filer: owner, Shard: next}); err != nil {
					return err
				}
			}
			return nil
		})
		time.Sleep(time.Second)
	}
	owners := func() map[string]string {
		all := make(map[string]string)
		for _, s := range shards {
			all[s.Bucket] = s.Owner
		}
		return all
	}

	join(filers[0])
	join(filers[1])
	onLeader(t, mc, func(ctx context.Context, client master_pb.SeaweedClient) error {
		if _, err := client.SetBucketAssignment(ctx, &master_pb.SetBucketAssignmentRequest{Assignment: "auto"}); err != nil {
			return err
		}
		_, err := client.SetBucketAssignment(ctx, &master_pb.SetBucketAssignmentRequest{Bucket: "fixed", Assignment: "never"})
		return err
	})
	for bucket := range rates {
		onLeader(t, mc, func(ctx context.Context, client master_pb.SeaweedClient) error {
			_, err := client.UpdateBucketShard(ctx, &master_pb.UpdateBucketShardRequest{Filer: filers[0], Shard: &master_pb.BucketShard{Bucket: bucket, Owner: filers[0]}})
			return err
		})
	}
	step(filers[:2])
	join(filers[2])
	require.Eventually(t, func() bool {
		step(filers)
		for _, s := range shards {
			if len(s.Copies) != 2 || len(s.UpToDate) != 2 {
				return false
			}
		}
		return len(shards) == len(rates)
	}, time.Minute, time.Millisecond, "a copy at the filer that joined")
	for _, owner := range owners() {
		require.Equal(t, filers[0], owner)
	}

	require.Eventually(t, func() bool { step(filers); return owners()["hot"] != filers[0] }, 2*time.Minute, time.Millisecond)
	for range 10 {
		step(filers)
	}
	for bucket, owner := range owners() {
		require.Equal(t, bucket == "hot", owner != filers[0], bucket)
	}
}
