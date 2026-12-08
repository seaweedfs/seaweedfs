package weed_server

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/raft"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// newCachedStatisticsMaster is newStatisticsMaster with a 5 second statistics
// cache on a clock the returned function moves forward.
func newCachedStatisticsMaster(t *testing.T) (ms *MasterServer, advance func(time.Duration)) {
	t.Helper()

	ms = newStatisticsMaster(t)
	ms.option.StatisticsCacheSeconds = 5
	now := time.Unix(1700000000, 0)
	ms.statisticsCache.now = func() time.Time { return now }
	return ms, func(d time.Duration) { now = now.Add(d) }
}

// reportC2VolumeSize has the node of collection c2 report its volume at a new
// size, which changes what Statistics computes for c2, for all collections and
// for the space left to c1.
func reportC2VolumeSize(ms *MasterServer, size uint64) {
	rack := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1")
	dn := rack.GetOrCreateDataNode("127.0.0.3", 34534, 0, "127.0.0.3", "", map[string]uint32{"": 10})
	dn.LastSeen = time.Now().Unix() - 61
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{
		{Id: 3, Size: size, Collection: "c2", FileCount: 50, Version: uint32(needle.GetCurrentVersion())},
	}, dn)
}

func mustStatistics(t *testing.T, ms *MasterServer, collection, replication string) *master_pb.StatisticsResponse {
	t.Helper()
	resp, err := ms.Statistics(context.Background(), &master_pb.StatisticsRequest{
		Collection:  collection,
		Replication: replication,
	})
	if err != nil {
		t.Fatalf("Statistics(%q, %q): %v", collection, replication, err)
	}
	return resp
}

func cachedStatisticsEntries(ms *MasterServer) int {
	ms.statisticsCache.mu.Lock()
	defer ms.statisticsCache.mu.Unlock()
	return len(ms.statisticsCache.entries)
}

// A change to the topology is not walked for until the entry is 5 seconds
// old, and is from then on.
func TestStatisticsCacheReusesAggregateUntilExpiry(t *testing.T) {
	ms, advance := newCachedStatisticsMaster(t)

	first := mustStatistics(t, ms, "", "")
	if want := uint64(2*1000 + 14*100 + 5000); first.UsedSize != want {
		t.Fatalf("used size: got %d, want %d", first.UsedSize, want)
	}

	reportC2VolumeSize(ms, 9000)
	advance(5*time.Second - time.Nanosecond)
	if got := mustStatistics(t, ms, "", ""); !proto.Equal(got, first) {
		t.Errorf("within the cache time: got %v, want the first answer %v", got, first)
	}

	advance(time.Nanosecond)
	recomputed := mustStatistics(t, ms, "", "")
	if want := first.UsedSize + 4000; recomputed.UsedSize != want {
		t.Errorf("used size after the cache time: got %d, want %d", recomputed.UsedSize, want)
	}

	// the recomputed entry is cached in turn
	reportC2VolumeSize(ms, 5000)
	if got := mustStatistics(t, ms, "", ""); !proto.Equal(got, recomputed) {
		t.Errorf("after the recomputation: got %v, want %v", got, recomputed)
	}
}

func TestStatisticsCacheComputesOnceForConcurrentMisses(t *testing.T) {
	var cache statisticsCache
	var computations atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	want := statisticsAggregate{totalSize: 42, clusterUsedSize: 7}
	compute := func() statisticsAggregate {
		if computations.Add(1) == 1 {
			close(entered)
		}
		<-release
		return want
	}

	const callers = 32
	results := make([]statisticsAggregate, callers)
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = cache.get("c1", time.Minute, time.Time{}, compute)
		}()
	}
	<-entered
	// let the other callers reach the computation in flight
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()

	if got := computations.Load(); got != 1 {
		t.Errorf("computations for %d concurrent misses of one key: got %d, want 1", callers, got)
	}
	for i, got := range results {
		if got != want {
			t.Errorf("caller %d: got %+v, want %+v", i, got, want)
		}
	}
}

// Concurrent Statistics calls on an empty cache all get the uncached answer.
func TestStatisticsCacheConcurrentCalls(t *testing.T) {
	ms := newStatisticsMaster(t)
	want := map[string]*master_pb.StatisticsResponse{}
	collections := []string{"", "c1", "c2"}
	for _, collection := range collections {
		want[collection] = mustStatistics(t, ms, collection, "001")
	}
	ms.option.StatisticsCacheSeconds = 5

	var wg sync.WaitGroup
	for i := 0; i < 48; i++ {
		collection := collections[i%len(collections)]
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := ms.Statistics(context.Background(), &master_pb.StatisticsRequest{
				Collection:  collection,
				Replication: "001",
			})
			if err != nil {
				t.Errorf("Statistics(%q): %v", collection, err)
				return
			}
			if !proto.Equal(resp, want[collection]) {
				t.Errorf("Statistics(%q): got %v, want %v", collection, resp, want[collection])
			}
		}()
	}
	wg.Wait()
}

// Every collection has its own entry, and one entry answers every replication
// with what an uncached call returns for it.
func TestStatisticsCachePerCollectionAndReplication(t *testing.T) {
	ms, _ := newCachedStatisticsMaster(t)
	collections := []string{"", "c1", "c2", "missing"}
	replications := []string{"", "001", "002", "not-a-replication"}

	ms.option.StatisticsCacheSeconds = 0
	want := map[[2]string]*master_pb.StatisticsResponse{}
	for _, collection := range collections {
		for _, replication := range replications {
			want[[2]string{collection, replication}] = mustStatistics(t, ms, collection, replication)
		}
	}
	if a, b := want[[2]string{"c1", ""}], want[[2]string{"c1", "002"}]; a.LogicalTotalSize <= b.LogicalTotalSize {
		t.Fatalf("logical total size of c1: %d with one copy, %d with three", a.LogicalTotalSize, b.LogicalTotalSize)
	}
	if a, b := want[[2]string{"c1", ""}], want[[2]string{"c2", ""}]; a.UsedSize == b.UsedSize {
		t.Fatalf("used size of c1 and c2: both %d", a.UsedSize)
	}

	ms.option.StatisticsCacheSeconds = 5
	for _, collection := range collections {
		mustStatistics(t, ms, collection, "")
	}
	if got := cachedStatisticsEntries(ms); got != len(collections) {
		t.Fatalf("cached entries: got %d, want %d", got, len(collections))
	}
	// the answers below come from the entries above
	reportC2VolumeSize(ms, 9000)
	for _, replication := range replications {
		for _, collection := range collections {
			got := mustStatistics(t, ms, collection, replication)
			if w := want[[2]string{collection, replication}]; !proto.Equal(got, w) {
				t.Errorf("collection %q replication %q: got %v, want %v", collection, replication, got, w)
			}
		}
	}
}

func TestStatisticsCacheDisabled(t *testing.T) {
	for _, seconds := range []int{0, -1} {
		t.Run(fmt.Sprintf("%d seconds", seconds), func(t *testing.T) {
			ms := newStatisticsMaster(t)
			ms.option.StatisticsCacheSeconds = seconds

			first := mustStatistics(t, ms, "c2", "")
			reportC2VolumeSize(ms, 9000)
			if got, want := mustStatistics(t, ms, "c2", "").UsedSize, first.UsedSize+4000; got != want {
				t.Errorf("used size right after the change: got %d, want %d", got, want)
			}
			if got := cachedStatisticsEntries(ms); got != 0 {
				t.Errorf("cached entries: got %d, want 0", got)
			}
		})
	}
}

func TestStatisticsCacheDropsExpiredEntries(t *testing.T) {
	ms, advance := newCachedStatisticsMaster(t)

	for i := 0; i < 100; i++ {
		mustStatistics(t, ms, fmt.Sprintf("missing-%d", i), "")
	}
	if got := cachedStatisticsEntries(ms); got != 100 {
		t.Fatalf("cached entries: got %d, want 100", got)
	}

	advance(5 * time.Second)
	mustStatistics(t, ms, "c1", "")
	if got := cachedStatisticsEntries(ms); got != 1 {
		t.Errorf("cached entries once the others expired: got %d, want 1", got)
	}
}

func TestStatisticsCacheIsCapped(t *testing.T) {
	ms, advance := newCachedStatisticsMaster(t)

	for i := 0; i < statisticsCacheMaxEntries+50; i++ {
		mustStatistics(t, ms, fmt.Sprintf("missing-%d", i), "")
	}
	if got := cachedStatisticsEntries(ms); got != statisticsCacheMaxEntries {
		t.Errorf("cached entries: got %d, want %d", got, statisticsCacheMaxEntries)
	}

	// a collection that found the cache full is still answered, and is cached
	// once there is room
	first := mustStatistics(t, ms, "c2", "")
	reportC2VolumeSize(ms, 9000)
	if got, want := mustStatistics(t, ms, "c2", "").UsedSize, first.UsedSize+4000; got != want {
		t.Errorf("used size with a full cache: got %d, want %d", got, want)
	}
	advance(5 * time.Second)
	cached := mustStatistics(t, ms, "c2", "")
	reportC2VolumeSize(ms, 5000)
	if got := mustStatistics(t, ms, "c2", ""); !proto.Equal(got, cached) {
		t.Errorf("with room in the cache: got %v, want %v", got, cached)
	}
}

func TestStatisticsCacheNotLeader(t *testing.T) {
	ms, _ := newCachedStatisticsMaster(t)
	first := mustStatistics(t, ms, "c2", "")

	ms.Topo.RaftServer = followerRaftServer{}
	resp, err := ms.Statistics(context.Background(), &master_pb.StatisticsRequest{Collection: "c2"})
	if err != raft.NotLeaderError {
		t.Fatalf("Statistics on a follower: got %v, %v, want %v", resp, err, raft.NotLeaderError)
	}

	// what was cached before the leader change is not served after it
	reportC2VolumeSize(ms, 9000)
	ms.Topo.SetLastLeaderChangeTime(time.Now())
	ms.Topo.RaftServer = leaderRaftServer{}
	if got, want := mustStatistics(t, ms, "c2", "").UsedSize, first.UsedSize+4000; got != want {
		t.Errorf("used size after regaining leadership: got %d, want %d", got, want)
	}
	if got := cachedStatisticsEntries(ms); got != 1 {
		t.Errorf("cached entries: got %d, want 1", got)
	}
}

// newBenchmarkStatisticsMaster returns a leader master over 20 nodes holding
// 20000 volumes of 10 collections, each volume on two nodes.
func newBenchmarkStatisticsMaster() *MasterServer {
	const nodes, volumes, collections = 20, 20000, 10

	ms := newLeaderMaster()
	ms.option.VolumeSizeLimitMB = 1024
	rack := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1")
	perNode := make([][]*master_pb.VolumeInformationMessage, nodes)
	for id := 1; id <= volumes; id++ {
		volume := &master_pb.VolumeInformationMessage{
			Id: uint32(id), Size: uint64(1000 + id), FileCount: 10,
			Collection:       fmt.Sprintf("c%d", id%collections),
			ReplicaPlacement: 1,
			Version:          uint32(needle.GetCurrentVersion()),
		}
		for replica := 0; replica < 2; replica++ {
			node := (id + replica) % nodes
			perNode[node] = append(perNode[node], volume)
		}
	}
	for node, nodeVolumes := range perNode {
		host := fmt.Sprintf("127.0.0.%d", node+1)
		dn := rack.GetOrCreateDataNode(host, 34534, 0, host, "", map[string]uint32{"": 2 * volumes})
		dn.LastSeen = time.Now().Unix() - 61
		ms.Topo.SyncDataNodeRegistration(nodeVolumes, dn)
	}
	return ms
}

func BenchmarkStatistics(b *testing.B) {
	ms := newBenchmarkStatisticsMaster()
	req := &master_pb.StatisticsRequest{Collection: "c1", Replication: "001"}
	uncached, err := ms.Statistics(context.Background(), req)
	if err != nil {
		b.Fatalf("Statistics: %v", err)
	}
	if uncached.FileCount == 0 {
		b.Fatalf("the collection holds no files: %v", uncached)
	}

	for _, seconds := range []int{0, 5} {
		b.Run(fmt.Sprintf("cacheSeconds=%d", seconds), func(b *testing.B) {
			ms.option.StatisticsCacheSeconds = seconds
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				resp, err := ms.Statistics(context.Background(), req)
				if err != nil {
					b.Fatalf("Statistics: %v", err)
				}
				if resp.UsedSize != uncached.UsedSize || resp.LogicalTotalSize != uncached.LogicalTotalSize {
					b.Fatalf("got %v, want %v", resp, uncached)
				}
			}
		})
	}
}
