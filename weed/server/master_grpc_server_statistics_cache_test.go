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

// newCachedStatisticsMaster is newStatisticsMaster with its statistics cache
// on a clock the returned function moves forward.
func newCachedStatisticsMaster(t *testing.T) (ms *MasterServer, advance func(time.Duration)) {
	t.Helper()

	ms = newStatisticsMaster(t)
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

// uncachedStatistics answers from the topology as it is now the way Statistics
// did before the cache: with walks of its own, for this request alone. It
// neither reads nor fills the cache.
func uncachedStatistics(ms *MasterServer, collection, replication string) *master_pb.StatisticsResponse {
	stats := ms.Topo.CollectionVolumeStats(collection)
	totalSize := uint64(ms.Topo.GetDiskUsages().GetMaxVolumeCount() * int64(ms.option.VolumeSizeLimitMB) * 1024 * 1024)
	clusterUsedSize := stats.UsedSize
	if collection != "" {
		clusterUsedSize = ms.Topo.CollectionVolumeStats("").UsedSize
	}
	if freeBytes, reported := ms.Topo.FreeBytes(); reported {
		totalSize = min(totalSize, clusterUsedSize+freeBytes)
	}
	var freeSize uint64
	if totalSize > clusterUsedSize {
		freeSize = (totalSize - clusterUsedSize) / uint64(ms.replicaCopyCount(replication))
	}
	return &master_pb.StatisticsResponse{
		TotalSize:        totalSize,
		UsedSize:         stats.UsedSize,
		FileCount:        stats.FileCount,
		LogicalTotalSize: stats.LogicalUsedSize + freeSize,
		LogicalUsedSize:  stats.LogicalUsedSize,
	}
}

// statisticsWalks counts the walks of the topology Statistics does, by the
// collection walked: "" is the walk of the whole cluster.
type statisticsWalks struct {
	mu           sync.Mutex
	byCollection map[string]int
}

func countStatisticsWalks(ms *MasterServer) *statisticsWalks {
	w := &statisticsWalks{byCollection: map[string]int{}}
	ms.statisticsCache.walked = func(collection string) {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.byCollection[collection]++
	}
	return w
}

func (w *statisticsWalks) of(collection string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.byCollection[collection]
}

func (w *statisticsWalks) total() (total int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, count := range w.byCollection {
		total += count
	}
	return total
}

// cachedStatisticsEntries returns how many named collections are cached, and
// whether the aggregate of all collections is.
func cachedStatisticsEntries(ms *MasterServer) (collections int, cluster bool) {
	ms.statisticsCache.mu.Lock()
	defer ms.statisticsCache.mu.Unlock()
	collections = len(ms.statisticsCache.entries)
	if _, cluster = ms.statisticsCache.entries[""]; cluster {
		collections--
	}
	return collections, cluster
}

// A change to the topology is not walked for until the entries are
// statisticsCacheTTL old, and is from then on.
func TestStatisticsCacheReusesAggregateUntilExpiry(t *testing.T) {
	ms, advance := newCachedStatisticsMaster(t)
	collections := []string{"", "c1", "c2"}
	statistics := func() (answers []*master_pb.StatisticsResponse) {
		t.Helper()
		for _, collection := range collections {
			answers = append(answers, mustStatistics(t, ms, collection, "001"))
		}
		return answers
	}

	first := statistics()
	if want := uint64(2*1000 + 14*100 + 5000); first[0].UsedSize != want {
		t.Fatalf("used size: got %d, want %d", first[0].UsedSize, want)
	}

	reportC2VolumeSize(ms, 9000)
	advance(statisticsCacheTTL - time.Nanosecond)
	for i, got := range statistics() {
		if !proto.Equal(got, first[i]) {
			t.Errorf("collection %q within the cache time: got %v, want the first answer %v", collections[i], got, first[i])
		}
	}

	advance(time.Nanosecond)
	recomputed := statistics()
	for i, got := range recomputed {
		if want := uncachedStatistics(ms, collections[i], "001"); !proto.Equal(got, want) {
			t.Errorf("collection %q after the cache time: got %v, want %v", collections[i], got, want)
		}
		// the change reaches all three: the used size of c2 and of all
		// collections, the space left to c1
		if proto.Equal(got, first[i]) {
			t.Errorf("collection %q after the cache time: still the first answer %v", collections[i], got)
		}
	}

	// the recomputed entries are cached in turn
	reportC2VolumeSize(ms, 5000)
	for i, got := range statistics() {
		if !proto.Equal(got, recomputed[i]) {
			t.Errorf("collection %q after the recomputation: got %v, want %v", collections[i], got, recomputed[i])
		}
	}
}

// Requests for many collections share one walk of the cluster, and each walks
// only its own collection besides.
func TestStatisticsCacheSharesClusterWalkAcrossCollections(t *testing.T) {
	const collections = 50

	ms := newManyCollectionsStatisticsMaster(4, 400, collections)
	// little room left on the disks, so the capacity is what they can still
	// take on top of what the cluster wrote
	reportDiskBytes(ms, 4, 8<<30, 1<<20)
	wantTotalSize := uncachedStatistics(ms, "", "").UsedSize + 4*(1<<20)
	now := time.Unix(1700000000, 0)
	ms.statisticsCache.now = func() time.Time { return now }
	walks := countStatisticsWalks(ms)

	names := []string{"missing"}
	for i := 0; i < collections; i++ {
		names = append(names, fmt.Sprintf("c%d", i))
	}
	usedSizes := map[uint64]bool{}
	for round := 0; round < 2; round++ {
		for _, name := range names {
			got, want := mustStatistics(t, ms, name, "001"), uncachedStatistics(ms, name, "001")
			if !proto.Equal(got, want) {
				t.Errorf("round %d collection %q: got %v, want %v", round, name, got, want)
			}
			if want.TotalSize != wantTotalSize {
				t.Fatalf("collection %q: total size %d, want what the disks can still take %d", name, want.TotalSize, wantTotalSize)
			}
			usedSizes[want.UsedSize] = true
		}
	}
	if len(usedSizes) != len(names) {
		t.Fatalf("distinct used sizes: got %d, want one for each of the %d collections", len(usedSizes), len(names))
	}

	if got := walks.of(""); got != 1 {
		t.Errorf("walks of the cluster for %d collections: got %d, want 1", len(names), got)
	}
	for _, name := range names {
		if got := walks.of(name); got != 1 {
			t.Errorf("walks of collection %q: got %d, want 1", name, got)
		}
	}
	if got, want := walks.total(), 1+len(names); got != want {
		t.Errorf("walks: got %d, want %d", got, want)
	}
}

// The walk of the cluster is the walk of the collection "": a request for it
// walks once.
func TestStatisticsCacheWalksOnceForAllCollections(t *testing.T) {
	ms, advance := newCachedStatisticsMaster(t)
	walks := countStatisticsWalks(ms)

	if got, want := mustStatistics(t, ms, "", "001"), uncachedStatistics(ms, "", "001"); !proto.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if got := walks.of(""); got != 1 || walks.total() != 1 {
		t.Errorf("walks for all collections: got %d of the cluster and %d in all, want 1 and 1", got, walks.total())
	}

	// a named collection adds its own walk, on top of the cluster's unless
	// that is cached
	for _, wantWalks := range []int{1, 2} {
		if got, want := mustStatistics(t, ms, "c1", "001"), uncachedStatistics(ms, "c1", "001"); !proto.Equal(got, want) {
			t.Errorf("collection c1: got %v, want %v", got, want)
		}
		if cluster, c1 := walks.of(""), walks.of("c1"); cluster != wantWalks || c1 != wantWalks {
			t.Errorf("walks after collection c1: got %d of the cluster and %d of c1, want %d of each", cluster, c1, wantWalks)
		}
		advance(statisticsCacheTTL)
	}
}

func TestStatisticsCacheComputesOnceForConcurrentMisses(t *testing.T) {
	var cache statisticsCache
	// nothing expires, however long the callers take
	cache.now = func() time.Time { return time.Time{} }
	var computations atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	want := statisticsAggregate{totalSize: 42}
	want.stats.UsedSize = 7
	compute := func(string) statisticsAggregate {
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
			results[i] = cache.get("c1", time.Time{}, compute)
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

// Concurrent Statistics calls on an empty cache all get the uncached answer,
// from one walk of the cluster and one of each collection.
func TestStatisticsCacheConcurrentCalls(t *testing.T) {
	ms, _ := newCachedStatisticsMaster(t)
	walks := countStatisticsWalks(ms)
	want := map[string]*master_pb.StatisticsResponse{}
	collections := []string{"", "c1", "c2"}
	for _, collection := range collections {
		want[collection] = uncachedStatistics(ms, collection, "001")
	}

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

	for _, collection := range collections {
		if got := walks.of(collection); got != 1 {
			t.Errorf("walks of collection %q: got %d, want 1", collection, got)
		}
	}
}

// A caller that arrives after a leader change does not wait for, or get the
// result of, a walk that started before it.
func TestStatisticsCacheDoesNotShareWalkAcrossLeaderChange(t *testing.T) {
	ms, _ := newCachedStatisticsMaster(t)
	walks := countStatisticsWalks(ms)
	count := ms.statisticsCache.walked
	// the first walk, of the cluster, stays in flight until released
	entered, release := make(chan struct{}), make(chan struct{})
	var walking atomic.Bool
	ms.statisticsCache.walked = func(collection string) {
		count(collection)
		if walking.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
	}
	statistics := func() <-chan *master_pb.StatisticsResponse {
		done := make(chan *master_pb.StatisticsResponse, 1)
		go func() {
			resp, err := ms.Statistics(context.Background(), &master_pb.StatisticsRequest{Collection: "c2"})
			if err != nil {
				t.Errorf("Statistics: %v", err)
			}
			done <- resp
		}()
		return done
	}

	before := statistics()
	<-entered

	reportC2VolumeSize(ms, 9000)
	ms.Topo.SetLastLeaderChangeTime(time.Now())
	want := uncachedStatistics(ms, "c2", "")
	select {
	case got := <-statistics():
		if !proto.Equal(got, want) {
			t.Errorf("after the leader change: got %v, want %v", got, want)
		}
	case <-time.After(10 * time.Second):
		close(release)
		t.Fatal("the caller after the leader change waited for the walk in flight since before it")
	}
	if cluster, c2 := walks.of(""), walks.of("c2"); cluster != 2 || c2 != 1 {
		t.Errorf("walks with the first still in flight: got %d of the cluster and %d of c2, want 2 and 1", cluster, c2)
	}

	close(release)
	<-before
	// what the walks from before the leader change end with replaces nothing
	// that was cached after it
	if got := mustStatistics(t, ms, "c2", ""); !proto.Equal(got, want) {
		t.Errorf("after the walk in flight ended: got %v, want %v", got, want)
	}
	if cluster, c2 := walks.of(""), walks.of("c2"); cluster != 2 || c2 != 2 {
		t.Errorf("walks in the end: got %d of the cluster and %d of c2, want 2 and 2", cluster, c2)
	}
}

// Every collection has its own entry, and its entry and the cluster's answer
// every replication with what an uncached call returns for it.
func TestStatisticsCachePerCollectionAndReplication(t *testing.T) {
	ms, _ := newCachedStatisticsMaster(t)
	collections := []string{"", "c1", "c2", "missing"}
	replications := []string{"", "001", "002", "not-a-replication"}

	want := map[[2]string]*master_pb.StatisticsResponse{}
	for _, collection := range collections {
		for _, replication := range replications {
			want[[2]string{collection, replication}] = uncachedStatistics(ms, collection, replication)
		}
	}
	if a, b := want[[2]string{"c1", ""}], want[[2]string{"c1", "002"}]; a.LogicalTotalSize <= b.LogicalTotalSize {
		t.Fatalf("logical total size of c1: %d with one copy, %d with three", a.LogicalTotalSize, b.LogicalTotalSize)
	}
	if a, b := want[[2]string{"c1", ""}], want[[2]string{"c2", ""}]; a.UsedSize == b.UsedSize {
		t.Fatalf("used size of c1 and c2: both %d", a.UsedSize)
	}

	walks := countStatisticsWalks(ms)
	for _, collection := range collections {
		mustStatistics(t, ms, collection, "")
	}
	if got, cluster := cachedStatisticsEntries(ms); got != len(collections)-1 || !cluster {
		t.Fatalf("cached entries: got %d collections and cluster %v, want %d and true", got, cluster, len(collections)-1)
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
	if got := walks.total(); got != len(collections) {
		t.Errorf("walks: got %d, want %d", got, len(collections))
	}
}

func TestStatisticsCacheDropsExpiredEntries(t *testing.T) {
	ms, advance := newCachedStatisticsMaster(t)

	for i := 0; i < 100; i++ {
		mustStatistics(t, ms, fmt.Sprintf("missing-%d", i), "")
	}
	if got, cluster := cachedStatisticsEntries(ms); got != 100 || !cluster {
		t.Fatalf("cached entries: got %d collections and cluster %v, want 100 and true", got, cluster)
	}

	advance(statisticsCacheTTL)
	mustStatistics(t, ms, "c1", "")
	if got, cluster := cachedStatisticsEntries(ms); got != 1 || !cluster {
		t.Errorf("cached entries once the others expired: got %d collections and cluster %v, want 1 and true", got, cluster)
	}

	// a request for all collections sweeps as well
	advance(statisticsCacheTTL)
	mustStatistics(t, ms, "", "")
	if got, cluster := cachedStatisticsEntries(ms); got != 0 || !cluster {
		t.Errorf("cached entries once all expired: got %d collections and cluster %v, want 0 and true", got, cluster)
	}
}

func TestStatisticsCacheIsCapped(t *testing.T) {
	ms, advance := newCachedStatisticsMaster(t)
	walks := countStatisticsWalks(ms)

	for i := 0; i < statisticsCacheMaxEntries+50; i++ {
		mustStatistics(t, ms, fmt.Sprintf("missing-%d", i), "")
	}
	if got, cluster := cachedStatisticsEntries(ms); got != statisticsCacheMaxEntries || !cluster {
		t.Errorf("cached entries: got %d collections and cluster %v, want %d and true", got, cluster, statisticsCacheMaxEntries)
	}

	// a collection that found the cache full is still answered, from a walk
	// of its own each time and the cached one of the cluster
	if got, want := mustStatistics(t, ms, "c2", ""), uncachedStatistics(ms, "c2", ""); !proto.Equal(got, want) {
		t.Errorf("with a full cache: got %v, want %v", got, want)
	}
	reportC2VolumeSize(ms, 9000)
	if got, want := mustStatistics(t, ms, "c2", "").UsedSize, uint64(9000); got != want {
		t.Errorf("used size with a full cache: got %d, want %d", got, want)
	}
	if cluster, c2 := walks.of(""), walks.of("c2"); cluster != 1 || c2 != 2 {
		t.Errorf("walks with a full cache: got %d of the cluster and %d of c2, want 1 and 2", cluster, c2)
	}

	// and is cached once there is room
	advance(statisticsCacheTTL)
	cached := mustStatistics(t, ms, "c2", "")
	reportC2VolumeSize(ms, 5000)
	if got := mustStatistics(t, ms, "c2", ""); !proto.Equal(got, cached) {
		t.Errorf("with room in the cache: got %v, want %v", got, cached)
	}
}

func TestStatisticsCacheNotLeader(t *testing.T) {
	ms, _ := newCachedStatisticsMaster(t)
	for _, collection := range []string{"", "c2"} {
		mustStatistics(t, ms, collection, "")
	}

	ms.Topo.RaftServer = followerRaftServer{}
	resp, err := ms.Statistics(context.Background(), &master_pb.StatisticsRequest{Collection: "c2"})
	if err != raft.NotLeaderError {
		t.Fatalf("Statistics on a follower: got %v, %v, want %v", resp, err, raft.NotLeaderError)
	}

	// what was cached before the leader change is not served after it, of the
	// collection or of the cluster
	reportC2VolumeSize(ms, 9000)
	ms.Topo.SetLastLeaderChangeTime(time.Now())
	ms.Topo.RaftServer = leaderRaftServer{}
	for _, collection := range []string{"c2", "", "c1"} {
		if got, want := mustStatistics(t, ms, collection, ""), uncachedStatistics(ms, collection, ""); !proto.Equal(got, want) {
			t.Errorf("collection %q after regaining leadership: got %v, want %v", collection, got, want)
		}
	}
	if got, cluster := cachedStatisticsEntries(ms); got != 2 || !cluster {
		t.Errorf("cached entries: got %d collections and cluster %v, want 2 and true", got, cluster)
	}
}

// newManyCollectionsStatisticsMaster returns a leader master over nodes
// holding volumes spread evenly over collections c0, c1 and so on, each volume
// on two nodes.
func newManyCollectionsStatisticsMaster(nodes, volumes, collections int) *MasterServer {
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
		dn := rack.GetOrCreateDataNode(host, 34534, 0, host, "", map[string]uint32{"": uint32(2 * volumes)})
		dn.LastSeen = time.Now().Unix() - 61
		ms.Topo.SyncDataNodeRegistration(nodeVolumes, dn)
	}
	return ms
}

// BenchmarkStatistics runs over 20 nodes holding 20000 volumes. The requests
// are for one collection of 10, or for each of 100 collections in turn. The
// uncached cases do the walks every call did before the cache. In the last
// case the clock moves on so that every collection is asked about once per
// cache time, and every request finds its collection's entry expired.
func BenchmarkStatistics(b *testing.B) {
	const nodes, volumes = 20, 20000

	for _, bench := range []struct {
		name             string
		collections      int
		rotate           bool
		uncached         bool
		oncePerCacheTime bool
	}{
		{name: "oneCollection/uncached", collections: 10, uncached: true},
		{name: "oneCollection/cached", collections: 10},
		{name: "rotating100Collections/uncached", collections: 100, rotate: true, uncached: true},
		{name: "rotating100Collections/cached", collections: 100, rotate: true},
		{name: "rotating100Collections/cached/eachOncePerCacheTime", collections: 100, rotate: true, oncePerCacheTime: true},
	} {
		ms := newManyCollectionsStatisticsMaster(nodes, volumes, bench.collections)
		requests := []*master_pb.StatisticsRequest{{Collection: "c1", Replication: "001"}}
		if bench.rotate {
			requests = requests[:0]
			for i := 0; i < bench.collections; i++ {
				requests = append(requests, &master_pb.StatisticsRequest{Collection: fmt.Sprintf("c%d", i), Replication: "001"})
			}
		}
		uncached := make([]*master_pb.StatisticsResponse, len(requests))
		for i, req := range requests {
			uncached[i] = uncachedStatistics(ms, req.Collection, req.Replication)
			if uncached[i].FileCount == 0 {
				b.Fatalf("collection %q holds no files: %v", req.Collection, uncached[i])
			}
		}
		now := time.Now()
		if bench.oncePerCacheTime {
			ms.statisticsCache.now = func() time.Time { return now }
		}
		var clusterWalks int
		ms.statisticsCache.walked = func(collection string) {
			if collection == "" {
				clusterWalks++
			}
		}

		b.Run(bench.name, func(b *testing.B) {
			clusterWalks = 0
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				n := i % len(requests)
				if bench.uncached {
					cluster := ms.collectStatistics("")
					stats := ms.collectStatistics(requests[n].Collection).stats
					if stats.UsedSize != uncached[n].UsedSize || cluster.totalSize != uncached[n].TotalSize {
						b.Fatalf("got %+v of %+v, want %v", stats, cluster, uncached[n])
					}
					continue
				}
				resp, err := ms.Statistics(context.Background(), requests[n])
				if err != nil {
					b.Fatalf("Statistics: %v", err)
				}
				if resp.UsedSize != uncached[n].UsedSize || resp.LogicalTotalSize != uncached[n].LogicalTotalSize {
					b.Fatalf("got %v, want %v", resp, uncached[n])
				}
				now = now.Add(statisticsCacheTTL / time.Duration(len(requests)))
			}
			b.ReportMetric(float64(clusterWalks)/float64(b.N), "clusterwalks/op")
		})
	}
}
