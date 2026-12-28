package shell

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/placement"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func TestVolumeSelectionByDataCenter(t *testing.T) {
	topologyInfo := parseOutput(topoData)

	vids, err := collectVolumeIdsForTierChange(topologyInfo, 1000, types.ToDiskType(types.HddType), "dc2", "", 20.0, 0)
	assert.NoError(t, err)
	assert.Equal(t, 83, len(vids))

	vids, err = collectVolumeIdsForTierChange(topologyInfo, 1000, types.ToDiskType(types.HddType), "dc1", "", 20.0, 0)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(vids))
}

func TestFilterLocationsByDataCenter(t *testing.T) {
	_, allLocations := collectVolumeReplicaLocations(parseOutput(topoData))

	assert.Equal(t, 5, len(allLocations))
	assert.ElementsMatch(t, []string{"192.168.1.4:8080", "192.168.1.2:8080"}, locationNodeIds(filterLocationsByDataCenter(allLocations, "dc2")))
	assert.ElementsMatch(t, []string{"192.168.1.6:8080"}, locationNodeIds(filterLocationsByDataCenter(allLocations, "dc3")))
	assert.Empty(t, filterLocationsByDataCenter(allLocations, "dc9"))
}

func locationNodeIds(locations []location) (ids []string) {
	for _, loc := range locations {
		ids = append(ids, loc.dataNode.Id)
	}
	return
}

// nodeWithId is a data node whose volume server runs with -id: the topology
// names it by that id, while the master client lists its replicas under its address.
func nodeWithId(id, address string) *master_pb.DataNodeInfo {
	return &master_pb.DataNodeInfo{Id: id, Address: address, GrpcPort: 18080}
}

func replicaOn(dn *master_pb.DataNodeInfo, rack, diskType string) *VolumeReplica {
	loc := newLocation("dc1", rack, dn)
	return &VolumeReplica{location: &loc, info: &master_pb.VolumeInformationMessage{Id: 7, DiskType: diskType}}
}

// listedAt is how the master client lists a replica on dn.
func listedAt(dn *master_pb.DataNodeInfo) wdclient.Location {
	return wdclient.Location{Url: dn.Address, PublicUrl: dn.Address, DataCenter: "dc1", GrpcPort: int(dn.GrpcPort)}
}

func withReplication(t *testing.T, r *VolumeReplica, replication string) *VolumeReplica {
	rp, err := super_block.NewReplicaPlacementFromString(replication)
	require.NoError(t, err)
	r.info.ReplicaPlacement = uint32(rp.Byte())
	return r
}

func TestTierMoveNeedsTheMasterClientToLocateTheReplicasTheTopologyLists(t *testing.T) {
	a, b := nodeWithId("hot-a", "10.0.0.1:8080"), nodeWithId("hot-b", "10.0.0.4:8080")
	both := []*VolumeReplica{replicaOn(a, "r1", ""), replicaOn(b, "r2", "")}
	require.NoError(t, checkReplicaSet([]wdclient.Location{listedAt(b), listedAt(a)}, both))

	// hot-b registered again after the topology was read
	err := checkReplicaSet([]wdclient.Location{listedAt(a), listedAt(b)}, both[:1])
	require.ErrorContains(t, err, "the topology read at the start lists its replicas on [10.0.0.1:8080], the master client now locates them on [10.0.0.1:8080 10.0.0.4:8080]")
}

func TestTierMoveWantsEveryReplicaItsReplicationAsksFor(t *testing.T) {
	a, b := nodeWithId("hot-a", "10.0.0.1:8080"), nodeWithId("hot-b", "10.0.0.4:8080")
	both := []*VolumeReplica{withReplication(t, replicaOn(a, "r1", ""), "010"), withReplication(t, replicaOn(b, "r2", ""), "010")}
	require.NoError(t, checkReplicaCount(both))

	// hot-b is restarting: neither the topology nor the master client has it
	require.ErrorContains(t, checkReplicaCount(both[:1]), "only 1 of the 2 replicas its replication asks for are registered")

	// the replicas disagree on the replication: the move waits for the larger one
	mixed := []*VolumeReplica{withReplication(t, replicaOn(a, "r1", ""), "000"), withReplication(t, replicaOn(b, "r2", ""), "011")}
	require.ErrorContains(t, checkReplicaCount(mixed), "only 2 of the 3 replicas")
}

func TestTierMoveTakesAVolumeWithoutReplicationFromItsOnlyReplica(t *testing.T) {
	a := nodeWithId("hot-a", "10.0.0.1:8080")
	require.NoError(t, checkReplicaCount([]*VolumeReplica{withReplication(t, replicaOn(a, "r1", ""), "000")}))
}

func TestTierMoveCompletionReconcilesOnlyIntoTheCopiesItKeeps(t *testing.T) {
	a, b, c := nodeWithId("ssd-a", "10.0.0.1:8080"), nodeWithId("ssd-b", "10.0.0.2:8080"), nodeWithId("hdd-c", "10.0.0.3:8080")
	anchor, other := replicaOn(a, "r1", "ssd"), replicaOn(b, "r2", "ssd")
	old := replicaOn(c, "r3", "hdd")
	onTarget := []*VolumeReplica{anchor, other}
	replicas := []*VolumeReplica{withReplication(t, anchor, "010"), withReplication(t, other, "010"), withReplication(t, old, "010")}

	kept, err := keptOnCompletion(anchor, onTarget, replicas, "")
	require.NoError(t, err)
	assert.Equal(t, onTarget, kept, "two copies asked for: every target-tier copy stays")

	// one copy asked for: ensureReplicationFulfilled keeps the anchor only, and
	// the cleanup deletes the other target-tier copy
	kept, err = keptOnCompletion(anchor, onTarget, replicas, "000")
	require.NoError(t, err)
	assert.Equal(t, []*VolumeReplica{anchor}, kept)

	single := []*VolumeReplica{withReplication(t, replicaOn(a, "r1", "ssd"), "000"), withReplication(t, replicaOn(b, "r2", "ssd"), "000")}
	kept, err = keptOnCompletion(single[0], single, single, "")
	require.NoError(t, err)
	assert.Equal(t, single[:1], kept)

	_, err = keptOnCompletion(anchor, onTarget, replicas, "0x0")
	require.Error(t, err)
}

// A server in maintenance mode refuses to make its replica writable again, and
// completing the move would delete the old replicas.
func TestTierMoveCompletionKeepsNoReplicaOnAServerInMaintenance(t *testing.T) {
	m, a, c := nodeWithId("ssd-m", "10.0.0.1:8080"), nodeWithId("ssd-a", "10.0.0.2:8080"), nodeWithId("hdd-c", "10.0.0.3:8080")
	m.Maintenance = true
	replicas := []*VolumeReplica{withReplication(t, replicaOn(m, "r1", "ssd"), "010"), withReplication(t, replicaOn(a, "r2", "ssd"), "010"), withReplication(t, replicaOn(c, "r3", "hdd"), "010")}

	onTarget, _ := replicasOnTargetTier(replicas, types.SsdType, "")
	require.Len(t, onTarget, 2)
	assert.Equal(t, "ssd-a", onTarget[0].location.dataNode.Id, "the replica not in maintenance anchors first")

	kept, err := keptOnCompletion(onTarget[0], onTarget, replicas, "000")
	require.NoError(t, err)
	assert.Equal(t, onTarget[:1], kept)

	_, err = keptOnCompletion(onTarget[0], onTarget, replicas, "")
	require.ErrorContains(t, err, "ssd-m is on a server in maintenance mode")

	_, err = keptOnCompletion(onTarget[1], onTarget[1:], replicas, "000")
	require.ErrorContains(t, err, "ssd-m is on a server in maintenance mode")
}

func TestLocationUrlsAreSortedForComparison(t *testing.T) {
	a, b := nodeWithId("hot-a", "10.0.0.1:8080"), nodeWithId("hot-b", "10.0.0.4:8080")
	assert.Equal(t, locationUrls([]wdclient.Location{listedAt(a), listedAt(b)}), locationUrls([]wdclient.Location{listedAt(b), listedAt(a)}))
}

func TestDataNodeUrlIsTheAddressReplicasAreListedUnder(t *testing.T) {
	assert.Equal(t, "10.0.0.2:8080", dataNodeUrl(nodeWithId("cold-a", "10.0.0.2:8080")))
	assert.Equal(t, "10.0.0.2:8080", dataNodeUrl(&master_pb.DataNodeInfo{Id: "10.0.0.2:8080", GrpcPort: 18080}), "without -id the id is the address")
}

func TestTierMoveCompletionKeepsTheTargetTierReplicasOfServersWithAnId(t *testing.T) {
	hot := nodeWithId("hot-a", "10.0.0.1:8080")
	anchor := nodeWithId("cold-a", "10.0.0.2:8080")
	cold := nodeWithId("cold-b", "10.0.0.3:8080")
	// an earlier run copied the volume to cold-a and cold-b, then stopped before
	// deleting the hot replica
	onTarget, keep := replicasOnTargetTier([]*VolumeReplica{replicaOn(hot, "r1", ""), replicaOn(anchor, "r2", "cold"), replicaOn(cold, "r3", "cold")}, types.ToDiskType("cold"), "")
	require.Len(t, onTarget, 2)

	kept, stale := sortOldReplicas([]wdclient.Location{listedAt(hot), listedAt(anchor), listedAt(cold)}, anchor, pb.NewServerAddressFromDataNode(anchor), keep)
	assert.ElementsMatch(t, []string{"10.0.0.2:8080", "10.0.0.3:8080"}, locationUrls(kept), "both cold replicas stay and go back to writable")
	assert.Equal(t, []string{"10.0.0.1:8080"}, locationUrls(stale), "only the hot replica is deleted")
}

func TestTierMoveCleanupSparesTheDestinationOfAServerWithAnId(t *testing.T) {
	src := nodeWithId("hot-a", "10.0.0.1:8080")
	other := nodeWithId("hot-b", "10.0.0.4:8080")
	dst := nodeWithId("cold-a", "10.0.0.2:8080")
	kept, stale := sortOldReplicas([]wdclient.Location{listedAt(src), listedAt(other), listedAt(dst)}, dst, pb.NewServerAddressFromDataNode(src), map[string]bool{})
	assert.Empty(t, kept)
	assert.Equal(t, []string{"10.0.0.4:8080"}, locationUrls(stale), "neither the source nor the destination is deleted")
}

func tierMoveQueues(destinations int, jobsEach int, src func(dest int) pb.ServerAddress) ([]location, map[pb.ServerAddress]chan volumeTierMoveJob) {
	var locations []location
	queues := make(map[pb.ServerAddress]chan volumeTierMoveJob)
	for i := 0; i < destinations; i++ {
		dn := &master_pb.DataNodeInfo{Id: fmt.Sprintf("10.0.0.%d:8080", i+1)}
		locations = append(locations, newLocation("dc1", "r1", dn))
		queue := make(chan volumeTierMoveJob, jobsEach)
		for v := 0; v < jobsEach; v++ {
			queue <- volumeTierMoveJob{vid: needle.VolumeId(i*10 + v), src: src(i)}
		}
		close(queue)
		queues[pb.NewServerAddressFromDataNode(dn)] = queue
	}
	return locations, queues
}

func TestStartTierMoveWorkersCapsConcurrencyNotDestinations(t *testing.T) {
	for _, limit := range []int{0, 2} {
		destinations, queues := tierMoveQueues(6, 3, func(i int) pb.ServerAddress {
			return pb.ServerAddress(fmt.Sprintf("10.1.0.%d:8080", i+1)) // distinct sources
		})
		c := &commandVolumeTierMove{}
		var running, peak atomic.Int32
		full := make(chan struct{})
		var fullOnce sync.Once
		var mu sync.Mutex
		moved := map[string]int{}
		wait := startTierMoveWorkers(destinations, queues, limit, c.Lock, func(dst location, job volumeTierMoveJob) {
			n := running.Add(1)
			for {
				p := peak.Load()
				if n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}
			if limit > 0 {
				if int(n) >= limit {
					fullOnce.Do(func() { close(full) })
				}
				// hold the first moves until the cap is reached, so the test
				// sees parallel moves rather than trusting scheduling luck
				select {
				case <-full:
				case <-time.After(5 * time.Second):
				}
			}
			mu.Lock()
			moved[dst.dataNode.Id]++
			mu.Unlock()
			running.Add(-1)
		})
		wait()

		if limit > 0 {
			assert.Equal(t, limit, int(peak.Load()), "parallelLimit %d: moves must run in parallel up to the cap, never above it", limit)
		}
		assert.Len(t, moved, len(destinations), "parallelLimit %d must keep every destination", limit)
		for _, dst := range destinations {
			assert.Equal(t, 3, moved[dst.dataNode.Id], "destination %s with parallelLimit %d", dst.dataNode.Id, limit)
		}
	}
}

func TestStartTierMoveWorkersDoNotHoldASlotWhileWaitingForTheSource(t *testing.T) {
	busySource := pb.ServerAddress("10.1.0.1:8080")
	idleSource := pb.ServerAddress("10.1.0.2:8080")
	// destination 0 reads from the busy source; the job of the second destination,
	// from an idle source, is queued only once the busy move waits for its source
	destinations, queues := tierMoveQueues(1, 1, func(int) pb.ServerAddress { return busySource })
	idleDst := &master_pb.DataNodeInfo{Id: "10.0.0.9:8080"}
	destinations = append(destinations, newLocation("dc1", "r1", idleDst))
	idleQueue := make(chan volumeTierMoveJob, 1)
	queues[pb.NewServerAddressFromDataNode(idleDst)] = idleQueue

	c := &commandVolumeTierMove{}
	release := c.Lock(busySource) // another move holds the busy source
	waiting := make(chan struct{})
	lockSource := func(src pb.ServerAddress) func() {
		if src == busySource {
			close(waiting)
		}
		return c.Lock(src)
	}
	idleDone := make(chan struct{})
	wait := startTierMoveWorkers(destinations, queues, 1, lockSource, func(dst location, job volumeTierMoveJob) {
		if job.src == idleSource {
			close(idleDone)
		}
	})
	<-waiting
	idleQueue <- volumeTierMoveJob{vid: 99, src: idleSource}
	close(idleQueue)
	select {
	case <-idleDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the only slot was held by a move waiting for its busy source")
	}
	release()
	wait()
}

// tierMoveTopology puts each named cold server on its own rack in one data
// center, with the given free bytes.
func tierMoveTopology(free map[string]uint64) *master_pb.TopologyInfo {
	dc := &master_pb.DataCenterInfo{Id: "dc1"}
	for id, bytes := range free {
		dc.RackInfos = append(dc.RackInfos, &master_pb.RackInfo{
			Id: "rack-" + id,
			DataNodeInfos: []*master_pb.DataNodeInfo{{
				Id: id,
				DiskInfos: map[string]*master_pb.DiskInfo{
					"cold": {Type: "cold", VolumeCount: 10, MaxVolumeCount: 100, FreeVolumeCount: 90, DiskFreeBytes: bytes, DiskTotalBytes: 1 << 40},
				},
			}},
		})
	}
	return &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{dc}}
}

// freshSnapshot is what each worker of ensureReplicationFulfilled places from:
// its own copy of the topology, blind to copies other workers are streaming.
func freshSnapshot(topo *master_pb.TopologyInfo) *master_pb.TopologyInfo {
	return proto.Clone(topo).(*master_pb.TopologyInfo)
}

func noCopy(*master_pb.DataNodeInfo) error { return nil }

func TestPlaceReplicaPassesOverServersBeingCopiedInto(t *testing.T) {
	c := &commandVolumeTierMove{}
	topo := tierMoveTopology(map[string]uint64{"a": 4000, "b": 3000, "c": 2000, "src": 1000})
	pref := placement.PlacementPreference{Source: "src", DiskType: types.ToDiskType("cold")}

	// keep the first worker's copy streaming while a second worker places
	streaming, release := make(chan string), make(chan struct{})
	firstDone := make(chan error, 1)
	go func() {
		_, err := c.placeReplica(freshSnapshot(topo), pref, func(dst *master_pb.DataNodeInfo) error {
			streaming <- dst.Id
			<-release
			return nil
		})
		firstDone <- err
	}()
	assert.Equal(t, "a", <-streaming, "the emptiest server goes first")

	second, err := c.placeReplica(freshSnapshot(topo), pref, noCopy)
	require.NoError(t, err)
	require.NotNil(t, second)
	assert.Equal(t, "b", second.Id, "a concurrent copy must not queue behind the one streaming into a")

	close(release)
	require.NoError(t, <-firstDone)
	third, err := c.placeReplica(freshSnapshot(topo), pref, noCopy)
	require.NoError(t, err)
	require.NotNil(t, third)
	assert.Equal(t, "a", third.Id, "a is free again once its copy is done")
	assert.Empty(t, c.copyingInto)
}

func TestPlaceReplicaCountsTheCopyOnlyWhileItStreams(t *testing.T) {
	c := &commandVolumeTierMove{}
	topo := tierMoveTopology(map[string]uint64{"a": 4000, "src": 1000})
	pref := placement.PlacementPreference{Source: "src", DiskType: types.ToDiskType("cold")}
	streamingCount := func(id string) int {
		c.copyingLock.Lock()
		defer c.copyingLock.Unlock()
		return c.copyingInto[id]
	}
	failed := errors.New("copy failed")

	dst, err := c.placeReplica(freshSnapshot(topo), pref, func(dst *master_pb.DataNodeInfo) error {
		assert.Equal(t, 1, streamingCount(dst.Id), "an extra replica counts while it streams")
		return failed
	})
	require.NotNil(t, dst)
	assert.ErrorIs(t, err, failed)
	assert.Empty(t, c.copyingInto, "a failed copy must not leave its server busy")

	err = c.copyInto("a", func() error {
		assert.Equal(t, 1, streamingCount("a"), "a first copy counts while it streams")
		return failed
	})
	assert.ErrorIs(t, err, failed)
	assert.Empty(t, c.copyingInto)

	ran := false
	dst, err = c.placeReplica(freshSnapshot(topo), placement.PlacementPreference{Source: "src", DiskType: types.ToDiskType("cold"), Exclude: map[string]bool{"a": true}},
		func(*master_pb.DataNodeInfo) error { ran = true; return nil })
	assert.Nil(t, dst, "no server qualifies")
	assert.NoError(t, err)
	assert.False(t, ran, "nothing to copy into")
	assert.Empty(t, c.copyingInto)
}

func TestPlaceReplicaPicksABusyServerWhenEveryServerIsBusy(t *testing.T) {
	c := &commandVolumeTierMove{}
	topo := tierMoveTopology(map[string]uint64{"a": 4000, "b": 3000, "c": 2000, "src": 1000})
	cold := types.ToDiskType("cold")
	c.copyingLock.Lock()
	for _, id := range []string{"a", "b", "c"} {
		c.beginCopyLocked(id)
	}
	c.copyingLock.Unlock()

	dst, err := c.placeReplica(freshSnapshot(topo), placement.PlacementPreference{Source: "src", DiskType: cold}, noCopy)
	require.NoError(t, err)
	require.NotNil(t, dst, "busy servers stay candidates")
	assert.Equal(t, "a", dst.Id)

	// Exclude still applies when every server is busy
	dst, err = c.placeReplica(freshSnapshot(topo), placement.PlacementPreference{Source: "src", DiskType: cold, Exclude: map[string]bool{"a": true}}, noCopy)
	require.NoError(t, err)
	require.NotNil(t, dst)
	assert.Equal(t, "b", dst.Id)

	for _, id := range []string{"a", "b", "c"} {
		c.endCopy(id)
	}
	assert.Empty(t, c.copyingInto)
}

func TestPlaceReplicaConcurrentCopiesNeverShareAServer(t *testing.T) {
	const servers = 8
	free := map[string]uint64{"src": 1}
	for i := 0; i < servers; i++ {
		free[fmt.Sprintf("n%d", i)] = uint64(10000 - i)
	}
	topo := tierMoveTopology(free)
	pref := placement.PlacementPreference{Source: "src", DiskType: types.ToDiskType("cold")}
	c := &commandVolumeTierMove{}

	var mu sync.Mutex
	streaming := map[string]int{}
	shared := 0
	var wg sync.WaitGroup
	// no more workers than servers, so an idle server exists at every pick
	for w := 0; w < servers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				dst, _ := c.placeReplica(freshSnapshot(topo), pref, func(dst *master_pb.DataNodeInfo) error {
					mu.Lock()
					if streaming[dst.Id]++; streaming[dst.Id] > 1 {
						shared++
					}
					mu.Unlock()
					runtime.Gosched()
					mu.Lock()
					streaming[dst.Id]--
					mu.Unlock()
					return nil
				})
				if dst == nil {
					t.Error("no target picked")
					return
				}
			}
		}()
	}
	wg.Wait()
	assert.Zero(t, shared, "two copies streamed into one server while others were idle")
	assert.Empty(t, c.copyingInto)
}

func coldNode(id string, freeSlots int64) *master_pb.DataNodeInfo {
	return &master_pb.DataNodeInfo{Id: id, DiskInfos: map[string]*master_pb.DiskInfo{
		"cold": {Type: "cold", VolumeCount: 100 - freeSlots, MaxVolumeCount: 100},
	}}
}

func TestTierMoveFailsWhenEveryTargetIsInMaintenance(t *testing.T) {
	cold := coldNode("a", 10)
	cold.Maintenance = true
	topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc1", RackInfos: []*master_pb.RackInfo{{Id: "r1", DataNodeInfos: []*master_pb.DataNodeInfo{cold}}},
	}}}

	opts := TierMoveOptions{ToDiskType: types.ToDiskType("cold")}
	_, err := MoveVolumesToTier(context.Background(), nil, io.Discard, topo, []needle.VolumeId{7}, opts)
	require.ErrorContains(t, err, "is in maintenance mode")

	// with nothing to move there is nothing to fail
	moved, err := MoveVolumesToTier(context.Background(), nil, io.Discard, topo, nil, opts)
	require.NoError(t, err)
	assert.Empty(t, moved)
}

// doVolumeTierMove takes the first destination in this order with a free slot.
func TestTierMoveDestinationIsNotAServerInMaintenance(t *testing.T) {
	maintenance, other := coldNode("a", 90), coldNode("b", 5)
	maintenance.Maintenance = true
	cold := types.ToDiskType("cold")
	locations := []location{newLocation("dc1", "r1", maintenance), newLocation("dc1", "r1", other)}

	keepDataNodesSorted(locations, cold)
	fn := capacityByFreeVolumeCount(cold)
	i := slices.IndexFunc(locations, func(l location) bool { return fn(l.dataNode) > 0 })
	require.NotEqual(t, -1, i)
	assert.Equal(t, "b", locations[i].dataNode.Id)
	assert.Zero(t, fn(maintenance))
}

func TestTierMoveExtraReplicaLeavesRoomForTheLastCopy(t *testing.T) {
	rp, err := super_block.NewReplicaPlacementFromString("111")
	require.NoError(t, err)
	moved := newLocation("dc1", "r1", coldNode("a", 10))
	other := newLocation("dc2", "r1", coldNode("b", 10))
	c := newLocation("dc1", "r2", coldNode("c", 30))
	d := newLocation("dc2", "r1", coldNode("d", 50))
	e := newLocation("dc2", "r2", coldNode("e", 20))
	replicas := []*VolumeReplica{{location: &moved}, {location: &other}}
	spare := []location{c, d, e}

	pick := func(accept func(dn *master_pb.DataNodeInfo, dc, rack string) bool) string {
		topo := topologyFromLocations([]location{moved, other, c, d, e})
		dst := placement.PickTarget(topo, placement.PlacementPreference{
			Source:   "a",
			DiskType: types.ToDiskType("cold"),
			Exclude:  map[string]bool{"b": true},
			Accept:   accept,
		})
		require.NotNil(t, dst)
		return dst.Id
	}
	assert.Equal(t, "c", pick(func(dn *master_pb.DataNodeInfo, dc, rack string) bool {
		return satisfyReplicaPlacement(rp, replicas, newLocation(dc, rack, dn))
	}), "c satisfies 111 on its own and ranks first in the moved replica's data center")
	assert.Equal(t, "d", pick(func(dn *master_pb.DataNodeInfo, dc, rack string) bool {
		return leavesRoomForRest(rp, replicas, newLocation(dc, rack, dn), spare, 1)
	}), "after c, dc1 holds two copies and neither d nor e could take the last one")

	assert.True(t, leavesRoomForRest(rp, append(replicas, &VolumeReplica{location: &d}), e, []location{c, e}, 0))
	assert.False(t, leavesRoomForRest(rp, append(replicas, &VolumeReplica{location: &d}), c, []location{c, e}, 0))
}

func TestTierMoveExtraReplicaRoomCountsEveryNodeOfARack(t *testing.T) {
	rp, err := super_block.NewReplicaPlacementFromString("012")
	require.NoError(t, err)
	moved := newLocation("dc1", "r1", coldNode("a", 10))
	x := newLocation("dc1", "r2", coldNode("x", 10))
	d := newLocation("dc1", "r1", coldNode("d", 10))
	d2 := newLocation("dc1", "r1", coldNode("d2", 10))
	// with d placed, x and d2 complete it; d itself must not use up rack r1's turn
	assert.True(t, leavesRoomForRest(rp, []*VolumeReplica{{location: &moved}}, d, []location{x, d, d2}, 2))
}

// roomBySearch tries every order of picks, one node per rack per step: the
// exhaustive answer roomForReplicas must match.
func roomBySearch(rp *super_block.ReplicaPlacement, replicas []*VolumeReplica, loc location, spare []location, rest int) bool {
	if !satisfyReplicaPlacement(rp, replicas, loc) {
		return false
	}
	if rest == 0 {
		return true
	}
	placed := append(replicas[:len(replicas):len(replicas)], &VolumeReplica{location: &loc})
	tried := make(map[string]bool)
	for i, next := range spare {
		held := false
		for _, r := range placed {
			held = held || r.location.dataNode.Id == next.dataNode.Id
		}
		if tried[next.Rack()] || held {
			continue
		}
		tried[next.Rack()] = true
		if roomBySearch(rp, placed, next, spare[i+1:], rest-1) {
			return true
		}
	}
	return false
}

func TestTierMoveExtraReplicaRoomMatchesTheSearch(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for round := 0; round < 3000; round++ {
		rp, err := super_block.NewReplicaPlacementFromString(fmt.Sprintf("%d%d%d", r.Intn(3), r.Intn(3), r.Intn(3)))
		require.NoError(t, err)
		var nodes []location
		for dc := 0; dc <= r.Intn(3); dc++ {
			for rack := 0; rack <= r.Intn(3); rack++ {
				for n := r.Intn(4); n > 0; n-- {
					nodes = append(nodes, newLocation(fmt.Sprintf("dc%d", dc), fmt.Sprintf("r%d", rack), coldNode(fmt.Sprintf("n%d", len(nodes)), 10)))
				}
			}
		}
		if len(nodes) < 2 {
			continue
		}
		r.Shuffle(len(nodes), func(i, j int) { nodes[i], nodes[j] = nodes[j], nodes[i] })
		cut := 1 + r.Intn(min(4, len(nodes)-1))
		var replicas []*VolumeReplica
		for i := range nodes[:cut] {
			replicas = append(replicas, &VolumeReplica{location: &nodes[i]})
		}
		spare := nodes[cut:]
		rest := r.Intn(5)
		for _, loc := range spare {
			want := roomBySearch(rp, replicas, loc, spare, rest)
			require.Equal(t, want, leavesRoomForRest(rp, replicas, loc, spare, rest),
				"round %d: %s, %d replicas, pick %s %s, %d spare, rest %d", round, rp, len(replicas), loc.Rack(), loc.dataNode.Id, len(spare), rest)
		}
	}
}

func TestTierMoveExtraReplicaRoomWithManyRacksAnswersAtOnce(t *testing.T) {
	rp, err := super_block.NewReplicaPlacementFromString("099")
	require.NoError(t, err)
	moved := newLocation("dc1", "r0", coldNode("a", 10))
	var spare []location
	for i := 1; i <= 30; i++ {
		spare = append(spare, newLocation("dc1", fmt.Sprintf("r%d", i), coldNode(fmt.Sprintf("n%d", i), 10)))
	}
	// 099 needs ten racks and ten copies on one of them; no rack has a second node
	assert.False(t, leavesRoomForRest(rp, []*VolumeReplica{{location: &moved}}, spare[0], spare, 17))
	assert.True(t, leavesRoomForRest(rp, []*VolumeReplica{{location: &moved}}, spare[0], spare, 8))
}

func TestVolumeSelectionNeedsEveryReplicaQuiet(t *testing.T) {
	now := time.Now()
	replica := func(id uint32, modifiedAt time.Time) *master_pb.DataNodeInfo {
		return &master_pb.DataNodeInfo{Id: fmt.Sprintf("node-%d-%d", id, modifiedAt.Unix()), DiskInfos: map[string]*master_pb.DiskInfo{"hdd": {
			VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: id, Size: 900 << 20, ModifiedAtSecond: modifiedAt.Unix(), DiskType: "hdd"}},
		}}}
	}
	twoDaysAgo, aMinuteAgo := now.Add(-48*time.Hour), now.Add(-time.Minute)
	topologyInfo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc1",
		RackInfos: []*master_pb.RackInfo{
			{Id: "r1", DataNodeInfos: []*master_pb.DataNodeInfo{replica(1, twoDaysAgo), replica(2, twoDaysAgo)}},
			{Id: "r2", DataNodeInfos: []*master_pb.DataNodeInfo{replica(1, aMinuteAgo), replica(2, twoDaysAgo)}},
		},
	}}}

	vids, err := collectVolumeIdsForTierChange(topologyInfo, 1000, types.ToDiskType(types.HddType), "", "", 50, 24*time.Hour)
	if err != nil {
		t.Fatalf("collectVolumeIdsForTierChange: %v", err)
	}
	if !slices.Equal(vids, []needle.VolumeId{2}) {
		t.Errorf("selected %v, want only volume 2: volume 1 has a replica written a minute ago", vids)
	}
}

func TestVolumeSelectionReadCheckStopsWithContext(t *testing.T) {
	// A volume server that accepts connections and never answers.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			defer conn.Close()
		}
	}()
	port := listener.Addr().(*net.TCPAddr).Port
	topologyInfo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc1",
		RackInfos: []*master_pb.RackInfo{{Id: "r1", DataNodeInfos: []*master_pb.DataNodeInfo{{
			Id: fmt.Sprintf("127.0.0.1:%d", port), GrpcPort: uint32(port),
			DiskInfos: map[string]*master_pb.DiskInfo{"hdd": {VolumeInfos: []*master_pb.VolumeInformationMessage{
				{Id: 1, Size: 900 << 20, ModifiedAtSecond: time.Now().Add(-48 * time.Hour).Unix(), DiskType: "hdd"},
			}}},
		}}}},
	}}}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	vids, err := SelectVolumesForTierMove(ctx, io.Discard, topologyInfo, 1000, grpc.WithTransportCredentials(insecure.NewCredentials()), TierMoveSelection{
		FromDiskType: types.ToDiskType(types.HddType),
		FullPercent:  50,
		QuietFor:     24 * time.Hour,
		ReadQuietFor: time.Hour,
	})
	require.NoError(t, err)
	assert.Empty(t, vids, "a volume whose read status is unknown stays")
	assert.Less(t, time.Since(start), 10*time.Second, "the read check outlived its context")
}
