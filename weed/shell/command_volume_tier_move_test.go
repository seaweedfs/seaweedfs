package shell

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/stretchr/testify/assert"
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
	// destinations 0 and 1 read from the busy source, destination 2 from an idle one
	destinations, queues := tierMoveQueues(3, 1, func(i int) pb.ServerAddress {
		if i < 2 {
			return busySource
		}
		return idleSource
	})
	c := &commandVolumeTierMove{}
	release := c.Lock(busySource) // another move holds the busy source

	idleDone := make(chan struct{})
	wait := startTierMoveWorkers(destinations, queues, 1, c.Lock, func(dst location, job volumeTierMoveJob) {
		if job.src == idleSource {
			close(idleDone)
		}
	})
	select {
	case <-idleDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the only slot was held by a move waiting for its busy source")
	}
	release()
	wait()
}
