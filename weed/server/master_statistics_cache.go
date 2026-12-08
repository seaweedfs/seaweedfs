package weed_server

import (
	"strconv"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/seaweedfs/seaweedfs/weed/topology"
)

// statisticsCacheTTL is how long the leader reuses an aggregate. Mounts answer
// statfs from statistics they refresh in the background, so staleness of this
// order does not show.
const statisticsCacheTTL = 5 * time.Second

// statisticsAggregate is what Statistics reads from the topology in one walk,
// so that the used size of a collection and the free space of the cluster in
// one answer are from the same moment. It is shared by every caller and must
// not be modified.
type statisticsAggregate struct {
	// cluster is the stats of all collections
	cluster     topology.VolumeLayoutStats
	collections map[string]topology.VolumeLayoutStats
	// totalSize is the capacity of the cluster
	totalSize uint64
}

// statisticsCache keeps the latest aggregate for a short time, and computes it
// once for concurrent callers. The zero value is ready to use.
type statisticsCache struct {
	group singleflight.Group

	mu        sync.Mutex
	aggregate statisticsAggregate
	expiresAt time.Time
	// leaderSince is the leader change the aggregate was computed under
	leaderSince time.Time

	// now replaces time.Now in tests
	now func() time.Time
	// walked, when a test sets it, is called before each walk of the topology
	walked func()
}

// get returns the aggregate, calling compute when none younger than
// statisticsCacheTTL was computed under the same leader change.
func (c *statisticsCache) get(leaderSince time.Time, compute func() statisticsAggregate) statisticsAggregate {
	if aggregate, found := c.lookup(leaderSince); found {
		return aggregate
	}
	// a walk that started under another leader change is not shared
	key := strconv.FormatInt(leaderSince.Unix(), 10) + "." + strconv.Itoa(leaderSince.Nanosecond())
	v, _, _ := c.group.Do(key, func() (interface{}, error) {
		// the previous computation may have finished since the lookup above
		if aggregate, found := c.lookup(leaderSince); found {
			return aggregate, nil
		}
		// the aggregate ages from before the walk, not from when it finished
		expiresAt := c.clock().Add(statisticsCacheTTL)
		aggregate := compute()
		c.store(aggregate, expiresAt, leaderSince)
		return aggregate, nil
	})
	return v.(statisticsAggregate)
}

func (c *statisticsCache) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *statisticsCache) lookup(leaderSince time.Time) (statisticsAggregate, bool) {
	now := c.clock()
	c.mu.Lock()
	defer c.mu.Unlock()
	if !now.Before(c.expiresAt) || !c.leaderSince.Equal(leaderSince) {
		return statisticsAggregate{}, false
	}
	return c.aggregate, true
}

// store keeps the aggregate unless the one held was computed under a later
// leader change, which a walk that outlived its leader change must not replace.
func (c *statisticsCache) store(aggregate statisticsAggregate, expiresAt, leaderSince time.Time) {
	now := c.clock()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leaderSince.After(leaderSince) && now.Before(c.expiresAt) {
		return
	}
	c.aggregate, c.expiresAt, c.leaderSince = aggregate, expiresAt, leaderSince
}
