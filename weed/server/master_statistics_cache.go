package weed_server

import (
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/seaweedfs/seaweedfs/weed/topology"
)

// statisticsCacheMaxEntries caps how many collections are cached at once, so
// requests for many distinct names cannot grow the cache without bound.
const statisticsCacheMaxEntries = 1024

// statisticsAggregate is what Statistics reads from the topology for one
// collection, before the requested replication is applied. It holds no
// pointers, so every caller gets its own copy.
type statisticsAggregate struct {
	stats           topology.VolumeLayoutStats
	clusterUsedSize uint64
	totalSize       uint64
}

type statisticsCacheEntry struct {
	aggregate statisticsAggregate
	expiresAt time.Time
	// leaderSince is the leader change the aggregate was computed under
	leaderSince time.Time
}

// statisticsCache keeps the aggregate of each collection for a short time and
// computes it once for concurrent callers. The zero value is ready to use.
type statisticsCache struct {
	group singleflight.Group

	mu      sync.Mutex
	entries map[string]statisticsCacheEntry

	// now replaces time.Now in tests
	now func() time.Time
}

// get returns the aggregate of the collection, calling compute when no entry
// younger than ttl was computed under the same leader change. A ttl of zero or
// less always computes and stores nothing.
func (c *statisticsCache) get(collection string, ttl time.Duration, leaderSince time.Time, compute func() statisticsAggregate) statisticsAggregate {
	if ttl <= 0 {
		return compute()
	}
	if aggregate, found := c.lookup(collection, leaderSince); found {
		return aggregate
	}
	v, _, _ := c.group.Do(collection, func() (interface{}, error) {
		// the previous computation may have finished since the lookup above
		if aggregate, found := c.lookup(collection, leaderSince); found {
			return aggregate, nil
		}
		// the entry ages from before the walk, not from when it finished
		expiresAt := c.clock().Add(ttl)
		aggregate := compute()
		c.store(collection, statisticsCacheEntry{aggregate: aggregate, expiresAt: expiresAt, leaderSince: leaderSince})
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

func (c *statisticsCache) lookup(collection string, leaderSince time.Time) (statisticsAggregate, bool) {
	now := c.clock()
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, found := c.entries[collection]
	if !found || !now.Before(entry.expiresAt) || !entry.leaderSince.Equal(leaderSince) {
		return statisticsAggregate{}, false
	}
	return entry.aggregate, true
}

// store drops every entry that expired or belongs to another leader change
// before adding the new one, and adds nothing when the cache is still full.
func (c *statisticsCache) store(collection string, entry statisticsCacheEntry) {
	now := c.clock()
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, existing := range c.entries {
		if !now.Before(existing.expiresAt) || !existing.leaderSince.Equal(entry.leaderSince) {
			delete(c.entries, key)
		}
	}
	if len(c.entries) >= statisticsCacheMaxEntries {
		return
	}
	if c.entries == nil {
		c.entries = make(map[string]statisticsCacheEntry)
	}
	c.entries[collection] = entry
}
