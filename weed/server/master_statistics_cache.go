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

// statisticsCacheMaxEntries caps how many named collections are cached at
// once, so requests for many distinct names cannot grow the cache without
// bound. The entry of all collections is kept on top of them.
const statisticsCacheMaxEntries = 1024

// statisticsAggregate is what Statistics reads from the topology in one walk:
// of one collection, or of all of them for the collection "". It holds no
// pointers, so every caller gets its own copy.
type statisticsAggregate struct {
	stats topology.VolumeLayoutStats
	// totalSize is the capacity of the cluster, which only the walk of all
	// collections works out
	totalSize uint64
}

type statisticsCacheEntry struct {
	aggregate statisticsAggregate
	expiresAt time.Time
	// leaderSince is the leader change the aggregate was computed under
	leaderSince time.Time
}

// statisticsCache keeps the aggregate of all collections, which every answer
// needs, and that of each collection asked about for a short time, and
// computes each once for concurrent callers. The zero value is ready to use.
type statisticsCache struct {
	group singleflight.Group

	mu sync.Mutex
	// entries is keyed by collection, "" being all of them
	entries map[string]statisticsCacheEntry

	// now replaces time.Now in tests
	now func() time.Time
	// walked, when a test sets it, is called before each walk of the topology
	// with the collection walked
	walked func(collection string)
}

// get returns the aggregate of the collection, calling compute when no entry
// younger than statisticsCacheTTL was computed under the same leader change.
func (c *statisticsCache) get(collection string, leaderSince time.Time, compute func(collection string) statisticsAggregate) statisticsAggregate {
	if aggregate, found := c.lookup(collection, leaderSince); found {
		return aggregate
	}
	v, _, _ := c.group.Do(statisticsWalkKey(leaderSince, collection), func() (interface{}, error) {
		// the previous computation may have finished since the lookup above
		if aggregate, found := c.lookup(collection, leaderSince); found {
			return aggregate, nil
		}
		// the entry ages from before the walk, not from when it finished
		expiresAt := c.clock().Add(statisticsCacheTTL)
		aggregate := compute(collection)
		c.store(collection, statisticsCacheEntry{aggregate: aggregate, expiresAt: expiresAt, leaderSince: leaderSince})
		return aggregate, nil
	})
	return v.(statisticsAggregate)
}

// statisticsWalkKey names a walk callers may share: one that started under
// another leader change is not shared.
func statisticsWalkKey(leaderSince time.Time, collection string) string {
	return strconv.FormatInt(leaderSince.Unix(), 10) + "." + strconv.Itoa(leaderSince.Nanosecond()) + "/" + collection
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

// store drops every entry that expired or belongs to an earlier leader change
// before adding the new one. It adds nothing computed under an earlier leader
// change than an entry it holds, and no named collection when the cache is
// still full of them.
func (c *statisticsCache) store(collection string, entry statisticsCacheEntry) {
	now := c.clock()
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, existing := range c.entries {
		switch {
		case !now.Before(existing.expiresAt):
			delete(c.entries, key)
		case existing.leaderSince.After(entry.leaderSince):
			// the walk outlived its leader change
			return
		case !existing.leaderSince.Equal(entry.leaderSince):
			delete(c.entries, key)
		}
	}
	if collection != "" {
		named := len(c.entries)
		if _, found := c.entries[""]; found {
			named--
		}
		if named >= statisticsCacheMaxEntries {
			return
		}
	}
	if c.entries == nil {
		c.entries = make(map[string]statisticsCacheEntry)
	}
	c.entries[collection] = entry
}
