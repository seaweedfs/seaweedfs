package redis3

import (
	"hash/maphash"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// recentWritesKept is how long a key written on the primary is not read from a
// replica. It only has to be longer than a replica in service falls behind.
const recentWritesKept = 10 * time.Second

// recentWrites are the keys written on the primary a moment ago, by this filer
// or by a peer whose event this filer has seen. A replica that is behind still
// has the value from before, and a mount that takes it keeps it: the event that
// would correct it has passed. These keys are read from the primary.
//
// A nil *recentWrites, of a store without replicas, notes nothing.
type recentWrites struct {
	seed maphash.Seed
	now  func() time.Time

	mu       sync.RWMutex
	turned   time.Time
	current  map[uint64]struct{} // since turned
	previous map[uint64]struct{} // in the recentWritesKept before
}

func newRecentWrites() *recentWrites {
	return &recentWrites{seed: maphash.MakeSeed(), now: time.Now, turned: time.Now(), current: make(map[uint64]struct{})}
}

// note is called before a write, so that no reader finds it half noted.
func (r *recentWrites) note(keys ...string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.turn(r.now())
	for _, key := range keys {
		// Two keys with one hash only cost a read of the primary.
		r.current[maphash.String(r.seed, key)] = struct{}{}
	}
}

func (r *recentWrites) turn(now time.Time) {
	since := now.Sub(r.turned)
	if since < recentWritesKept {
		return
	}
	r.previous = r.current
	if since >= 2*recentWritesKept {
		r.previous = nil
	}
	r.current, r.turned = make(map[uint64]struct{}), now
}

func (r *recentWrites) has(key string) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	since := r.now().Sub(r.turned)
	if since >= 2*recentWritesKept {
		return false
	}
	hash := maphash.String(r.seed, key)
	if _, found := r.current[hash]; found {
		return true
	}
	if since >= recentWritesKept {
		return false
	}
	_, found := r.previous[hash]
	return found
}

// NotePeerWrite tells the store that another filer has written the entry at
// path, before anyone hears of it from this one.
func (store *UniversalRedis3Store) NotePeerWrite(path util.FullPath) {
	store.recent.note(store.getKey(string(path)))
}
