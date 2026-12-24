package filer

import (
	"hash/maphash"
	"sync"
	"time"
)

// recentWritesKept is how long a key written on the primary is not read from a
// replica. It only has to be longer than a replica in service falls behind.
const recentWritesKept = 10 * time.Second

// RecentWrites are the keys a store wrote on its primary a moment ago, by this
// filer or by a peer whose event this filer has seen. A replica that is behind
// still has the value from before, and a mount that takes it keeps it: the
// event that would correct it has passed. These keys are read from the primary.
//
// A nil *RecentWrites, of a store without replicas, notes nothing.
type RecentWrites struct {
	seed maphash.Seed
	now  func() time.Time

	mu       sync.RWMutex
	turned   time.Time
	current  map[uint64]struct{} // since turned
	previous map[uint64]struct{} // in the recentWritesKept before
}

func NewRecentWrites() *RecentWrites {
	return &RecentWrites{seed: maphash.MakeSeed(), now: time.Now, turned: time.Now(), current: make(map[uint64]struct{})}
}

// Note is called before a write, so that no reader finds it half noted, and
// again once it returns.
func (r *RecentWrites) Note(keys ...string) {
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

func (r *RecentWrites) turn(now time.Time) {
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

// Has reports whether a replica may answer a read of key asked at asked with
// the value from before a write: the key was written a moment ago, or the read
// has been out so long that a write made meanwhile may be forgotten.
func (r *RecentWrites) Has(key string, asked time.Time) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	now := r.now()
	if now.Sub(asked) >= recentWritesKept {
		return true
	}
	since := now.Sub(r.turned)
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
