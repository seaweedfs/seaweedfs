package filer

import (
	"container/list"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/util/mem"
)

const DefaultReaderCacheMemoryLimit = 256 << 20

type ReaderCacheBudget struct {
	sync.Mutex
	limit        int64
	used         int64
	reservations map[*SingleChunkCacher]int64
	idle         list.List
	idleEntries  map[*SingleChunkCacher]*list.Element
	changed      util.Signal
}

func NewReaderCacheBudget(limit int64) *ReaderCacheBudget {
	if limit <= 0 {
		limit = DefaultReaderCacheMemoryLimit
	}
	return &ReaderCacheBudget{
		limit:        limit,
		reservations: make(map[*SingleChunkCacher]int64),
		idleEntries:  make(map[*SingleChunkCacher]*list.Element),
	}
}

func (b *ReaderCacheBudget) reserve(s *SingleChunkCacher) error {
	if s.chunkSize < 0 || s.chunkSize > util_http.MaxChunkBuffer {
		return fmt.Errorf("invalid chunk size %d", s.chunkSize)
	}
	if b == nil {
		return nil
	}
	size := int64(mem.AllocationSize(s.chunkSize))
	if size > b.limit {
		return fmt.Errorf("chunk buffer needs %d bytes, exceeding reader cache budget %d; increase the readerCacheSizeMB budget", size, b.limit)
	}
	for {
		// a cancelled download must not evict a chunk for itself
		if err := s.ctx.Err(); err != nil {
			return err
		}

		b.Lock()
		if size <= b.limit-b.used {
			b.used += size
			b.reservations[s] = size
			if atomic.LoadInt32(&s.pins) > 0 {
				// a stream pins its download before it reserves, so pinsChanged
				// missed it, and pinned chunks now hold more of the budget
				b.changed.Broadcast()
			}
			b.Unlock()
			return nil
		}
		// Prefer evicting an idle chunk no stream is positioned in. Fall back
		// to the oldest pinned one once pinned chunks alone leave no room, so
		// abandoned pins cannot block the budget. Below that, a download no
		// stream is in holds the rest and becomes idle when it finishes.
		var victim *SingleChunkCacher
		var entry *list.Element
		pinnedVictim := false
		for e := b.idle.Front(); e != nil; e = e.Next() {
			c := e.Value.(*SingleChunkCacher)
			if atomic.LoadInt32(&c.pins) == 0 {
				victim, entry = c, e
				pinnedVictim = false
				break
			}
			if victim == nil {
				victim, entry = c, e
				pinnedVictim = true
			}
		}
		if pinnedVictim && size <= b.limit-b.pinnedLocked() {
			entry = nil
		}
		if entry != nil {
			b.idle.Remove(entry)
			delete(b.idleEntries, victim)
			b.Unlock()
			if !victim.parent.evictForBudget(victim, pinnedVictim) {
				// The victim was pinned between selection and removal: keep it
				// evictable so a pin abandoned in that gap cannot wedge the
				// budget, then retry the selection.
				b.Lock()
				if _, ok := b.reservations[victim]; ok && b.idleEntries[victim] == nil {
					b.idleEntries[victim] = b.idle.PushBack(victim)
					b.changed.Broadcast()
				}
				b.Unlock()
			}
			continue
		}
		changed := b.changed.Wait()
		b.Unlock()
		select {
		case <-changed:
		case <-s.ctx.Done():
			return s.ctx.Err()
		}
	}
}

// pinnedLocked sums the reservations of chunks a stream is positioned in.
func (b *ReaderCacheBudget) pinnedLocked() (n int64) {
	for s, size := range b.reservations {
		if atomic.LoadInt32(&s.pins) > 0 {
			n += size
		}
	}
	return n
}

// canFit reports whether a whole-chunk buffer of this size can ever be
// reserved. A chunk bigger than the budget, or than any chunk can be, cannot be
// read through the whole-chunk path at all, so callers must fall back to range
// fetches.
func (b *ReaderCacheBudget) canFit(size uint64) bool {
	if size > util_http.MaxChunkBuffer {
		return false
	}
	return b == nil || int64(mem.AllocationSize(int(size))) <= b.limit
}

// TryReserveScratch takes size bytes for a buffer that a hedged chunk read
// borrows while it races the download holding the chunk's own reservation.
// Like a download it evicts idle chunks no stream is positioned in, but it
// never waits and never evicts a pinned chunk: a hedge that does not fit is
// simply not sent. A nil budget has room for anything.
func (b *ReaderCacheBudget) TryReserveScratch(size int) bool {
	if b == nil {
		return true
	}
	n := int64(mem.AllocationSize(size))
	if n > b.limit {
		return false
	}
	for {
		b.Lock()
		if n <= b.limit-b.used {
			b.used += n
			b.Unlock()
			return true
		}
		var victim *SingleChunkCacher
		var entry *list.Element
		for e := b.idle.Front(); e != nil; e = e.Next() {
			if c := e.Value.(*SingleChunkCacher); atomic.LoadInt32(&c.pins) == 0 {
				victim, entry = c, e
				break
			}
		}
		if entry == nil {
			b.Unlock()
			return false
		}
		b.idle.Remove(entry)
		delete(b.idleEntries, victim)
		b.Unlock()
		if !victim.parent.evictForBudget(victim, false) {
			// pinned meanwhile: keep it evictable, as reserve does, and give up
			b.Lock()
			if _, ok := b.reservations[victim]; ok && b.idleEntries[victim] == nil {
				b.idleEntries[victim] = b.idle.PushBack(victim)
				b.changed.Broadcast()
			}
			b.Unlock()
			return false
		}
	}
}

// ReleaseScratch returns what TryReserveScratch took.
func (b *ReaderCacheBudget) ReleaseScratch(size int) {
	if b == nil {
		return
	}
	b.Lock()
	defer b.Unlock()
	b.used -= int64(mem.AllocationSize(size))
	b.changed.Broadcast()
}

func (b *ReaderCacheBudget) complete(s *SingleChunkCacher) {
	if b == nil {
		return
	}
	b.Lock()
	defer b.Unlock()
	if _, found := b.reservations[s]; found && b.idleEntries[s] == nil {
		b.idleEntries[s] = b.idle.PushBack(s)
		b.changed.Broadcast()
	}
}

func (b *ReaderCacheBudget) release(s *SingleChunkCacher) {
	if b == nil {
		return
	}
	b.Lock()
	defer b.Unlock()
	if size, found := b.reservations[s]; found {
		b.used -= size
		delete(b.reservations, s)
		if entry := b.idleEntries[s]; entry != nil {
			b.idle.Remove(entry)
			delete(b.idleEntries, s)
		}
		b.changed.Broadcast()
	}
}

// pinsChanged wakes reservations waiting for room when a stream first enters
// s or the last one leaves it. Whether they wait or evict a pinned chunk
// depends on which chunks have a stream in them, and a chunk out of the map
// isn't released when its last stream leaves.
func (b *ReaderCacheBudget) pinsChanged(s *SingleChunkCacher) {
	if b == nil {
		return
	}
	b.Lock()
	defer b.Unlock()
	if _, found := b.reservations[s]; found {
		b.changed.Broadcast()
	}
}
