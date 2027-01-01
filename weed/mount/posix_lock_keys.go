package mount

import (
	"maps"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// lockHolder is who holds a lock on a file, by the number the kernel gives it: a
// process or an open file for a byte-range lock, an open file for a flock.
type lockHolder struct {
	inode, owner uint64
	flock        bool
}

// everyLock is the request to unlock all that holder has.
func (holder lockHolder) everyLock(sid uint64) posixlock.Range {
	return posixlock.Range{End: math.MaxUint64, Type: posixlock.Unlock, Sid: sid, Owner: holder.owner, IsFlock: holder.flock}
}

// heldLockKeys has the keys that the filers know each holder's locks by. The file
// may be renamed or removed while it is locked, so its key at the time of the
// unlock says nothing. A key without a lock costs a call that unlocks nothing; a
// lock without its key would never be given up. The zero value is empty.
type heldLockKeys struct {
	mu sync.Mutex
	m  map[lockHolder]heldKeys
}

// heldKeys are the keys of one holder with its locks there, and the handle of the
// open file that it asked for its last lock through, or 0 if that is not known. A
// key has no locks when a call for one failed, which the filer may have granted.
type heldKeys struct {
	keys map[string]*posixlock.Set
	fh   uint64
}

func (h *heldLockKeys) add(holder lockHolder, key string, fh uint64, granted ...posixlock.Range) {
	h.mu.Lock()
	defer h.mu.Unlock()
	held := h.m[holder]
	if held.keys == nil {
		held.keys = make(map[string]*posixlock.Set)
	}
	if held.keys[key] == nil {
		held.keys[key] = &posixlock.Set{}
	}
	for _, lk := range granted {
		held.keys[key].Grant(lk)
	}
	if fh != 0 {
		held.fh = fh
	}
	if h.m == nil {
		h.m = make(map[lockHolder]heldKeys)
	}
	h.m[holder] = held
}

// adopt gives holder the flocks of its number that have no file, with inode 0: a
// handover from an earlier release does not tell it. Only one open file has the
// number while it is locked.
func (h *heldLockKeys) adopt(holder lockHolder) {
	h.mu.Lock()
	defer h.mu.Unlock()
	nameless := lockHolder{owner: holder.owner, flock: true}
	found, ok := h.m[nameless]
	if !ok || !holder.flock || holder == nameless {
		return
	}
	held := h.m[holder]
	if held.keys == nil {
		held.keys = make(map[string]*posixlock.Set)
	}
	for key, set := range found.keys {
		if held.keys[key] == nil {
			held.keys[key] = &posixlock.Set{}
		}
		for _, lk := range set.Locks() {
			held.keys[key].Grant(lk)
		}
	}
	h.m[holder] = held
	delete(h.m, nameless)
}

func (h *heldLockKeys) of(holder lockHolder) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Sorted(maps.Keys(h.m[holder].keys))
}

// locks returns the locks that holder has on key.
func (h *heldLockKeys) locks(holder lockHolder, key string) []posixlock.Range {
	h.mu.Lock()
	defer h.mu.Unlock()
	if set := h.m[holder].keys[key]; set != nil {
		return slices.Clone(set.Locks())
	}
	return nil
}

// isOf reports whether the locks of holder may be those of the open file fh, or
// of any with 0. The kernel does not wait until a file is closed, and gives its
// number to the next one that is opened: they can be that one's by now.
func (h *heldLockKeys) isOf(holder lockHolder, fh uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	last := h.m[holder].fh
	return fh == 0 || last == 0 || last == fh
}

// release takes what lk names from holder's locks on key, and returns what the filer
// has to give up. That leaves out the locks that the same number has on key through
// another file: one that was removed and the next of that name have the same key,
// and the filer knows the number only. A claim without an open file may be from a
// handover, and nobody's. Where only read locks are left of a write lock, reads has
// them.
func (h *heldLockKeys) release(holder lockHolder, key string, lk posixlock.Range) (free, reads []posixlock.Range) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var left posixlock.Set
	if set := h.m[holder].keys[key]; set != nil {
		others := h.ofOthers(holder, key)
		for _, was := range set.Locks() {
			for _, other := range others {
				if part, ok := overlapOf(other, was, lk); ok && was.Type == posixlock.Write && other.Type == posixlock.Read {
					left.Grant(part)
				}
			}
		}
		for _, other := range others {
			if other.Type == posixlock.Write {
				left.Release(other)
			}
		}
		set.Release(lk)
	}
	return h.unclaimed(holder, key, lk), slices.Clone(left.Locks())
}

// ofOthers lists the locks that the number of holder has on key through other files.
func (h *heldLockKeys) ofOthers(holder lockHolder, key string) (locks []posixlock.Range) {
	for other, held := range h.m {
		if set := held.keys[key]; set != nil && other != holder && other.owner == holder.owner && other.flock == holder.flock && held.fh != 0 {
			locks = append(locks, set.Locks()...)
		}
	}
	return locks
}

// overlapOf is the part of lk that is in all of the ranges.
func overlapOf(lk posixlock.Range, ranges ...posixlock.Range) (posixlock.Range, bool) {
	for _, r := range ranges {
		if r.Start > lk.Start {
			lk.Start = r.Start
		}
		if r.End < lk.End {
			lk.End = r.End
		}
	}
	return lk, lk.Start <= lk.End
}

// asked is what to ask the filer for when holder locks lk. A read lock would take the
// place of a write lock that the same number has on key through another file, so that
// part stays a write lock. What lowers a write lock of holder itself comes last: no one
// can be in the way there, and a part that is refused before leaves that lock as it was.
func (h *heldLockKeys) asked(holder lockHolder, key string, lk posixlock.Range) []posixlock.Range {
	h.mu.Lock()
	defer h.mu.Unlock()
	var parts posixlock.Set
	parts.Grant(lk)
	for _, other := range h.ofOthers(holder, key) {
		if part, ok := overlapOf(other, lk); ok && other.Type == posixlock.Write {
			parts.Grant(part)
		}
	}
	set := h.m[holder].keys[key]
	if len(parts.Locks()) == 1 || set == nil {
		return slices.Clone(parts.Locks())
	}
	var lowered []posixlock.Range
	for _, part := range slices.Clone(parts.Locks()) {
		for _, own := range set.Locks() {
			if low, ok := overlapOf(part, own); ok && part.Type == posixlock.Read && own.Type == posixlock.Write {
				lowered = append(lowered, low)
				parts.Release(low)
			}
		}
	}
	return append(slices.Clone(parts.Locks()), lowered...)
}

// unclaimed is the part of lk that neither holder nor another file's has locked.
func (h *heldLockKeys) unclaimed(holder lockHolder, key string, lk posixlock.Range) []posixlock.Range {
	var rest posixlock.Set
	rest.Grant(lk)
	claims := h.ofOthers(holder, key)
	if set := h.m[holder].keys[key]; set != nil {
		claims = append(claims, set.Locks()...)
	}
	for _, claimed := range claims {
		rest.Release(claimed)
	}
	return slices.Clone(rest.Locks())
}

// leftover is what the filer may still have on key for holder's number, though
// nobody has it locked.
func (h *heldLockKeys) leftover(holder lockHolder, key string, sid uint64) []posixlock.Range {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.unclaimed(holder, key, holder.everyLock(sid))
}

// dropEmpty forgets key for holder if it has no locks there.
func (h *heldLockKeys) dropEmpty(holder lockHolder, key string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	held := h.m[holder]
	if set := held.keys[key]; set == nil || !set.Empty() {
		return
	}
	delete(held.keys, key)
	if len(held.keys) == 0 {
		delete(h.m, holder)
	}
}

// openFile is the handle that holder asked for its last lock through, or 0.
func (h *heldLockKeys) openFile(holder lockHolder) uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.m[holder].fh
}

func (h *heldLockKeys) dropAll(holder lockHolder) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.m, holder)
}

// keyOfHolder is a key and one who has locks on it.
type keyOfHolder struct {
	lockHolder
	key string
}

// at lists the keys that path and what is below it are known by, all with "".
// Not those of files with several hard links, which no path tells.
func (h *heldLockKeys) at(path util.FullPath) (keys []keyOfHolder) {
	name := posixLockKeyPrefix + string(path)
	h.mu.Lock()
	defer h.mu.Unlock()
	for holder, held := range h.m {
		for key := range held.keys {
			if path == "" || key == name || strings.HasPrefix(key, name) && key[len(name)] == '/' {
				keys = append(keys, keyOfHolder{holder, key})
			}
		}
	}
	return keys
}
