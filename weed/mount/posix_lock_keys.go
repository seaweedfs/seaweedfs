package mount

import (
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

// of returns the locks among locks, all of one key, that holder has.
func (holder lockHolder) of(locks []posixlock.Range) (own []posixlock.Range) {
	for _, lk := range locks {
		if lk.Owner == holder.owner && lk.IsFlock == holder.flock {
			own = append(own, lk)
		}
	}
	return own
}

// heldLockKeys has the keys that the filers know each holder's locks by. The file
// may be renamed or removed while it is locked, so its key at the time of the
// unlock says nothing. A key without a lock costs a call that unlocks nothing; a
// lock without its key would never be given up. The zero value is empty.
type heldLockKeys struct {
	mu sync.Mutex
	m  map[lockHolder]heldKeys
}

// heldKeys are the keys of one holder, and the handle of the open file that it
// asked for its last lock through, or 0 if that is not known.
type heldKeys struct {
	keys []string
	fh   uint64
}

func (h *heldLockKeys) add(holder lockHolder, key string, fh uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	held := h.m[holder]
	if !slices.Contains(held.keys, key) {
		held.keys = append(held.keys, key)
	}
	if fh != 0 {
		held.fh = fh
	}
	if h.m == nil {
		h.m = make(map[lockHolder]heldKeys)
	}
	h.m[holder] = held
}

func (h *heldLockKeys) of(holder lockHolder) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.m[holder].keys)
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

// ofAnotherFile reports whether holder's number has locks on key through another
// file: one that was removed and the next of that name have the same key, and the
// filer knows the number only. The last of them to be closed gives the locks up.
// A claim without an open file may be from a handover, and nobody's.
func (h *heldLockKeys) ofAnotherFile(holder lockHolder, key string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for other, held := range h.m {
		if other.inode != holder.inode && other.owner == holder.owner && other.flock == holder.flock && held.fh != 0 && slices.Contains(held.keys, key) {
			return true
		}
	}
	return false
}

func (h *heldLockKeys) drop(holder lockHolder, key string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	held := h.m[holder]
	held.keys = slices.DeleteFunc(slices.Clone(held.keys), func(k string) bool { return k == key })
	if len(held.keys) > 0 {
		h.m[holder] = held
	} else {
		delete(h.m, holder)
	}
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
		for _, key := range held.keys {
			if path == "" || key == name || strings.HasPrefix(key, name) && key[len(name)] == '/' {
				keys = append(keys, keyOfHolder{holder, key})
			}
		}
	}
	return keys
}
