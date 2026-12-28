package util

import (
	"math"
	"math/rand/v2"
	"sync/atomic"
)

// InodeRun hands out inode numbers counting up from a random start, so that
// processes need no agreement to keep theirs apart. The zero value is ready.
type InodeRun struct {
	last atomic.Uint64
}

// Next returns a number above 1, the root of a mount, that fits an int64.
func (r *InodeRun) Next() uint64 {
	if r.last.Load() == 0 {
		r.last.CompareAndSwap(0, 1+rand.Uint64N(math.MaxInt64))
	}
	for {
		if inode := NormalizeInode(r.last.Add(1)); inode > 1 {
			return inode
		}
	}
}
