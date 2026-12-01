package hostlimit

import (
	"context"
	"hash/fnv"
)

// fetchSlot is the fetch slot a key waits on when every slot is held: its
// hash, modulo the slot count.
func fetchSlot(key string, n int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(n))
}

// HoldFetch holds one of the host's fetch slots for one chunk transfer
// (seam: no cap yet).
func (l *Limiter) HoldFetch(ctx context.Context, key string) (func(), error) {
	return func() {}, ctx.Err()
}
