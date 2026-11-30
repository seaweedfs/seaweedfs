package mem

import (
	"sync"
)

var pools []*sync.Pool

const (
	min_size = 1024
)

func bitCount(size int) (count int) {
	for ; size > min_size; count++ {
		size = (size + 1) >> 1
	}
	return
}

func init() {
	// 1KB ~ 256MB
	pools = make([]*sync.Pool, bitCount(1024*1024*256))
	for i := 0; i < len(pools); i++ {
		slotSize := 1024 << i
		pools[i] = &sync.Pool{
			New: func() interface{} {
				buffer := make([]byte, slotSize)
				return &buffer
			},
		}
	}
}

func getSlotPool(size int) (*sync.Pool, bool) {
	index := bitCount(size)
	if index >= len(pools) {
		return nil, false
	}
	return pools[index], true
}

func AllocationSize(size int) int {
	if _, found := getSlotPool(size); found {
		return min_size << bitCount(size)
	}
	return size
}

// SlotPool serves the slots through gRPC's mem.BufferPool interface. Buffers are not zeroed.
type SlotPool struct{}

func (SlotPool) Get(size int) *[]byte {
	if pool, found := getSlotPool(size); found {
		buf := pool.Get().(*[]byte)
		*buf = (*buf)[:size]
		return buf
	}
	buf := make([]byte, size)
	return &buf
}

func (SlotPool) Put(buf *[]byte) {
	if pool, found := getSlotPool(cap(*buf)); found && cap(*buf) == AllocationSize(cap(*buf)) {
		pool.Put(buf)
	}
}

func Allocate(size int) []byte {
	return *SlotPool{}.Get(size)
}

func Free(buf []byte) {
	SlotPool{}.Put(&buf)
}
