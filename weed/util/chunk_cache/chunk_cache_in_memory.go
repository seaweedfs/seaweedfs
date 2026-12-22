package chunk_cache

import (
	"container/list"
	"sync"
)

var (
	_ ChunkCache = &ChunkCacheInMemory{}
)

// ChunkCacheInMemory keeps recently accessed file chunks up to a byte budget,
// evicting the least recently used.
type ChunkCacheInMemory struct {
	mu       sync.Mutex
	maxBytes int64
	size     int64
	order    *list.List
	entries  map[string]*list.Element
}

type memChunk struct {
	fileId string
	data   []byte
}

func NewChunkCacheInMemory(maxBytes int64) *ChunkCacheInMemory {
	return &ChunkCacheInMemory{
		maxBytes: maxBytes,
		order:    list.New(),
		entries:  make(map[string]*list.Element),
	}
}

func (c *ChunkCacheInMemory) ReadChunkAt(data []byte, fileId string, offset uint64) (n int, err error) {
	return c.readChunkAt(data, fileId, offset)
}

func (c *ChunkCacheInMemory) IsInCache(fileId string, lockNeeded bool) (answer bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, found := c.entries[fileId]
	return found
}

func (c *ChunkCacheInMemory) GetMaxFilePartSizeInCache() (answer uint64) {
	return 8 * 1024 * 1024
}

func (c *ChunkCacheInMemory) GetChunk(fileId string) []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	element, found := c.entries[fileId]
	if !found {
		return nil
	}
	c.order.MoveToFront(element)
	return element.Value.(*memChunk).data
}

func (c *ChunkCacheInMemory) readChunkAt(buffer []byte, fileId string, offset uint64) (int, error) {
	data := c.GetChunk(fileId)
	if data == nil {
		return 0, nil
	}
	wanted := min(len(buffer), len(data)-int(offset))
	if wanted < 0 {
		return 0, ErrorOutOfBounds
	}
	n := copy(buffer, data[offset:int(offset)+wanted])
	return n, nil
}

func (c *ChunkCacheInMemory) SetChunk(fileId string, data []byte) {
	if memChunkCost(fileId, data) > c.maxBytes {
		return
	}
	localCopy := make([]byte, len(data))
	copy(localCopy, data)

	c.mu.Lock()
	defer c.mu.Unlock()
	if element, found := c.entries[fileId]; found {
		chunk := element.Value.(*memChunk)
		c.size += int64(len(localCopy)) - int64(len(chunk.data))
		chunk.data = localCopy
		c.order.MoveToFront(element)
	} else {
		c.entries[fileId] = c.order.PushFront(&memChunk{fileId: fileId, data: localCopy})
		c.size += memChunkCost(fileId, localCopy)
	}
	for c.size > c.maxBytes {
		oldest := c.order.Back()
		chunk := oldest.Value.(*memChunk)
		c.order.Remove(oldest)
		delete(c.entries, chunk.fileId)
		c.size -= memChunkCost(chunk.fileId, chunk.data)
	}
}

// memChunkOverhead approximates an entry's list element, map slot and memChunk.
const memChunkOverhead = 128

// memChunkCost charges an entry for its key and bookkeeping as well as its
// data, so many tiny or empty chunks cannot outgrow the budget.
func memChunkCost(fileId string, data []byte) int64 {
	return int64(len(fileId)+len(data)) + memChunkOverhead
}
