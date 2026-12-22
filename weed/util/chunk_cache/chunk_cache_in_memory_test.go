package chunk_cache

import (
	"fmt"
	"testing"
)

func TestChunkCacheInMemoryStaysWithinBytes(t *testing.T) {
	const budget = 64 << 10
	c := NewChunkCacheInMemory(budget)
	for i := 0; i < 4096; i++ {
		c.SetChunk(fmt.Sprintf("1,%x", i), make([]byte, 16))
		c.SetChunk(fmt.Sprintf("3,%x", i), nil)
	}
	if len(c.entries) > budget/memChunkOverhead {
		t.Fatalf("%d tiny and empty chunks held in a %d byte budget", len(c.entries), budget)
	}
	for i := 0; i < 64; i++ {
		c.SetChunk(fmt.Sprintf("2,%x", i), make([]byte, 8<<10))
		if c.size > budget {
			t.Fatalf("after %d large chunks the cache holds %d bytes, over %d", i+1, c.size, budget)
		}
	}
	checkAccounting(t, c)
}

func checkAccounting(t *testing.T, c *ChunkCacheInMemory) {
	t.Helper()
	var held int64
	for _, element := range c.entries {
		chunk := element.Value.(*memChunk)
		held += memChunkCost(chunk.fileId, chunk.data)
	}
	if held != c.size || c.order.Len() != len(c.entries) {
		t.Fatalf("accounting: size %d, held %d, list %d, map %d", c.size, held, c.order.Len(), len(c.entries))
	}
}

func TestChunkCacheInMemoryEvictsLeastRecentlyUsed(t *testing.T) {
	budget := 3 * memChunkCost("1,a", make([]byte, 1<<10))
	c := NewChunkCacheInMemory(budget)
	for _, id := range []string{"1,a", "1,b", "1,c"} {
		c.SetChunk(id, make([]byte, 1<<10))
	}
	c.GetChunk("1,a")
	c.SetChunk("1,d", make([]byte, 1<<10))
	if c.IsInCache("1,b", false) {
		t.Fatal("1,b was least recently used and should be evicted")
	}
	for _, id := range []string{"1,a", "1,c", "1,d"} {
		if !c.IsInCache(id, false) {
			t.Fatalf("%s evicted", id)
		}
	}
	c.SetChunk("1,a", make([]byte, 2<<10))
	if c.size > budget || !c.IsInCache("1,a", false) {
		t.Fatalf("replacing 1,a with a larger chunk: size %d, 1,a cached %v", c.size, c.IsInCache("1,a", false))
	}
	checkAccounting(t, c)
}

func TestChunkCacheInMemorySkipsChunkLargerThanBudget(t *testing.T) {
	c := NewChunkCacheInMemory(1 << 10)
	c.SetChunk("1,a", make([]byte, 512))
	c.SetChunk("1,b", make([]byte, 2<<10))
	if c.IsInCache("1,b", false) || !c.IsInCache("1,a", false) {
		t.Fatal("an oversized chunk must not be cached nor evict others")
	}
}
