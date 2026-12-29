package chunk_cache

import (
	"testing"
	"time"
)

// Another process that is opening the same directory may be emptying files,
// which have no lock for a moment then.
func TestCacheWaitsForAnotherThatOpens(t *testing.T) {
	setBoot(t, "first")
	dir := t.TempDir()
	c := NewTieredChunkCache(0, dir, 256, 1<<20, nil)
	setChunks(c, 1, 5)
	c.Shutdown()

	setBoot(t, "second")
	unlock := lockDir(dir)
	opened := make(chan *TieredChunkCache)
	go func() { opened <- NewTieredChunkCache(0, dir, 256, 1<<20, nil) }()
	select {
	case c = <-opened:
		t.Error("opened while another cache was opening its files")
		unlock()
	case <-time.After(200 * time.Millisecond):
		unlock()
		c = <-opened
	}
	defer c.Shutdown()
	if got := chunksIn(t, c); got != "[]" {
		t.Errorf("found chunks %s of the earlier boot", got)
	}
	defer lockDir(dir)() // free again once the cache is open
}
