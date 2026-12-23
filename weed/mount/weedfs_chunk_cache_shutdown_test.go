package mount

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
)

// TestClearCacheDirStopsTheChunkCache: ClearCacheDir removes the read cache
// directory, so by the time it returns the chunk cache must have stopped
// giving disk space back, which resets and reopens files in that directory.
func TestClearCacheDirStopsTheChunkCache(t *testing.T) {
	wfs, _ := newMetaSubscriberMount(t)
	floor, err := util.ParseMinFreeSpace("1")
	if err != nil {
		t.Fatal(err)
	}
	cache := chunk_cache.NewTieredChunkCache(256<<20, wfs.option.getUniqueCacheDirForRead(), 64, 1024*1024, floor)
	// Stop the cache before t.TempDir is removed, on every way out of the
	// test. A second Shutdown after ClearCacheDir does nothing.
	t.Cleanup(cache.Shutdown)
	wfs.chunkCache = cache
	// A cache with a floor gives disk space back exactly when its layers got
	// room, and then it keeps disk files. With no room above the floor, no
	// part of a file fits in it.
	if cache.GetMaxFilePartSizeInCache() == 0 {
		wfs.ClearCacheDir()
		t.Skip("no room above the floor on this disk, so the cache keeps no disk files and gives nothing back")
	}
	// The loop runs in a goroutine of its own, which may not have started yet.
	if !waitForGivingBack(cache, true) {
		t.Fatal("the cache keeps disk files, but its loop giving disk space back never started")
	}

	wfs.ClearCacheDir()
	if !waitForGivingBack(cache, false) {
		t.Fatalf("ClearCacheDir left the chunk cache giving disk space back in the directory it removed:\n%s", headLines(givingBackStack(cache), 20))
	}
}

// waitForGivingBack waits up to 5 s for cache's loop that gives disk space
// back to be running, or to be gone, and reports whether it got there.
func waitForGivingBack(cache *chunk_cache.TieredChunkCache, running bool) bool {
	deadline := time.Now().Add(5 * time.Second)
	for {
		if (givingBackStack(cache) != "") == running {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// givingBackStack returns the stack of cache's loop that gives disk space
// back, or "" when it does not run. The loop's receiver tells it from the
// loops of other caches.
func givingBackStack(cache *chunk_cache.TieredChunkCache) string {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	frame := fmt.Sprintf("chunk_cache.(*TieredChunkCache).giveBackSpaceEvery(%p", cache)
	for _, block := range strings.Split(string(buf[:n]), "\n\n") {
		if strings.Contains(block, frame) {
			return block
		}
	}
	return ""
}
