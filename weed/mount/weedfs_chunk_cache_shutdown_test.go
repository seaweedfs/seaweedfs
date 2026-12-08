package mount

import (
	"fmt"
	"runtime"
	"strings"
	"testing"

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
	cache := chunk_cache.NewTieredChunkCache(256, wfs.option.getUniqueCacheDirForRead(), 64, 1024*1024, floor)
	wfs.chunkCache = cache
	if givingBackStack(cache) == "" {
		t.Skip("the cache keeps no disk files here (no room above the floor), so it gives nothing back")
	}

	wfs.ClearCacheDir()
	if stack := givingBackStack(cache); stack != "" {
		t.Fatalf("ClearCacheDir left the chunk cache giving disk space back in the directory it removed:\n%s", headLines(stack, 20))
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
