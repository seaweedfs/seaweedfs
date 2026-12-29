package chunk_cache

import (
	"fmt"
	"path"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

type OnDiskCacheLayer struct {
	diskCaches []*ChunkCacheVolume
	diskSpace  *diskSpaceGuard
	// skippedFile is whether a file did not open: it is not in diskCaches, but
	// may have chunks that another start finds.
	skippedFile bool

	// After a failed reset the layer rotates no file until resetRetryAt.
	// Guarded by the TieredChunkCache write lock, like diskCaches.
	resetRetryAt  time.Time
	resetWarnedAt time.Time
}

// resetRetryInterval is how long a layer waits after a file failed to reset
// before it resets a file again. A test may change it.
var resetRetryInterval = 10 * time.Second

func NewOnDiskCacheLayer(dir, namePrefix string, diskSize int64, segmentCount int, diskSpace *diskSpaceGuard) *OnDiskCacheLayer {

	c := &OnDiskCacheLayer{diskSpace: diskSpace}
	if diskSize <= 0 {
		// no room for this layer: it keeps no files and caches nothing
		diskSpace.removeFilesFrom(namePrefix, 0)
		return c
	}

	volumeCount, volumeSize := int(diskSize/(30000*1024*1024)), int64(30000*1024*1024)
	if volumeCount < segmentCount {
		volumeCount, volumeSize = segmentCount, diskSize/int64(segmentCount)
	}
	diskSpace.removeFilesFrom(namePrefix, volumeCount)

	for i := 0; i < volumeCount; i++ {
		fileName := path.Join(dir, fmt.Sprintf("%s_%d", namePrefix, i))
		diskCache, err := LoadOrCreateChunkCacheVolume(fileName, volumeSize)
		if err != nil {
			glog.Errorf("failed to add cache %s : %v", fileName, err)
			c.skippedFile = true
		} else {
			c.diskCaches = append(c.diskCaches, diskCache)
		}
	}

	// keep newest cache to the front
	slices.SortFunc(c.diskCaches, func(a, b *ChunkCacheVolume) int {
		return b.lastModTime.Compare(a.lastModTime)
	})
	return c
}

func (c *OnDiskCacheLayer) setChunk(needleId types.NeedleId, data []byte) {

	if len(c.diskCaches) == 0 {
		return
	}

	if front := c.diskCaches[0]; !front.isOpen() || front.fileSize+int64(len(data)) > front.sizeLimit {
		if !c.rotate() {
			return
		}
	}

	// A chunk always lands where the file already holds the blocks; past
	// them it takes new disk space, which must leave the disk's floor free.
	if !c.diskSpace.take(c.diskCaches[0].newSpaceFor(len(data))) {
		return
	}

	if err := c.diskCaches[0].WriteNeedle(needleId, data); err != nil {
		glog.V(0).Infof("cache write %v size %d: %v", needleId, len(data), err)
	}

}

// rotate readies the front file for new chunks: a front file a failed reset
// left closed opens again in place; otherwise the last file, emptied, moves
// to the front. It reports false when the reset fails, or when an earlier
// one failed less than resetRetryInterval ago.
func (c *OnDiskCacheLayer) rotate() bool {
	if time.Now().Before(c.resetRetryAt) {
		return false
	}
	if !c.diskCaches[0].isOpen() {
		return c.reset(0)
	}
	last := len(c.diskCaches) - 1
	if !c.reset(last) {
		return false
	}
	t := c.diskCaches[last]
	for i := last; i > 0; i-- {
		c.diskCaches[i] = c.diskCaches[i-1]
	}
	c.diskCaches[0] = t
	return true
}

// reset empties the layer's i-th file where it stands. A file that cannot be
// opened again, as on a full disk where its leveldb map cannot be created,
// stays in its place closed: reads skip it, the layer keeps its other files,
// and rotation, or giving back while it still holds disk space, opens it
// again once resetRetryAt has passed.
func (c *OnDiskCacheLayer) reset(i int) bool {
	t, err := c.diskCaches[i].Reset()
	if err != nil {
		now := time.Now()
		c.resetRetryAt = now.Add(resetRetryInterval)
		if now.Sub(c.resetWarnedAt) >= time.Minute {
			c.resetWarnedAt = now
			glog.Errorf("cache file %s failed to reset, left closed, retried in %v: %v", c.diskCaches[i].fileName, resetRetryInterval, err)
		}
		return false
	}
	c.diskCaches[i] = t
	return true
}

func (c *OnDiskCacheLayer) readChunkAt(buffer []byte, needleId types.NeedleId, offset uint64) (n int, err error) {

	for _, diskCache := range c.diskCaches {
		n, err = diskCache.readNeedleSliceAt(buffer, needleId, offset)
		if err == storage.ErrorNotFound {
			continue
		}
		if err != nil {
			glog.Warningf("failed to read cache file %s id %d: %v", diskCache.fileName, needleId, err)
			continue
		}
		if n > 0 {
			return
		}
	}

	return

}

// shutdown closes the layer's files and drops them, so a chunk set after it
// cannot open them again.
func (c *OnDiskCacheLayer) shutdown() {

	for _, diskCache := range c.diskCaches {
		diskCache.Shutdown()
	}
	c.diskCaches = nil

}
