package chunk_cache

import (
	"encoding/binary"
	"errors"
	"path/filepath"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var ErrorOutOfBounds = errors.New("attempt to read out of bounds")

const cacheHeaderSize = 8 // 4 bytes volumeId + 4 bytes cookie

// parseCacheHeader extracts volume ID and cookie from the 8-byte cache header
func parseCacheHeader(header []byte) (needle.VolumeId, types.Cookie) {
	volumeId := needle.VolumeId(binary.BigEndian.Uint32(header[0:4]))
	cookie := types.BytesToCookie(header[4:8])
	return volumeId, cookie
}

type ChunkCache interface {
	ReadChunkAt(data []byte, fileId string, offset uint64) (n int, err error)
	SetChunk(fileId string, data []byte)
	IsInCache(fileId string, lockNeeded bool) (answer bool)
	GetMaxFilePartSizeInCache() (answer uint64)
}

// a global cache for recently accessed file chunks
type TieredChunkCache struct {
	memCache   *ChunkCacheInMemory
	diskCaches []*OnDiskCacheLayer
	sync.RWMutex
	onDiskCacheSizeLimit0  uint64
	onDiskCacheSizeLimit1  uint64
	onDiskCacheSizeLimit2  uint64
	maxFilePartSizeInCache uint64
	// diskSpace keeps the disk layers above the disk's minimum free space;
	// nil when there is none to keep.
	diskSpace *diskSpaceGuard
	// Closing stopGivingBack ends the loop that gives disk space back, which
	// closes givingBackDone as it returns. Both are nil when no loop runs.
	stopGivingBack chan struct{}
	givingBackDone chan struct{}
	stopOnce       sync.Once
}

var _ ChunkCache = &TieredChunkCache{}

// diskLayerNames prefix the files of the three disk layers, smallest chunks first.
var diskLayerNames = [3]string{"c0_2", "c1_3", "c2_2"}

// giveBackInterval is how often a cache with a minimum free space looks
// whether the disk holding it went under it. A test may shorten it.
var giveBackInterval = 5 * time.Second

// NewTieredChunkCache keeps up to memoryBytes of chunks in memory and up to
// diskSizeInUnit*unitSize bytes of files in dir. A non-nil minFreeSpace also
// keeps that much of the disk holding dir free: the disk cache shrinks to fit
// above it, possibly to nothing, takes new disk space only while the space
// above it covers the write, and gives back its oldest chunks while the disk
// is under it.
func NewTieredChunkCache(memoryBytes int64, dir string, diskSizeInUnit int64, unitSize int64, minFreeSpace *util.MinFreeSpace) *TieredChunkCache {

	// Asked before the files open: another process that opens the same directory
	// notes the boot once those that it got are empty.
	earlierBoot := hasEarlierBoot(dir)
	c := &TieredChunkCache{
		memCache:  NewChunkCacheInMemory(memoryBytes),
		diskSpace: newDiskSpaceGuard(dir, minFreeSpace),
	}
	diskSizeInUnit = c.diskSpace.capacity(diskSizeInUnit*unitSize) / unitSize
	c.diskCaches = make([]*OnDiskCacheLayer, 3)
	c.onDiskCacheSizeLimit0 = uint64(unitSize)
	c.onDiskCacheSizeLimit1 = 4 * c.onDiskCacheSizeLimit0
	c.onDiskCacheSizeLimit2 = 2 * c.onDiskCacheSizeLimit1
	c.diskCaches[0] = NewOnDiskCacheLayer(dir, diskLayerNames[0], diskSizeInUnit*unitSize/8, 2, c.diskSpace)
	c.diskCaches[1] = NewOnDiskCacheLayer(dir, diskLayerNames[1], diskSizeInUnit*unitSize/4+diskSizeInUnit*unitSize/8, 3, c.diskSpace)
	c.diskCaches[2] = NewOnDiskCacheLayer(dir, diskLayerNames[2], diskSizeInUnit*unitSize/2, 2, c.diskSpace)
	c.maxFilePartSizeInCache = uint64(unitSize*diskSizeInUnit) / 4

	// The files are emptied after they opened, which locks them: those that
	// another process has open are not touched.
	if (!earlierBoot || c.emptyDiskFiles(dir)) && c.holdsDiskFiles() {
		noteBoot(dir)
	}
	if c.diskSpace != nil && c.holdsDiskFiles() {
		c.stopGivingBack = make(chan struct{})
		c.givingBackDone = make(chan struct{})
		go c.giveBackSpaceEvery(giveBackInterval)
	}

	return c
}

func (c *TieredChunkCache) holdsDiskFiles() bool {
	for _, layer := range c.diskCaches {
		if len(layer.diskCaches) > 0 {
			return true
		}
	}
	return false
}

func (c *TieredChunkCache) giveBackSpaceEvery(interval time.Duration) {
	defer close(c.givingBackDone)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.stopGivingBack:
			return
		case <-ticker.C:
			c.giveBackSpace()
		}
	}
}

// giveBackSpace empties the disk files holding the oldest chunks while the
// disk is under its floor: something else on the disk needs the space, and
// the cache gives way. It empties a whole file at a time, up to 30000 MiB
// whatever the shortfall, and looks at the disk again after each, so it
// stops once the disk is back at its floor. It also stops once it has given
// back the shortfall it first found, even if the disk does not show it yet,
// so caches sharing a disk give back about what is missing, not each the
// whole of it.
func (c *TieredChunkCache) giveBackSpace() {
	missing, err := c.diskSpace.shortfall()
	if err != nil || missing == 0 {
		return
	}
	short := missing
	for given := uint64(0); short > 0 && given < missing; {
		select {
		case <-c.stopGivingBack:
			return
		default:
		}
		freed, ok := c.emptyOldestFile(short)
		if !ok {
			return
		}
		given += freed
		if short, err = c.diskSpace.shortfall(); err != nil {
			return
		}
	}
}

// emptyOldestFile empties the disk file holding the oldest chunks and reports
// how much disk space that gave back, or false when no file holds any or
// Shutdown has begun. The cache's lock is held for that one file, so readers
// wait one file at a time.
// A file that fails to reset stays in its place, closed. It gave its space
// back if its data was truncated before the failure, and nothing if the
// truncation itself failed: then it still holds the space, and is tried again
// once its layer's retry is due.
func (c *TieredChunkCache) emptyOldestFile(short uint64) (given uint64, ok bool) {
	c.Lock()
	defer c.Unlock()
	// Shutdown may have begun while this waited for the lock.
	select {
	case <-c.stopGivingBack:
		return 0, false
	default:
	}
	layer, i := c.oldestHeldFile()
	if layer == nil {
		return 0, false
	}
	v := layer.diskCaches[i]
	name, held := filepath.Base(v.fileName), uint64(v.reserved)
	if !layer.reset(i) {
		// doReset zeroed v.reserved if it truncated the data before failing
		return held - uint64(v.reserved), true
	}
	glog.Warningf("chunk cache %s: emptied %s, giving back %s, as the disk is %s under the %s kept free",
		c.diskSpace.dir, name, util.BytesToHumanReadable(held), util.BytesToHumanReadable(short), c.diskSpace.minFreeSpace.String())
	return held, true
}

// oldestHeldFile finds, among the disk files that hold disk space, the one
// whose newest chunk is the oldest. Its chunks are all older than those of
// any other file. A file a failed reset left closed while it still holds
// space counts only once its layer's retry is due, so a failure is not
// retried at once.
func (c *TieredChunkCache) oldestHeldFile() (layer *OnDiskCacheLayer, index int) {
	now := time.Now()
	for _, l := range c.diskCaches {
		retryDue := !now.Before(l.resetRetryAt)
		for i, v := range l.diskCaches {
			if v.reserved <= 0 || (!v.isOpen() && !retryDue) {
				continue
			}
			if layer == nil || v.lastModTime.Before(layer.diskCaches[index].lastModTime) {
				layer, index = l, i
			}
		}
	}
	return layer, index
}

func (c *TieredChunkCache) GetMaxFilePartSizeInCache() (answer uint64) {
	if c == nil {
		return 0
	}
	return c.maxFilePartSizeInCache
}

func (c *TieredChunkCache) IsInCache(fileId string, lockNeeded bool) (answer bool) {
	if c == nil {
		return false
	}

	if lockNeeded {
		c.RLock()
		defer c.RUnlock()
	}

	if c.memCache.IsInCache(fileId, false) {
		glog.V(4).Infof("fileId %s is in memcache", fileId)
		return true
	}

	fid, err := needle.ParseFileIdFromString(fileId)
	if err != nil {
		glog.V(4).Infof("failed to parse file id %s", fileId)
		return false
	}

	// Check disk cache with volume ID and cookie validation
	for i, diskCacheLayer := range c.diskCaches {
		for k, v := range diskCacheLayer.diskCaches {
			if !v.isOpen() {
				continue
			}
			if nv, ok := v.nm.Get(fid.Key); ok {
				// Read cache header to check volume ID and cookie
				headerBytes := make([]byte, cacheHeaderSize)
				if readN, readErr := v.DataBackend.ReadAt(headerBytes, nv.Offset.ToActualOffset()); readErr == nil && readN == cacheHeaderSize {
					// Parse volume ID and cookie from header
					storedVolumeId, storedCookie := parseCacheHeader(headerBytes)

					if storedVolumeId == fid.VolumeId && storedCookie == fid.Cookie {
						glog.V(4).Infof("fileId %s is in diskCaches[%d].volume[%d]", fileId, i, k)
						return true
					}
					glog.V(4).Infof("fileId %s header mismatch in diskCaches[%d].volume[%d]: stored volume %d cookie %x, expected volume %d cookie %x",
						fileId, i, k, storedVolumeId, storedCookie, fid.VolumeId, fid.Cookie)
				}
			}
		}
	}
	return false
}

func (c *TieredChunkCache) ReadChunkAt(data []byte, fileId string, offset uint64) (n int, err error) {
	if c == nil {
		return 0, nil
	}

	c.RLock()
	defer c.RUnlock()

	minSize := offset + uint64(len(data))
	if minSize <= c.onDiskCacheSizeLimit0 {
		n, err = c.memCache.readChunkAt(data, fileId, offset)
		if err != nil {
			glog.Errorf("failed to read from memcache: %s", err)
		}
		if n == int(len(data)) {
			return n, nil
		}
	}

	fid, err := needle.ParseFileIdFromString(fileId)
	if err != nil {
		glog.Errorf("failed to parse file id %s", fileId)
		return 0, nil
	}

	// Try disk caches with volume ID and cookie validation
	if minSize <= c.onDiskCacheSizeLimit0 {
		n, err = c.readChunkAtWithHeaderValidation(data, fid, offset, 0)
		if n == int(len(data)) {
			return
		}
	}
	if minSize <= c.onDiskCacheSizeLimit1 {
		n, err = c.readChunkAtWithHeaderValidation(data, fid, offset, 1)
		if n == int(len(data)) {
			return
		}
	}
	{
		n, err = c.readChunkAtWithHeaderValidation(data, fid, offset, 2)
		if n == int(len(data)) {
			return
		}
	}

	return 0, nil

}

func (c *TieredChunkCache) SetChunk(fileId string, data []byte) {
	if c == nil {
		return
	}
	c.Lock()
	defer c.Unlock()

	glog.V(4).Infof("SetChunk %s size %d\n", fileId, len(data))
	if c.IsInCache(fileId, false) {
		glog.V(4).Infof("fileId %s is already in cache", fileId)
		return
	}

	c.doSetChunk(fileId, data)
}

func (c *TieredChunkCache) doSetChunk(fileId string, data []byte) {
	// Disk cache format: [4-byte volumeId][4-byte cookie][chunk data]
	// Memory cache format: full fileId as key -> raw data (unchanged)

	// Memory cache unchanged - uses full fileId
	if len(data) <= int(c.onDiskCacheSizeLimit0) {
		c.memCache.SetChunk(fileId, data)
	}

	fid, err := needle.ParseFileIdFromString(fileId)
	if err != nil {
		glog.Errorf("failed to parse file id %s", fileId)
		return
	}

	// Prepend volume ID and cookie to data for disk cache
	// Format: [4-byte volumeId][4-byte cookie][chunk data]
	headerBytes := make([]byte, cacheHeaderSize)
	// Store volume ID in first 4 bytes using big-endian
	binary.BigEndian.PutUint32(headerBytes[0:4], uint32(fid.VolumeId))
	// Store cookie in next 4 bytes
	types.CookieToBytes(headerBytes[4:8], fid.Cookie)
	dataWithHeader := append(headerBytes, data...)

	// Store with volume ID and cookie header in disk cache
	if len(data) <= int(c.onDiskCacheSizeLimit0) {
		c.diskCaches[0].setChunk(fid.Key, dataWithHeader)
	} else if len(data) <= int(c.onDiskCacheSizeLimit1) {
		c.diskCaches[1].setChunk(fid.Key, dataWithHeader)
	} else {
		c.diskCaches[2].setChunk(fid.Key, dataWithHeader)
	}

}

func (c *TieredChunkCache) Shutdown() {
	if c == nil {
		return
	}
	if c.stopGivingBack != nil {
		c.stopOnce.Do(func() { close(c.stopGivingBack) })
		<-c.givingBackDone
	}
	c.Lock()
	defer c.Unlock()
	for _, diskCache := range c.diskCaches {
		diskCache.shutdown()
	}
}

// readChunkAtWithHeaderValidation reads from disk cache with volume ID and cookie validation
func (c *TieredChunkCache) readChunkAtWithHeaderValidation(data []byte, fid *needle.FileId, offset uint64, cacheLevel int) (n int, err error) {
	// Step 1: Read and validate header (volume ID + cookie)
	headerBuffer := make([]byte, cacheHeaderSize)
	headerRead, err := c.diskCaches[cacheLevel].readChunkAt(headerBuffer, fid.Key, 0)

	if err != nil {
		glog.V(4).Infof("failed to read header for %s from cache level %d: %v",
			fid.String(), cacheLevel, err)
		return 0, err
	}

	if headerRead < cacheHeaderSize {
		glog.V(4).Infof("insufficient data for header validation for %s from cache level %d: read %d bytes",
			fid.String(), cacheLevel, headerRead)
		return 0, nil // Not enough data for header - likely old format, treat as cache miss
	}

	// Parse volume ID and cookie from header
	storedVolumeId, storedCookie := parseCacheHeader(headerBuffer)

	// Validate both volume ID and cookie
	if storedVolumeId != fid.VolumeId || storedCookie != fid.Cookie {
		glog.V(4).Infof("header mismatch for %s in cache level %d: stored volume %d cookie %x, expected volume %d cookie %x (possible old format)",
			fid.String(), cacheLevel, storedVolumeId, storedCookie, fid.VolumeId, fid.Cookie)
		return 0, nil // Treat as cache miss - could be old format or actual mismatch
	}

	// Step 2: Read actual data from the offset position (after header)
	// The disk cache has format: [4-byte volumeId][4-byte cookie][actual chunk data]
	// We want to read from position: cacheHeaderSize + offset
	dataOffset := cacheHeaderSize + offset
	n, err = c.diskCaches[cacheLevel].readChunkAt(data, fid.Key, dataOffset)

	if err != nil {
		glog.V(4).Infof("failed to read data at offset %d for %s from cache level %d: %v",
			offset, fid.String(), cacheLevel, err)
		return 0, err
	}

	return n, nil
}

func min(x, y int) int {
	if x < y {
		return x
	}
	return y
}
