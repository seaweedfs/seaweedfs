package filer

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/util/mem"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// pinIdleTime is how long a stream can go without a read before the chunk it is
// positioned in may make room for another one.
const pinIdleTime = 10 * time.Second

type CacheInvalidator interface {
	InvalidateCache(fileId string)
}

type fetchChunkDataFnType func(ctx context.Context, buffer []byte, urlStrings []string, cipherKey []byte, isGzipped bool, isFullChunk bool, offset int64, fileId string, refreshUrls util_http.RefreshUrlsFunc) (n int, err error)

type ReaderCache struct {
	chunkCache       chunk_cache.ChunkCache
	lookupFileIdFn   wdclient.LookupFileIdFunctionType
	cacheInvalidator CacheInvalidator
	fetchChunkDataFn fetchChunkDataFnType
	sync.RWMutex
	downloaders map[string]*SingleChunkCacher
	limit       int
	budget      *ReaderCacheBudget
	// completions orders finished downloads for eviction: wall clock time ties
	// within its resolution and can step back.
	completions atomic.Int64
	created     time.Time // lastRead counts from here, on the monotonic clock
}

type SingleChunkCacher struct {
	completed int64 // position among the parent's finished downloads, 0 while running
	lastRead  int64 // when the last read ended, in nanoseconds since parent.created
	readers   int32
	consumed  int32
	pins      int32 // streams currently positioned inside this chunk
	left      int32 // set once the last pinning stream moved on
	sync.Mutex
	parent         *ReaderCache
	chunkFileId    string
	data           []byte
	err            error
	cipherKey      []byte
	isGzipped      bool
	chunkSize      int
	shouldCache    bool
	wg             sync.WaitGroup
	cacheStartedCh chan struct{}
	done           chan struct{} // signals when download is complete
	// ctx is cancelled once no reader can use the download, or when it ends
	ctx    context.Context
	cancel context.CancelFunc
}

func NewReaderCache(limit int, chunkCache chunk_cache.ChunkCache, lookupFileIdFn wdclient.LookupFileIdFunctionType, cacheInvalidator CacheInvalidator, budgets ...*ReaderCacheBudget) *ReaderCache {
	var budget *ReaderCacheBudget
	if len(budgets) > 0 {
		budget = budgets[0]
	}
	return &ReaderCache{
		limit:            limit,
		budget:           budget,
		chunkCache:       chunkCache,
		lookupFileIdFn:   lookupFileIdFn,
		cacheInvalidator: cacheInvalidator,
		fetchChunkDataFn: util_http.RetriedFetchChunkData,
		downloaders:      make(map[string]*SingleChunkCacher),
		created:          time.Now(),
	}
}

// MaybeCache prefetches up to 'count' chunks ahead in parallel.
// This improves read throughput for sequential reads by keeping the
// network pipeline full with parallel chunk fetches.
func (rc *ReaderCache) MaybeCache(chunkViews *Interval[*ChunkView], count int) {
	if rc.lookupFileIdFn == nil {
		return
	}
	if count <= 0 {
		count = 1
	}

	var started []*SingleChunkCacher
	defer func() {
		for _, cacher := range started {
			<-cacher.cacheStartedCh
		}
	}()

	rc.Lock()
	defer rc.Unlock()

	if len(rc.downloaders) >= rc.limit {
		return
	}

	// The window is the next count chunks, whether or not a download for them
	// is already running: counting only newly started downloads would push the
	// window count chunks further on every call.
	for x, i := chunkViews, 0; x != nil && i < count; x, i = x.Next, i+1 {
		chunkView := x.Value
		if _, found := rc.downloaders[chunkView.FileId]; found {
			continue
		}
		if rc.chunkCache.IsInCache(chunkView.FileId, true) {
			glog.V(4).Infof("%s is in cache", chunkView.FileId)
			continue
		}

		if len(rc.downloaders) >= rc.limit {
			// abort when slots are filled
			return
		}
		if !rc.budget.canFit(chunkView.ChunkSize) || (chunkView.CanRangeFetch() && !chunkView.IsFullChunk()) {
			// a chunk that cannot fit the budget is only ever range-fetched,
			// and so is a view clipped to part of the chunk, so prefetching
			// it whole would download bytes nobody needs; a ciphered or
			// compressed partial view needs the whole blob anyway and is
			// worth prefetching
			continue
		}

		// glog.V(4).Infof("prefetch %s offset %d", chunkView.FileId, chunkView.ViewOffset)
		// cache this chunk if not yet
		shouldCache := (uint64(chunkView.ViewOffset) + chunkView.ChunkSize) <= rc.chunkCache.GetMaxFilePartSizeInCache()
		cacher := newSingleChunkCacher(rc, chunkView.FileId, chunkView.CipherKey, chunkView.IsGzipped, int(chunkView.ChunkSize), shouldCache)
		cacher.wg.Add(1) // the fetch, so destroy() waits even before the goroutine runs
		rc.downloaders[chunkView.FileId] = cacher
		go cacher.startCaching()
		started = append(started, cacher)
	}

	return
}

// fetchChunkRange downloads only [offset, offset+len(buffer)) of a chunk,
// for views clipped to part of their chunk, for random-mode reads and for
// reads that find every slot in use. It goes through fetchChunkDataFn so tests
// observe range fetches the same way they observe whole-chunk downloads.
func (rc *ReaderCache) fetchChunkRange(ctx context.Context, buffer []byte, chunkView *ChunkView, offset int64) (int, error) {
	urlStrings, err := rc.lookupFileIdFn(ctx, chunkView.FileId)
	if err != nil {
		if ctx.Err() == context.Canceled {
			glog.V(3).InfofCtx(ctx, "operation LookupFileId %s failed, err: %v", chunkView.FileId, err)
		} else {
			glog.ErrorfCtx(ctx, "operation LookupFileId %s failed, err: %v", chunkView.FileId, err)
		}
		return 0, err
	}
	if rc.budget != nil {
		// the buffers of hedged requests count against the budget too
		ctx = util_http.WithScratchBudget(ctx, rc.budget)
	}
	refresh := refreshUrls(ctx, rc.cacheInvalidator, rc.lookupFileIdFn, chunkView.FileId)
	if lookup := refresh; lookup != nil {
		// the fallback below must not read again from the locations this read ended on
		refresh = func() []string {
			fresh := lookup()
			if len(fresh) > 0 {
				urlStrings = fresh
			}
			return fresh
		}
	}
	n, err := rc.fetchChunkDataFn(ctx, buffer, urlStrings, chunkView.CipherKey, chunkView.IsGzipped, false, offset, chunkView.FileId, refresh)
	if err != nil {
		err = retryFetchWithFreshLocations(ctx, rc.cacheInvalidator, rc.lookupFileIdFn, chunkView.FileId, urlStrings, err, func(newUrls []string) (fetchErr error) {
			n, fetchErr = rc.fetchChunkDataFn(ctx, buffer, newUrls, chunkView.CipherKey, chunkView.IsGzipped, false, offset, chunkView.FileId, nil)
			return fetchErr
		})
	}
	return n, err
}

// chunkStream is one sequential reader's position in a shared ReaderCache.
// The chunk it is reading stays pinned until the stream reads it to the end or
// moves elsewhere, so another stream finishing or leaving the same chunk does
// not drop the buffer from under it. One read at a time moves a stream.
type chunkStream struct {
	cacher *SingleChunkCacher
}

func (rc *ReaderCache) ReadChunkAt(ctx context.Context, buffer []byte, fileId string, cipherKey []byte, isGzipped bool, offset int64, chunkSize int, shouldCache bool) (int, error) {
	return rc.readChunkAt(ctx, nil, buffer, fileId, cipherKey, isGzipped, offset, chunkSize, shouldCache)
}

func (rc *ReaderCache) readChunkAt(ctx context.Context, stream *chunkStream, buffer []byte, fileId string, cipherKey []byte, isGzipped bool, offset int64, chunkSize int, shouldCache bool) (int, error) {
	// A stream reading another chunk has left its own. It is unpinned before
	// this read makes room, or its pin would count against another stream's chunk.
	rc.unpin(stream.leave(fileId))
retry:
	rc.RLock()
	if cacher, found := rc.downloaders[fileId]; found {
		if cacher.hasCompletedError() {
			rc.RUnlock()
			rc.remove(cacher)
			goto retry
		}
		// Count this read on the cacher before releasing the map lock, so a
		// concurrent destroy() (error eviction here, LRU, or UnCache) cannot
		// start wg.Wait() on a zero counter while this read is about to register.
		cacher.wg.Add(1)
		atomic.AddInt32(&cacher.readers, 1)
		previous := stream.pin(cacher)
		rc.RUnlock()
		n, err := rc.readFromCacher(ctx, stream, cacher, previous, buffer, offset, chunkSize)
		if n > 0 || err != nil {
			return n, err
		}
		// If n=0 and err=nil, the cacher couldn't provide data for this offset.
		// Fall through to try chunkCache.
	} else {
		rc.RUnlock()
	}

	// shouldCache only admits new downloads: a chunk past the cutoff can still
	// be cached (uploads on peer-sharing and read-auth mounts cache every chunk).
	if n, err := rc.chunkCache.ReadChunkAt(buffer, fileId, uint64(offset)); n > 0 {
		// Served from the chunk cache: the stream has left its pinned chunk.
		rc.unpin(stream.detach())
		return n, err
	}

	rc.Lock()
	// A downloader may have registered between the read lock and this one.
	if cacher, found := rc.downloaders[fileId]; found {
		if cacher.hasCompletedError() {
			delete(rc.downloaders, fileId)
			rc.Unlock()
			cacher.destroy()
			goto retry
		}
		cacher.wg.Add(1)
		atomic.AddInt32(&cacher.readers, 1)
		previous := stream.pin(cacher)
		rc.Unlock()
		n, err := rc.readFromCacher(ctx, stream, cacher, previous, buffer, offset, chunkSize)
		return n, err
	}

	// clean up old downloaders; prefer one no stream is positioned in. While
	// pinned ones don't fill the limit on their own, a download still running
	// holds the rest of the slots and is evicted once it finishes; going over
	// the limit until then keeps a stream's buffer. Once they do, this read does
	// without a slot: a stream that lost its chunk would download it whole again
	// for its next slice, and evict another stream's chunk for that. The one read
	// the longest ago still makes room
	// - if its stream can go on from the chunk cache;
	// - if its stream is idle, so abandoned pins cannot hold the slots, but only
	//   for a read at the start of a chunk: slow streams look idle between their
	//   reads, and would take each other's chunks slice by slice.
	// Any part of a ciphered or compressed chunk costs a full read, so a read of
	// one evicts the oldest pinned one instead.
	if len(rc.downloaders) >= rc.limit {
		chunkView := &ChunkView{FileId: fileId, CipherKey: cipherKey, IsGzipped: isGzipped}
		canRangeFetch := chunkView.CanRangeFetch()
		oldestFid, oldest := "", int64(0)
		pinnedFid, pinnedOldest, pinned := "", int64(0), 0
		for fid, downloader := range rc.downloaders {
			isPinned := atomic.LoadInt32(&downloader.pins) > 0
			if isPinned {
				pinned++
			}
			completed := atomic.LoadInt64(&downloader.completed)
			if completed == 0 {
				continue
			}
			if !isPinned {
				if oldestFid == "" || completed < oldest {
					oldestFid, oldest = fid, completed
				}
				continue
			}
			age := completed
			if canRangeFetch {
				if atomic.LoadInt32(&downloader.readers) > 0 {
					continue
				}
				age = atomic.LoadInt64(&downloader.lastRead)
			}
			if pinnedFid == "" || age < pinnedOldest {
				pinnedFid, pinnedOldest = fid, age
			}
		}
		if oldestFid == "" && pinned >= rc.limit {
			if canRangeFetch {
				isIdle := time.Since(rc.created)-time.Duration(pinnedOldest) >= pinIdleTime
				if pinnedFid == "" || !(isIdle && offset == 0 || rc.chunkCache.IsInCache(pinnedFid, true)) {
					rc.Unlock()
					return rc.fetchChunkRange(ctx, buffer, chunkView, offset)
				}
			}
			oldestFid = pinnedFid
		}
		if oldestFid != "" {
			oldDownloader := rc.downloaders[oldestFid]
			delete(rc.downloaders, oldestFid)
			rc.Unlock()
			oldDownloader.destroy()
			goto retry
		}
	}

	// glog.V(4).Infof("cache1 %s", fileId)

	cacher := newSingleChunkCacher(rc, fileId, cipherKey, isGzipped, chunkSize, shouldCache)
	cacher.wg.Add(2) // the fetch plus this read, so destroy() waits even before the goroutine runs
	atomic.AddInt32(&cacher.readers, 1)
	rc.downloaders[fileId] = cacher
	previous := stream.pin(cacher)
	rc.Unlock()
	go cacher.startCaching()
	<-cacher.cacheStartedCh
	n, err := rc.readFromCacher(ctx, stream, cacher, previous, buffer, offset, chunkSize)
	return n, err
}

// readFromCacher serves the read and releases the pin if the stream finished
// the chunk. The caller must have registered the read (wg + readers) and
// pinned the stream under the map lock; previous is the chunk the stream left
// when it pinned.
func (rc *ReaderCache) readFromCacher(ctx context.Context, stream *chunkStream, cacher *SingleChunkCacher, previous *SingleChunkCacher, buffer []byte, offset int64, chunkSize int) (n int, err error) {
	rc.unpin(previous)
	n, err = cacher.readChunkAt(ctx, buffer, offset)
	rc.releaseIfFinished(stream, offset, n, err, chunkSize)
	return
}

// pin makes cacher the stream's current chunk and returns the chunk it was
// pinned to before, which the caller unpins.
func (stream *chunkStream) pin(cacher *SingleChunkCacher) (previous *SingleChunkCacher) {
	if stream == nil || stream.cacher == cacher {
		return nil
	}
	if atomic.AddInt32(&cacher.pins, 1) == 1 {
		cacher.parent.budget.pinsChanged(cacher)
	}
	previous = stream.cacher
	stream.cacher = cacher
	return previous
}

// leave detaches the stream from its chunk if that isn't fileId and returns
// the chunk for the caller to unpin.
func (stream *chunkStream) leave(fileId string) (previous *SingleChunkCacher) {
	if stream == nil || stream.cacher == nil || stream.cacher.chunkFileId == fileId {
		return nil
	}
	return stream.detach()
}

// detach unpins the stream from its chunk and returns that chunk for the
// caller to unpin.
func (stream *chunkStream) detach() (previous *SingleChunkCacher) {
	if stream == nil {
		return nil
	}
	previous = stream.cacher
	stream.cacher = nil
	return previous
}

// releaseIfFinished unpins the stream's chunk once the stream has read it to
// the end, since the stream will not come back to it.
func (rc *ReaderCache) releaseIfFinished(stream *chunkStream, offset int64, n int, err error, chunkSize int) {
	if stream == nil || err != nil || offset+int64(n) < int64(chunkSize) {
		return
	}
	rc.unpin(stream.detach())
}

// hold registers a read on the download a stream is positioned in, as
// readChunkAt does, if it is still in the map, so it outlives the stream
// leaving it. The caller must read it once with its readChunkAt, which
// releases the read.
func (rc *ReaderCache) hold(downloader *SingleChunkCacher) bool {
	rc.RLock()
	defer rc.RUnlock()
	if rc.downloaders[downloader.chunkFileId] != downloader || downloader.hasCompletedError() {
		return false
	}
	downloader.wg.Add(1)
	atomic.AddInt32(&downloader.readers, 1)
	return true
}

// releaseStream unpins whatever chunk the stream is positioned in.
func (rc *ReaderCache) releaseStream(stream *chunkStream) {
	rc.unpin(stream.detach())
}

// unpin drops one stream's pin. Once no stream is positioned in the chunk it
// is dropped like UnCache would, as soon as no read is in progress either:
// here if none is, otherwise by the last read's removeConsumed.
func (rc *ReaderCache) unpin(downloader *SingleChunkCacher) {
	if downloader == nil {
		return
	}
	if atomic.AddInt32(&downloader.pins, -1) == 0 {
		atomic.StoreInt32(&downloader.left, 1)
		rc.budget.pinsChanged(downloader)
	}
	rc.removeConsumed(downloader)
}

func (rc *ReaderCache) UnCache(fileId string) {
	rc.Lock()
	downloader := rc.downloaders[fileId]
	delete(rc.downloaders, fileId)
	rc.Unlock()
	if downloader != nil {
		downloader.destroy()
	}
}

func (rc *ReaderCache) remove(downloader *SingleChunkCacher) {
	rc.Lock()
	removed := rc.downloaders[downloader.chunkFileId] == downloader
	if removed {
		delete(rc.downloaders, downloader.chunkFileId)
	}
	rc.Unlock()
	if removed {
		downloader.destroy()
	}
}

// evictForBudget destroys a finished chunk the budget picked to make room.
// Unless force is set it keeps a chunk a stream is positioned in: the budget
// picks its victim under the budget lock, so the pin check and the map removal
// must happen together under the ReaderCache lock.
//
// A chunk no longer in the map was taken out by a removal that has not
// destroyed it yet, such as ReaderCache.destroy(), which destroys a closed
// file's chunks one at a time and can be waiting for a download that needs
// this very budget. Such a chunk is destroyed here rather than skipped:
// skipping it would leave both waiting forever. destroy() is safe to run twice.
func (rc *ReaderCache) evictForBudget(downloader *SingleChunkCacher, force bool) (evicted bool) {
	rc.Lock()
	inMap := rc.downloaders[downloader.chunkFileId] == downloader
	if inMap && !force && atomic.LoadInt32(&downloader.pins) != 0 {
		rc.Unlock()
		return false
	}
	if inMap {
		delete(rc.downloaders, downloader.chunkFileId)
	}
	rc.Unlock()
	downloader.destroy()
	return true
}

// consumable reports whether the cacher could be dropped: its buffer was
// fully read or every stream positioned in it has left, and no reader is
// attached or pinned. All fields are atomics, so callers can skip the
// ReaderCache lock whenever removal is impossible.
func (s *SingleChunkCacher) consumable() bool {
	return atomic.LoadInt32(&s.readers) == 0 &&
		atomic.LoadInt32(&s.pins) == 0 &&
		(atomic.LoadInt32(&s.consumed) != 0 || atomic.LoadInt32(&s.left) != 0)
}

// removeConsumed drops a cacher once its buffer was fully read, or the
// streams positioned in it have left, and no readers remain attached or
// pinned. The checks run under the ReaderCache lock so a reader attaching
// at the same time either wins (the cacher stays and that reader's detach
// retries the removal) or misses the map and refetches.
func (rc *ReaderCache) removeConsumed(downloader *SingleChunkCacher) {
	if !downloader.consumable() {
		return
	}
	rc.Lock()
	removed := rc.removeConsumedLocked(downloader)
	rc.Unlock()
	if removed {
		downloader.destroyWhenDone()
	}
}

// destroyWhenDone destroys a cacher dropped as consumed: at once when its
// download has ended, otherwise once the download, cancelled when the cacher
// was dropped, gives up. A read dropping the chunk its stream left must not
// wait for that download while it holds its new chunk: the download can be in
// a budget eviction of the new chunk, waiting for that very read to finish.
func (s *SingleChunkCacher) destroyWhenDone() {
	select {
	case <-s.done:
		s.destroy()
	default:
		go s.destroy()
	}
}

// removeConsumedLocked also cancels a running download, as no reader can attach to it any more,
// including one destroy already dropped from the map.
func (rc *ReaderCache) removeConsumedLocked(downloader *SingleChunkCacher) (removed bool) {
	if !downloader.consumable() {
		return false
	}
	downloader.cancel()
	if rc.downloaders[downloader.chunkFileId] != downloader {
		return false
	}
	delete(rc.downloaders, downloader.chunkFileId)
	return true
}

func (rc *ReaderCache) destroy() {
	rc.Lock()
	downloaders := rc.downloaders
	rc.downloaders = make(map[string]*SingleChunkCacher)
	rc.Unlock()
	// out of the map no stream can come back to a download, so it is cancelled
	// now or once its last reader or stream leaves
	for _, downloader := range downloaders {
		atomic.StoreInt32(&downloader.left, 1)
		if downloader.consumable() {
			downloader.cancel()
		}
	}
	for _, downloader := range downloaders {
		downloader.destroy()
	}
}

func newSingleChunkCacher(parent *ReaderCache, fileId string, cipherKey []byte, isGzipped bool, chunkSize int, shouldCache bool) *SingleChunkCacher {
	ctx, cancel := context.WithCancel(context.Background())
	return &SingleChunkCacher{
		ctx:            ctx,
		cancel:         cancel,
		parent:         parent,
		chunkFileId:    fileId,
		cipherKey:      cipherKey,
		isGzipped:      isGzipped,
		chunkSize:      chunkSize,
		shouldCache:    shouldCache,
		cacheStartedCh: make(chan struct{}),
		done:           make(chan struct{}),
	}
}

// startCaching downloads a chunk shared by concurrent readers.
// The caller must s.wg.Add(1) before publishing the cacher in the
// downloaders map, so a removal can never observe the fetch as absent.
func (s *SingleChunkCacher) startCaching() {
	defer func() {
		s.cancel()
		failed := s.hasCompletedError()
		if !failed {
			// before done, so a reader that saw it finish finds it evictable
			s.parent.budget.complete(s)
		}
		close(s.done)
		s.wg.Done()
		if failed {
			s.parent.remove(s)
			// remove() does nothing for a download no longer in the map:
			// whoever took it out destroys it, possibly a ReaderCache.destroy()
			// that waits for a download needing this very budget. A failed
			// download holds no buffer, so give its reservation back now;
			// release is idempotent.
			s.parent.budget.release(s)
		}
	}()

	s.cacheStartedCh <- struct{}{}
	if err := s.parent.budget.reserve(s); err != nil {
		s.setError(err)
		return
	}

	urlStrings, err := s.lookupFileId(s.ctx, s.chunkFileId)
	if err != nil {
		s.setError(fmt.Errorf("operation LookupFileId %s failed, err: %v", s.chunkFileId, err))
		return
	}
	if len(urlStrings) == 0 {
		s.setError(fmt.Errorf("operation LookupFileId %s failed, err: urls not found", s.chunkFileId))
		return
	}

	// not a request's context: other readers may wait on this download via s.done
	// and it is cancelled only when removeConsumedLocked drops the cacher
	data, triedUrls, fetchErr := s.fetchChunkData(s.ctx, urlStrings)
	if fetchErr != nil {
		data, fetchErr = s.retryFetchAfterCacheInvalidation(s.ctx, triedUrls, fetchErr)
	}
	// a cancelled fetch can return a partly filled buffer without an error
	if fetchErr == nil && s.ctx.Err() != nil {
		mem.Free(data)
		data, fetchErr = nil, s.ctx.Err()
	}

	// Now acquire lock to update state
	s.Lock()
	atomic.StoreInt64(&s.completed, s.parent.completions.Add(1))
	if fetchErr != nil {
		s.err = fetchErr
	} else {
		s.data = data
		if s.shouldCache {
			s.parent.chunkCache.SetChunk(s.chunkFileId, s.data)
		}
	}
	s.Unlock()
}

func (s *SingleChunkCacher) setError(err error) {
	s.Lock()
	defer s.Unlock()
	s.err = err
	atomic.StoreInt64(&s.completed, s.parent.completions.Add(1))
}

func (s *SingleChunkCacher) hasCompletedError() bool {
	if atomic.LoadInt64(&s.completed) == 0 {
		return false
	}
	s.Lock()
	defer s.Unlock()
	return s.err != nil
}

// fetchChunkData also returns the locations the read ended on: under a time
// budget the fallback must not give servers it moved to a second budget.
// Without one, the fallback keeps its own pass over them, as it always did.
func (s *SingleChunkCacher) fetchChunkData(ctx context.Context, urlStrings []string) ([]byte, []string, error) {
	// Allocate buffer and download without holding the lock.
	// This allows multiple downloads to proceed in parallel.
	ahead := s.chunkSize
	if s.parent.budget == nil && ahead > util_http.ChunkBufferAhead {
		ahead = util_http.ChunkBufferAhead
	}
	data := mem.Allocate(ahead)
	if s.parent.budget != nil {
		// the buffers of hedged requests count against the budget too
		ctx = util_http.WithScratchBudget(ctx, s.parent.budget)
	}
	refresh := refreshUrls(ctx, s.parent.cacheInvalidator, s.lookupFileId, s.chunkFileId)
	if lookup := refresh; lookup != nil && util.RetryTotalTime > 0 {
		refresh = func() []string {
			fresh := lookup()
			if len(fresh) > 0 {
				urlStrings = fresh
			}
			return fresh
		}
	}
	data, fetchErr := util_http.ReadChunkInSteps(data, s.chunkSize, func(part []byte, at int) error {
		_, err := s.parent.fetchChunkDataFn(ctx, part, urlStrings, s.cipherKey, s.isGzipped, len(part) == s.chunkSize, int64(at), s.chunkFileId, refresh)
		return err
	})
	if fetchErr != nil {
		mem.Free(data)
		return nil, urlStrings, fetchErr
	}
	return data, urlStrings, nil
}

func (s *SingleChunkCacher) retryFetchAfterCacheInvalidation(ctx context.Context, oldUrlStrings []string, originalErr error) ([]byte, error) {
	var data []byte
	err := retryFetchWithFreshLocations(ctx, s.parent.cacheInvalidator, s.lookupFileId, s.chunkFileId, oldUrlStrings, originalErr, func(newUrls []string) error {
		var fetchErr error
		data, _, fetchErr = s.fetchChunkData(ctx, newUrls)
		return fetchErr
	})
	if err != nil {
		return nil, err
	}
	return data, nil
}

// lookupFileId ignores the download's context: FilerClient coalesces concurrent
// lookups of a volume, so a cancelled download must not fail other readers' lookups.
func (s *SingleChunkCacher) lookupFileId(_ context.Context, fileId string) ([]string, error) {
	return s.parent.lookupFileIdFn(context.Background(), fileId)
}

func (s *SingleChunkCacher) destroy() {
	// wait for all reads to finish before destroying the data
	s.wg.Wait()
	s.Lock()
	if s.data != nil {
		mem.Free(s.data)
		s.data = nil
	}
	s.Unlock()
	s.parent.budget.release(s)
}

// readChunkAt reads data from the cached chunk.
// It waits for the download to complete if it's still in progress.
// The ctx parameter allows the reader to cancel its wait; the download continues
// for the other readers and streams that still wait on it.
// The caller must s.wg.Add(1) under the ReaderCache lock before calling; this only releases it.
func (s *SingleChunkCacher) readChunkAt(ctx context.Context, buf []byte, offset int64) (n int, err error) {
	defer func() {
		s.wg.Done()
		atomic.StoreInt64(&s.lastRead, int64(time.Since(s.parent.created)))
		atomic.AddInt32(&s.readers, -1)
		s.parent.removeConsumed(s)
	}()

	// Wait for download to complete, but allow reader cancellation.
	// Prioritize checking done first - if data is already available,
	// return it even if context is also cancelled.
	select {
	case <-s.done:
		// Download already completed, proceed immediately
	default:
		// Download not complete, wait for it or context cancellation
		select {
		case <-s.done:
			// Download completed
		case <-ctx.Done():
			// Reader cancelled while waiting - download continues for other readers
			return 0, ctx.Err()
		}
	}

	s.Lock()
	defer s.Unlock()

	if s.err != nil {
		return 0, s.err
	}

	if len(s.data) <= int(offset) {
		return 0, nil
	}

	n = copy(buf, s.data[offset:])
	if offset+int64(n) == int64(len(s.data)) {
		atomic.StoreInt32(&s.consumed, 1)
	}
	return n, nil
}
