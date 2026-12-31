package filer

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// DefaultPrefetchCount is the default number of chunks to prefetch ahead during
// sequential reads. This value is used when prefetch count is not explicitly
// configured (e.g., WebDAV, query engine, message queue). For mount operations,
// the prefetch count is derived from the -concurrentReaders option.
const DefaultPrefetchCount = 4

// minReadConcurrency is the minimum number of parallel chunk fetches.
// This ensures at least some parallelism even when prefetchCount is low,
// improving throughput for reads spanning multiple chunks.
const minReadConcurrency = 4

type ChunkReadAt struct {
	masterClient  *wdclient.MasterClient
	chunkViews    *IntervalList[*ChunkView]
	fileSize      int64
	readerCache   *ReaderCache
	readerPattern *ReaderPattern
	lastChunkMu   sync.Mutex // guards lastChunkFid; mount issues concurrent ReadAt calls
	lastChunkFid  string
	streamMu      sync.Mutex      // guards stream and streamEnd
	stream        chunkStream     // chunk the last read stopped in, pinned in the shared readerCache
	streamEnd     int64           // file offset that read stopped at
	prefetchCount int             // Number of chunks to prefetch ahead during sequential reads
	ctx           context.Context // Context used for cancellation during chunk read operations
	// resumeAt is the chunk view the last read ended in, valid while
	// chunkViews.changes equals resumeChanges. Both are accessed under
	// chunkViews.Lock.RLock; resumeAt is stored before resumeChanges and
	// loaded after it.
	resumeAt      atomic.Pointer[Interval[*ChunkView]]
	resumeChanges atomic.Uint64
}

var _ = io.ReaderAt(&ChunkReadAt{})
var _ = io.Closer(&ChunkReadAt{})

// LookupFn creates a basic volume location lookup function with simple caching.
//
// Deprecated: Use wdclient.FilerClient instead. This function has several limitations compared to wdclient.FilerClient:
//   - Simple bounded cache (10k entries, no eviction policy or TTL for stale entries)
//   - No singleflight deduplication (concurrent requests for same volume will duplicate work)
//   - No cache history for volume moves (no fallback chain when volumes migrate)
//   - No high availability (single filer address, no automatic failover)
//
// For NEW code, especially mount operations, use wdclient.FilerClient instead:
//
//	filerClient := wdclient.NewFilerClient(filerAddresses, grpcDialOption, dataCenter, opts)
//	lookupFn := filerClient.GetLookupFileIdFunction()
//
// This provides:
//   - Bounded cache with configurable size
//   - Singleflight deduplication of concurrent lookups
//   - Cache history when volumes move
//   - Battle-tested vidMap with cache chain
//
// This function is kept for backward compatibility with existing code paths
// (shell commands, streaming, etc.) but should be avoided in long-running processes
// or multi-tenant deployments where unbounded memory growth is a concern.
//
// Maximum recommended cache entries: ~10,000 volumes per process.
// Beyond this, consider migrating to wdclient.FilerClient.
func LookupFn(filerClient filer_pb.FilerClient) wdclient.LookupFileIdFunctionType {
	return NewFilerChunkLocator(filerClient).GetLookupFileIdFunction()
}

// lookupVolumeRetryBudget is about what util.Retry waits between its attempts.
const lookupVolumeRetryBudget = 8 * time.Second

// maxFilerChunkLocatorVolumes bounds a FilerChunkLocator's cache.
const maxFilerChunkLocatorVolumes = 10000

// FilerChunkLocator looks chunk locations up through a filer and caches each
// volume's, until a failed read has it forgotten.
type FilerChunkLocator struct {
	filerClient filer_pb.FilerClient
	mu          sync.RWMutex
	vidCache    map[string]*filer_pb.Locations
	warnedFull  bool
}

func NewFilerChunkLocator(filerClient filer_pb.FilerClient) *FilerChunkLocator {
	return &FilerChunkLocator{filerClient: filerClient, vidCache: make(map[string]*filer_pb.Locations)}
}

func (l *FilerChunkLocator) GetLookupFileIdFunction() wdclient.LookupFileIdFunctionType {
	return l.lookup
}

// InvalidateCache forgets the locations of fileId's volume.
func (l *FilerChunkLocator) InvalidateCache(fileId string) {
	l.mu.Lock()
	delete(l.vidCache, VolumeId(fileId))
	l.mu.Unlock()
}

func (l *FilerChunkLocator) lookup(ctx context.Context, fileId string) (targetUrls []string, err error) {
	vid := VolumeId(fileId)
	l.mu.RLock()
	locations, found := l.vidCache[vid]
	l.mu.RUnlock()

	if !found {
		// the caller's ctx bounds the backoff too, not only each attempt
		err = util.RetryWithBackoff(ctx, "lookup volume "+vid, lookupVolumeRetryBudget, util.IsTransientError, func() error {
			return l.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
				resp, err := client.LookupVolume(ctx, &filer_pb.LookupVolumeRequest{
					VolumeIds: []string{vid},
				})
				if err != nil {
					return err
				}

				locations = resp.LocationsMap[vid]
				if locations == nil || len(locations.Locations) == 0 {
					glog.V(0).InfofCtx(ctx, "failed to locate %s", fileId)
					return fmt.Errorf("failed to locate %s", fileId)
				}
				l.mu.Lock()
				if len(l.vidCache) < maxFilerChunkLocatorVolumes {
					l.vidCache[vid] = locations
				} else if !l.warnedFull {
					glog.Warningf("filer.LookupFn cache reached limit of %d volumes, not caching new entries. Consider migrating to wdclient.FilerClient for bounded cache management.", maxFilerChunkLocatorVolumes)
					l.warnedFull = true
				}
				l.mu.Unlock()

				return nil
			})
		})
	}

	if err != nil {
		return nil, err
	}

	fcDataCenter := l.filerClient.GetDataCenter()
	var sameDcTargetUrls, otherTargetUrls []string
	localUrls := make(map[string]bool)
	for _, loc := range locations.Locations {
		volumeServerAddress := l.filerClient.AdjustedUrl(loc)
		targetUrl := fmt.Sprintf("http://%s/%s", volumeServerAddress, fileId)
		glog.V(4).Infof("lookup %s => %s, data in remote storage tier: %v", fileId, targetUrl, loc.DataInRemote)

		if !loc.DataInRemote {
			localUrls[targetUrl] = true
		}
		if fcDataCenter == "" || fcDataCenter != loc.DataCenter {
			otherTargetUrls = append(otherTargetUrls, targetUrl)
		} else {
			sameDcTargetUrls = append(sameDcTargetUrls, targetUrl)
		}
	}
	rand.Shuffle(len(sameDcTargetUrls), func(i, j int) {
		sameDcTargetUrls[i], sameDcTargetUrls[j] = sameDcTargetUrls[j], sameDcTargetUrls[i]
	})
	rand.Shuffle(len(otherTargetUrls), func(i, j int) {
		otherTargetUrls[i], otherTargetUrls[j] = otherTargetUrls[j], otherTargetUrls[i]
	})
	// Local replicas go first inside each data center, but never ahead of
	// the data-center preference itself. Matches the wdclient lookup paths
	// so deprecated callers pick cheap reads first too.
	if len(localUrls) > 0 {
		sameDcTargetUrls = util.ReorderToFront(localUrls, sameDcTargetUrls)
		otherTargetUrls = util.ReorderToFront(localUrls, otherTargetUrls)
	}
	targetUrls = append(sameDcTargetUrls, otherTargetUrls...)
	return
}

func NewChunkReaderAtFromClient(ctx context.Context, readerCache *ReaderCache, chunkViews *IntervalList[*ChunkView], fileSize int64, prefetchCount int) *ChunkReadAt {

	return &ChunkReadAt{
		chunkViews:    chunkViews,
		fileSize:      fileSize,
		readerCache:   readerCache,
		readerPattern: NewReaderPattern(),
		prefetchCount: prefetchCount,
		ctx:           ctx,
	}
}

func (c *ChunkReadAt) Size() int64 {
	return c.fileSize
}

func (c *ChunkReadAt) Close() error {
	c.ReleaseStream()
	c.readerCache.destroy()
	return nil
}

// ReleaseStream drops this reader's hold on the chunk it is positioned in.
// Unlike Close it leaves the (possibly shared) ReaderCache intact.
func (c *ChunkReadAt) ReleaseStream() {
	stream := c.takeStream()
	c.readerCache.releaseStream(&stream)
}

// takeStream hands a read the reader's position as its own, so overlapping
// ReadAt calls (mount issues them) never move or release each other's pins.
// A read that starts while another holds the position starts in no chunk.
func (c *ChunkReadAt) takeStream() (stream chunkStream) {
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	stream, c.stream = c.stream, chunkStream{}
	return stream
}

// parkStream gives the reader back the position of a read that stopped at
// end. Of overlapping reads, the one that stopped further into the file keeps
// its chunk pinned and the other releases it.
func (c *ChunkReadAt) parkStream(stream chunkStream, end int64) {
	c.streamMu.Lock()
	if stream.cacher != nil && (c.stream.cacher == nil || end > c.streamEnd) {
		stream, c.stream, c.streamEnd = c.stream, stream, end
	}
	c.streamMu.Unlock()
	c.readerCache.releaseStream(&stream)
}

func (c *ChunkReadAt) ReadAt(p []byte, offset int64) (n int, err error) {

	c.readerPattern.MonitorReadAt(offset, len(p))

	c.chunkViews.Lock.RLock()
	defer c.chunkViews.Lock.RUnlock()

	// glog.V(4).Infof("ReadAt [%d,%d) of total file size %d bytes %d chunk views", offset, offset+int64(len(p)), c.fileSize, len(c.chunkViews))
	n, _, err = c.doReadAt(c.ctx, p, offset)
	return
}

func (c *ChunkReadAt) ReadAtWithTime(ctx context.Context, p []byte, offset int64) (n int, ts int64, err error) {

	c.readerPattern.MonitorReadAt(offset, len(p))

	c.chunkViews.Lock.RLock()
	defer c.chunkViews.Lock.RUnlock()

	// glog.V(4).Infof("ReadAt [%d,%d) of total file size %d bytes %d chunk views", offset, offset+int64(len(p)), c.fileSize, len(c.chunkViews))
	return c.doReadAt(ctx, p, offset)
}

// chunkReadTask represents a single chunk read operation for parallel processing
type chunkReadTask struct {
	chunk        *ChunkView
	bufferStart  int64  // start position in the output buffer
	bufferEnd    int64  // end position in the output buffer
	chunkOffset  uint64 // offset within the chunk to read from
	bytesRead    int
	modifiedTsNs int64
}

func (c *ChunkReadAt) doReadAt(ctx context.Context, p []byte, offset int64) (n int, ts int64, err error) {
	stream := c.takeStream()
	defer func() { c.parkStream(stream, offset+int64(n)) }()

	// Collect all chunk read tasks
	var tasks []*chunkReadTask
	var gaps []struct{ start, length int64 } // gaps that need zero-filling

	startOffset, remaining := offset, int64(len(p))
	var lastChunk, resume *Interval[*ChunkView]

	front := c.chunkViews.Front()
	first := front
	changes := c.chunkViews.changes
	keptChanges := c.resumeChanges.Load()
	kept := c.resumeAt.Load()
	if kept != nil && keptChanges == changes && kept.Value.ViewOffset <= offset {
		first = kept
	}
	for x := first; x != nil; x = x.Next {
		chunk := x.Value
		if remaining <= 0 {
			break
		}
		lastChunk = x
		if chunk.ViewOffset <= offset+int64(len(p)) {
			resume = x
		}

		// Handle gap before this chunk
		if startOffset < chunk.ViewOffset {
			gap := chunk.ViewOffset - startOffset
			gaps = append(gaps, struct{ start, length int64 }{startOffset - offset, gap})
			startOffset, remaining = chunk.ViewOffset, remaining-gap
			if remaining <= 0 {
				break
			}
		}

		chunkStart, chunkStop := max(chunk.ViewOffset, startOffset), min(chunk.ViewOffset+int64(chunk.ViewSize), startOffset+remaining)
		if chunkStart >= chunkStop {
			continue
		}

		bufferOffset := chunkStart - chunk.ViewOffset + chunk.OffsetInChunk
		tasks = append(tasks, &chunkReadTask{
			chunk:       chunk,
			bufferStart: startOffset - offset,
			bufferEnd:   chunkStop - chunkStart + startOffset - offset,
			chunkOffset: uint64(bufferOffset),
		})

		startOffset, remaining = chunkStop, remaining-(chunkStop-chunkStart)
	}
	// a read that ends in the first view has nothing to skip next time
	if resume != nil && resume != front && (kept != resume || keptChanges != changes) {
		c.resumeAt.Store(resume)
		c.resumeChanges.Store(changes)
	}

	// Zero-fill gaps
	for _, gap := range gaps {
		glog.V(4).Infof("zero [%d,%d)", offset+gap.start, offset+gap.start+gap.length)
		n += zero(p, gap.start, gap.length)
	}

	// If only one chunk or random access mode, use sequential reading
	if len(tasks) <= 1 || c.readerPattern.IsRandomMode() {
		for _, task := range tasks {
			copied, readErr := c.readChunkSliceAt(ctx, &stream, p[task.bufferStart:task.bufferEnd], task.chunk, nil, task.chunkOffset)
			ts = max(ts, task.chunk.ModifiedTsNs)
			if readErr != nil {
				if ctx.Err() == context.Canceled {
					glog.V(3).Infof("fetching chunk %+v: %v", task.chunk, readErr)
				} else {
					glog.Errorf("fetching chunk %+v: %v", task.chunk, readErr)
				}
				// n counts zeroed gaps after this chunk too
				return int(task.bufferStart) + copied, ts, readErr
			}
			n += copied
		}
	} else {
		// The stream leaves its chunk before any task makes room, as in a read
		// of one chunk, or its pin would count against another stream's chunk,
		// and the last task takes it to the last chunk. The tasks reading the
		// chunk it leaves hold that download first, as leaving drops a chunk no
		// read holds, and one goroutine started before the others reads them, so
		// it never waits for a slot, as evicting the chunk waits for them.
		last := tasks[len(tasks)-1]
		current := stream.cacher
		held := make(map[*chunkReadTask]*SingleChunkCacher)
		for _, task := range tasks[:len(tasks)-1] {
			if current != nil && task.chunk.FileId == current.chunkFileId && c.readerCache.hold(current) {
				held[task] = current
			}
		}
		c.readerCache.unpin(stream.leave(last.chunk.FileId))

		// Parallel chunk fetching for multiple chunks
		// This significantly improves throughput when chunks are on different volume servers
		g, gCtx := errgroup.WithContext(ctx)

		// Limit concurrency to avoid overwhelming the system
		concurrency := c.prefetchCount
		if concurrency < minReadConcurrency {
			concurrency = minReadConcurrency
		}
		if concurrency > len(tasks) {
			concurrency = len(tasks)
		}
		g.SetLimit(concurrency)

		if len(held) > 0 {
			g.Go(func() error {
				return c.readHeld(gCtx, p, tasks, held)
			})
		}
		for _, task := range tasks {
			if held[task] != nil {
				continue
			}
			var taskStream *chunkStream
			if task == last {
				taskStream = &stream
			}
			g.Go(func() error {
				// Read directly into the correct position in the output buffer
				copied, readErr := c.readChunkSliceAtForParallel(gCtx, p[task.bufferStart:task.bufferEnd], task.chunk, task.chunkOffset, taskStream)
				task.bytesRead = copied
				task.modifiedTsNs = task.chunk.ModifiedTsNs
				return readErr
			})
		}

		// Wait for all chunk reads to complete
		if waitErr := g.Wait(); waitErr != nil {
			err = waitErr
		}

		// Aggregate results (order is preserved since we read directly into buffer positions)
		for _, task := range tasks {
			n += task.bytesRead
			ts = max(ts, task.modifiedTsNs)
		}

		if err != nil {
			// a failed chunk leaves its window untouched while the tasks after it
			// may well have filled theirs, so only the prefix up to the hole is
			// data the caller may use
			for _, task := range tasks {
				if int64(task.bytesRead) != task.bufferEnd-task.bufferStart {
					n = int(task.bufferStart) + task.bytesRead
					break
				}
			}
			return n, ts, err
		}
	}

	// Trigger prefetch for sequential reads
	if lastChunk != nil && lastChunk.Next != nil && c.prefetchCount > 0 && !c.readerPattern.IsRandomMode() {
		c.readerCache.MaybeCache(lastChunk.Next, c.prefetchCount)
	}

	// Zero the remaining bytes if a gap exists at the end
	if remaining > 0 {
		var delta int64
		if c.fileSize >= startOffset {
			delta = min(remaining, c.fileSize-startOffset)
			bufStart := startOffset - offset
			if delta > 0 {
				glog.V(4).Infof("zero2 [%d,%d) of file size %d bytes", startOffset, startOffset+delta, c.fileSize)
				n += zero(p, bufStart, delta)
			}
		}
	}

	if err == nil && offset+int64(len(p)) >= c.fileSize {
		err = io.EOF
	}

	return
}

// readsRange reports whether chunkView is fetched as a range rather than
// through the shared whole-chunk download.
//
// A view clipped to part of its chunk (e.g. the edge of a ranged GET,
// whose views ViewFromVisibleIntervals clips to the request) only ever
// needs that part: fetch it as a range no matter the detected pattern.
// Fetching the chunk whole would multiply volume-server reads. Ciphered
// and compressed chunks are the exception: the volume server reads the
// whole blob to serve a range, so they take the shared whole-chunk path
// where one download serves every buffer. A chunk that cannot fit the
// reader budget is always fetched as a range, as nothing else can serve it.
func (c *ChunkReadAt) readsRange(chunkView *ChunkView) bool {
	if !c.readerCache.budget.canFit(int(chunkView.ChunkSize)) {
		return true
	}
	return chunkView.CanRangeFetch() && (!chunkView.IsFullChunk() || c.readerPattern.IsRandomMode())
}

func (c *ChunkReadAt) readChunkSliceAt(ctx context.Context, stream *chunkStream, buffer []byte, chunkView *ChunkView, nextChunkViews *Interval[*ChunkView], offset uint64) (n int, err error) {
	if c.readsRange(chunkView) {
		c.readerCache.releaseStream(stream)
		n, err := c.readerCache.chunkCache.ReadChunkAt(buffer, chunkView.FileId, offset)
		if n > 0 {
			return n, err
		}
		return c.readerCache.fetchChunkRange(ctx, buffer, chunkView, int64(offset))
	}

	shouldCache := (uint64(chunkView.ViewOffset) + chunkView.ChunkSize) <= c.readerCache.chunkCache.GetMaxFilePartSizeInCache()
	// The previous chunk is released through the stream pin rather than
	// UnCache: the buffer is shared, and other streams may still be reading it.
	n, err = c.readerCache.readChunkAt(ctx, stream, buffer, chunkView.FileId, chunkView.CipherKey, chunkView.IsGzipped, int64(offset), int(chunkView.ChunkSize), shouldCache)
	c.lastChunkMu.Lock()
	enteredChunk := c.lastChunkFid != chunkView.FileId
	c.lastChunkFid = chunkView.FileId
	c.lastChunkMu.Unlock()
	if enteredChunk && chunkView.OffsetInChunk == 0 { // start of a new chunk
		if nextChunkViews != nil && c.prefetchCount > 0 {
			// Prefetch multiple chunks ahead for better sequential read throughput
			// This keeps the network pipeline full with parallel chunk fetches
			c.readerCache.MaybeCache(nextChunkViews, c.prefetchCount)
		}
	}
	return
}

// readChunkSliceAtForParallel is a simplified version for parallel chunk fetching
// It doesn't update lastChunkFid or trigger prefetch (handled by the caller)
// A non-nil stream moves to the chunk as in readChunkSliceAt.
func (c *ChunkReadAt) readChunkSliceAtForParallel(ctx context.Context, buffer []byte, chunkView *ChunkView, offset uint64, stream *chunkStream) (n int, err error) {
	if c.readsRange(chunkView) {
		c.readerCache.releaseStream(stream)
		n, err = c.readerCache.chunkCache.ReadChunkAt(buffer, chunkView.FileId, offset)
		if n > 0 {
			return n, err
		}
		return c.readerCache.fetchChunkRange(ctx, buffer, chunkView, int64(offset))
	}
	shouldCache := (uint64(chunkView.ViewOffset) + chunkView.ChunkSize) <= c.readerCache.chunkCache.GetMaxFilePartSizeInCache()
	return c.readerCache.readChunkAt(ctx, stream, buffer, chunkView.FileId, chunkView.CipherKey, chunkView.IsGzipped, int64(offset), int(chunkView.ChunkSize), shouldCache)
}

// readHeld reads the views of the chunk the stream left from the download held
// for each, one after another, as they all wait for that download. Every hold
// is released before a view the download can't serve falls back to a read of
// its own, as that read can make room and evicting the chunk waits for the holds.
func (c *ChunkReadAt) readHeld(ctx context.Context, p []byte, tasks []*chunkReadTask, held map[*chunkReadTask]*SingleChunkCacher) (err error) {
	var unserved []*chunkReadTask
	for _, task := range tasks {
		cacher := held[task]
		if cacher == nil {
			continue
		}
		n, readErr := cacher.readChunkAt(ctx, p[task.bufferStart:task.bufferEnd], int64(task.chunkOffset))
		task.bytesRead = n
		task.modifiedTsNs = task.chunk.ModifiedTsNs
		if readErr != nil {
			if err == nil {
				err = readErr
			}
		} else if n == 0 {
			unserved = append(unserved, task)
		}
	}
	if err != nil {
		return err
	}
	for _, task := range unserved {
		if task.bytesRead, err = c.readChunkSliceAtForParallel(ctx, p[task.bufferStart:task.bufferEnd], task.chunk, task.chunkOffset, nil); err != nil {
			return err
		}
	}
	return nil
}

func zero(buffer []byte, start, length int64) int {
	if length <= 0 {
		return 0
	}
	end := min(start+length, int64(len(buffer)))
	start = max(start, 0)

	// zero the bytes
	for o := start; o < end; o++ {
		buffer[o] = 0
	}
	return int(end - start)
}
