package page_writer

import (
	"cmp"
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type LogicChunkIndex int

type UploadPipeline struct {
	uploaderCount       int32
	uploaderCountCond   *sync.Cond
	filepath            util.FullPath
	ChunkSize           int64
	uploaders           *util.LimitedConcurrentExecutor
	saveToStorageFn     SaveToStorageFunc
	writableChunkLimit  int
	concurrentWriterMax int32
	swapFile            *SwapFile
	chunksLock          sync.Mutex
	writableChunks      map[LogicChunkIndex]PageChunk
	// sealedChunks holds, per logic chunk, the chunks sealed for upload and
	// not yet unindexed, oldest first. A chunk sealed while an earlier one of
	// the same index still uploads joins the list instead of replacing it,
	// and each leaves the list when its own upload is done.
	sealedChunks        map[LogicChunkIndex][]*SealedChunk
	activeReadChunks    map[LogicChunkIndex]int
	readerCountCond     *sync.Cond
	accountant          *WriteBufferAccountant
	lastWriteChunkIndex int64 // atomic: highest LogicChunkIndex written
}

type SealedChunk struct {
	chunk            PageChunk
	referenceCounter int // track uploading or reading processes
	// masked holds the file ranges that chunks sealed after this one wrote and
	// have attached to the file while this one still uploads: a read takes
	// those bytes from the stored chunks, not from this chunk's older copy.
	// Guarded by chunksLock.
	masked []fileRange
	// accountant and chunkSize are captured when the chunk is sealed so
	// FreeReference can release the global write-budget slot exactly once
	// regardless of which code path triggers the final deref (normal
	// upload completion or Shutdown).
	accountant *WriteBufferAccountant
	chunkSize  int64
	round      int // of the accountant when it was sealed
}

// fileRange is a range of file offsets, [start, stop).
type fileRange struct {
	start, stop int64
}

func (sc *SealedChunk) FreeReference(messageOnFree string) {
	// Early-return guard so repeated calls (Shutdown racing the async
	// uploader, or any future caller that loses track of ownership) are
	// strict no-ops rather than driving referenceCounter negative.
	if sc.referenceCounter <= 0 {
		return
	}
	sc.referenceCounter--
	if sc.referenceCounter == 0 {
		glog.V(4).Infof("Free sealed chunk: %s", messageOnFree)
		sc.chunk.FreeResource()
		sc.accountant.ReleaseSealed(sc.chunkSize, sc.round)
	}
}

// NewUploadPipeline constructs an UploadPipeline. accountant may be nil,
// in which case no global write-buffer cap is enforced. When non-nil,
// creating a new page chunk (memory or swap) first reserves ChunkSize
// bytes against it, blocking the writer if the global cap is reached.
// The accountant is captured at construction so the pipeline's hot paths
// (SaveDataAt, moveToSealed, Shutdown) can read up.accountant without
// any synchronization.
func NewUploadPipeline(writers *util.LimitedConcurrentExecutor, chunkSize int64, saveToStorageFn SaveToStorageFunc, bufferChunkLimit int, swapFileDir string, accountant *WriteBufferAccountant) *UploadPipeline {
	t := &UploadPipeline{
		ChunkSize:           chunkSize,
		writableChunks:      make(map[LogicChunkIndex]PageChunk),
		sealedChunks:        make(map[LogicChunkIndex][]*SealedChunk),
		uploaders:           writers,
		uploaderCountCond:   sync.NewCond(&sync.Mutex{}),
		saveToStorageFn:     saveToStorageFn,
		activeReadChunks:    make(map[LogicChunkIndex]int),
		writableChunkLimit:  bufferChunkLimit,
		concurrentWriterMax: int32(bufferChunkLimit),
		swapFile:            NewSwapFile(swapFileDir, chunkSize),
		accountant:          accountant,
	}
	t.readerCountCond = sync.NewCond(&t.chunksLock)
	return t
}

// swapRefusalBackoff is how long a file keeps chunks bound for its swap file
// in memory after the swap file refused one, before trying it again.
var swapRefusalBackoff = 10 * time.Second

// swapRefusalLoggedUntil rate-limits the refusal warning across files: they
// all swap to the same cache disk and run out of it together.
var swapRefusalLoggedUntil atomic.Int64

// swapRefusedWritableChunks caps the writable chunks a file keeps in memory in
// place of the swap file. Past it the file seals one before creating another.
const swapRefusedWritableChunks = 8

// noteSwapRefused starts the file's backoff after its swap file refused a
// chunk or a write.
func noteSwapRefused(sf *SwapFile) {
	now := time.Now()
	sf.refusedUntil.Store(now.Add(swapRefusalBackoff).UnixNano())
	if previous := swapRefusalLoggedUntil.Swap(now.Add(swapRefusalBackoff).UnixNano()); previous <= now.UnixNano() {
		glog.Warningf("swap file in %s refused a write, buffering writes in memory for %v", sf.dir, swapRefusalBackoff)
	}
}

func (up *UploadPipeline) SaveDataAt(p []byte, off int64, isSequential bool, tsNs int64) (n int, err error) {

	up.chunksLock.Lock()
	defer up.chunksLock.Unlock()

	logicChunkIndex := LogicChunkIndex(off / up.ChunkSize)

	// track write frontier for proactive flushing (CAS to avoid regression)
	for {
		old := atomic.LoadInt64(&up.lastWriteChunkIndex)
		if int64(logicChunkIndex) <= old {
			break
		}
		if atomic.CompareAndSwapInt64(&up.lastWriteChunkIndex, old, int64(logicChunkIndex)) {
			break
		}
	}

	// A nil chunk means neither the swap file nor memory can take one: the
	// write stores nothing.
	for pageChunk := up.writableChunkLocked(logicChunkIndex, isSequential); pageChunk != nil; {
		n = pageChunk.WriteDataAt(p, off, tsNs)
		if swapChunk, swapped := pageChunk.(*SwapFileChunk); swapped && n < len(p) {
			// The swap file refused the write: its disk is full or gone. Carry
			// on in memory with what the chunk holds.
			noteSwapRefused(up.swapFile)
			if memChunk := up.swapChunkToMemoryLocked(swapChunk, logicChunkIndex); memChunk != nil {
				pageChunk = memChunk
				n = memChunk.WriteDataAt(p, off, tsNs)
			} else if up.writableChunks[logicChunkIndex] != pageChunk {
				// Sealed by another writer while a seal released the lock:
				// write again into the chunk now at the index.
				pageChunk = up.writableChunkLocked(logicChunkIndex, isSequential)
				continue
			} else if swapChunk.WrittenSize() == 0 {
				// Created for this write, it holds nothing: drop it rather than
				// leave an empty chunk counted against the file's bound, where
				// nothing could seal it.
				delete(up.writableChunks, logicChunkIndex)
				swapChunk.FreeResource()
				up.accountant.Release(up.ChunkSize)
				pageChunk = nil
			}
		}
		if pageChunk != nil {
			up.maybeMoveToSealed(pageChunk, logicChunkIndex)
		}
		break
	}
	if n < len(p) {
		err = fmt.Errorf("chunk %d stored %d of %d bytes: %w", logicChunkIndex, n, len(p), io.ErrShortWrite)
	}

	return
}

// writableChunkLocked returns the writable chunk at logicChunkIndex, creating
// it if there is none, or nil when the swap file is refused and memory cannot
// take the chunk either. Creating it may release and retake chunksLock, to
// wait for write budget or to seal another chunk.
func (up *UploadPipeline) writableChunkLocked(logicChunkIndex LogicChunkIndex, isSequential bool) PageChunk {
	if pageChunk, found := up.writableChunks[logicChunkIndex]; found {
		return pageChunk
	}
	// Reserve a chunk-sized slot against the global write budget before
	// allocating. Reserve may block when volumes are full and sealed
	// chunks can't drain, so we must release chunksLock first — the
	// uploader goroutines that eventually call Release take chunksLock.
	if up.accountant != nil {
		up.chunksLock.Unlock()
		up.accountant.Reserve(up.ChunkSize)
		up.chunksLock.Lock()
		// Re-check: another writer on the same file may have created
		// the chunk while we were blocked. If so, give the slot back.
		if pageChunk, found := up.writableChunks[logicChunkIndex]; found {
			up.accountant.Release(up.ChunkSize)
			return pageChunk
		}
	}
	if len(up.writableChunks) > up.writableChunkLimit {
		// Per-pipeline soft cap. Seal the fullest gap-free chunk;
		// gappy chunks must wait so in-flight FUSE writeback can fill
		// the gap (issue #9330). If none qualifies, fall through —
		// the memChunkCounter ceiling below redirects to swap.
		candidateChunkIndex, fullness := LogicChunkIndex(-1), int64(0)
		for lci, mc := range up.writableChunks {
			if !mc.IsContiguouslyWritten() {
				continue
			}
			if b := mc.WrittenSize(); b > fullness {
				candidateChunkIndex = lci
				fullness = b
			}
		}
		if candidateChunkIndex >= 0 {
			up.moveToSealed(up.writableChunks[candidateChunkIndex], candidateChunkIndex)
			// Sealing released the lock.
			if pageChunk, found := up.writableChunks[logicChunkIndex]; found {
				up.accountant.Release(up.ChunkSize)
				return pageChunk
			}
		}
	}
	var pageChunk PageChunk
	if isSequential &&
		len(up.writableChunks) < up.writableChunkLimit &&
		atomic.LoadInt64(&memChunkCounter) < 4*int64(up.writableChunkLimit) {
		pageChunk = NewMemChunk(logicChunkIndex, up.ChunkSize)
	} else if swapChunk := up.newSwapFileChunk(logicChunkIndex); swapChunk != nil {
		// Checked as a *SwapFileChunk: a nil pointer inside the PageChunk
		// interface would not compare equal to nil.
		pageChunk = swapChunk
	} else {
		// The swap file is refused: keep the chunk in memory rather than fail
		// the write, within bounds. Sealing waits for an upload slot, so a
		// writer that outpaces its uploads slows down instead of filling
		// memory.
		//
		// A file seals one of its chunks before it holds more than
		// swapRefusedWritableChunks. Once the memory chunks of all files reach
		// the shared ceiling, it seals one of its memory chunks for the new
		// one: only those free memory when they upload. With none, the write
		// fails as the refused swap file made it fail, rather than memory
		// growing with the number of open files. A seal releases the lock, and
		// other writers may create chunks meanwhile, so both bounds are checked
		// again after each one.
		sealedMemory := false
		for {
			overFile := len(up.writableChunks) >= swapRefusedWritableChunks
			overShared := !sealedMemory && up.memChunksAtCeiling()
			if !overFile && !overShared {
				break
			}
			if overShared {
				if !up.evictOneWritableChunkLocked(isMemChunk) {
					up.accountant.Release(up.ChunkSize)
					return nil
				}
				sealedMemory = true
			} else if !up.evictOneWritableChunkLocked(nil) {
				// Nothing of the file can be sealed: fail the write rather than
				// go past the per-file bound.
				up.accountant.Release(up.ChunkSize)
				return nil
			}
			if existing, found := up.writableChunks[logicChunkIndex]; found {
				up.accountant.Release(up.ChunkSize)
				return existing
			}
		}
		pageChunk = NewMemChunk(logicChunkIndex, up.ChunkSize)
	}
	up.writableChunks[logicChunkIndex] = pageChunk
	return pageChunk
}

// isMemChunk reports a chunk held in memory: sealing one frees memory once it
// has uploaded, sealing a swap chunk frees none.
func isMemChunk(chunk PageChunk) bool {
	_, inMemory := chunk.(*MemChunk)
	return inMemory
}

// memChunksAtCeiling reports whether the memory chunks of all files reached
// the shared ceiling, past which the sequential path writes to the swap file.
func (up *UploadPipeline) memChunksAtCeiling() bool {
	return atomic.LoadInt64(&memChunkCounter) >= 4*int64(up.writableChunkLimit)
}

// swapChunkToMemoryLocked moves the writable swap chunk at logicChunkIndex,
// whose swap file refused a write, into a chunk in memory that takes its place
// and its write budget. Each range the swap chunk holds keeps its own
// timestamp, and its swap slot is given back. The index keeps a single chunk:
// a swap chunk sealed beside a new one in memory would upload the bytes the
// refused write had overwritten under that write's timestamp, racing the
// memory chunk's upload for them.
//
// Like a new chunk, it first seals another chunk of the file while the file
// holds more than swapRefusedWritableChunks, and one of its memory chunks at
// the shared ceiling; a seal releases the lock. It returns nil, leaving the
// swap chunk in place, when the file has no memory chunk to seal at the
// ceiling or the swap file cannot be read back either.
func (up *UploadPipeline) swapChunkToMemoryLocked(swapChunk *SwapFileChunk, logicChunkIndex LogicChunkIndex) *MemChunk {
	otherChunk := func(chunk PageChunk) bool { return chunk != PageChunk(swapChunk) }
	sealedMemory := false
	for {
		overFile := len(up.writableChunks) > swapRefusedWritableChunks
		overShared := !sealedMemory && up.memChunksAtCeiling()
		if !overFile && !overShared {
			break
		}
		if overShared {
			if !up.evictOneWritableChunkLocked(isMemChunk) {
				return nil
			}
			sealedMemory = true
		} else if !up.evictOneWritableChunkLocked(otherChunk) {
			break
		}
		if current := up.writableChunks[logicChunkIndex]; current != PageChunk(swapChunk) {
			memChunk, _ := current.(*MemChunk)
			return memChunk
		}
	}
	memChunk := NewMemChunk(logicChunkIndex, up.ChunkSize)
	if err := swapChunk.copyWrittenTo(memChunk); err != nil {
		glog.Errorf("%s: keep chunk %d in memory: %v", up.filepath, logicChunkIndex, err)
		memChunk.FreeResource()
		return nil
	}
	up.writableChunks[logicChunkIndex] = memChunk
	swapChunk.FreeResource()
	return memChunk
}

// newSwapFileChunk returns a chunk in the swap file, or nil when the swap file
// refuses it or refused one moments ago.
func (up *UploadPipeline) newSwapFileChunk(logicChunkIndex LogicChunkIndex) *SwapFileChunk {
	if time.Now().UnixNano() < up.swapFile.refusedUntil.Load() {
		return nil
	}
	swapChunk := up.swapFile.NewSwapFileChunk(logicChunkIndex)
	if swapChunk == nil {
		noteSwapRefused(up.swapFile)
	}
	return swapChunk
}

// MaybeReadDataAt copies the dirty bytes of [off, off+len(p)) the pipeline
// holds into p and returns the furthest offset it filled. It fails when dirty
// bytes in the range cannot be read back, since the caller would otherwise
// serve the range from stored chunks or zeros.
func (up *UploadPipeline) MaybeReadDataAt(p []byte, off int64, tsNs int64) (maxStop int64, err error) {
	logicChunkIndex := LogicChunkIndex(off / up.ChunkSize)

	up.chunksLock.Lock()
	defer up.chunksLock.Unlock()

	// read from sealed chunks first, oldest first, so that bytes written
	// again since an earlier seal come from the later chunk
	for _, sealedChunk := range up.sealedChunks[logicChunkIndex] {
		sealedMaxStop, readErr := sealedChunk.readUnmaskedAt(p, off, tsNs)
		if readErr != nil {
			return max(maxStop, sealedMaxStop), readErr
		}
		glog.V(4).Infof("%s read sealed memchunk [%d,%d)", up.filepath, off, sealedMaxStop)
		maxStop = max(maxStop, sealedMaxStop)
	}

	// read from writable chunks last
	writableChunk, found := up.writableChunks[logicChunkIndex]
	if !found {
		return
	}
	writableMaxStop, err := writableChunk.ReadDataAt(p, off, tsNs)
	if err != nil {
		return maxStop, err
	}
	glog.V(4).Infof("%s read writable memchunk [%d,%d)", up.filepath, off, writableMaxStop)
	maxStop = max(maxStop, writableMaxStop)

	return
}

func (up *UploadPipeline) FlushAll() {
	up.flushChunks()
	up.waitForCurrentWritersToComplete()
}

// SealAll starts the uploads FlushAll waits for, and returns.
func (up *UploadPipeline) SealAll() {
	up.flushChunks()
}

// HasPendingUploads reports whether written data is still waiting to be
// uploaded and attached.
func (up *UploadPipeline) HasPendingUploads() bool {
	up.chunksLock.Lock()
	defer up.chunksLock.Unlock()
	return len(up.writableChunks) > 0 || atomic.LoadInt32(&up.uploaderCount) > 0
}

// EachUnstored calls fn for every range of the file that was written to the
// pipeline and whose upload has not ended. fn must not use the pipeline.
func (up *UploadPipeline) EachUnstored(fn func(start, stop int64)) {
	up.chunksLock.Lock()
	defer up.chunksLock.Unlock()
	each := func(chunk PageChunk) {
		for _, r := range chunk.writtenRanges() {
			fn(r.start, r.stop)
		}
	}
	for _, chunk := range up.writableChunks {
		each(chunk)
	}
	for _, sealed := range up.sealedChunks {
		for _, sealedChunk := range sealed {
			each(sealedChunk.chunk)
		}
	}
}

func (up *UploadPipeline) flushChunks() {
	up.chunksLock.Lock()
	defer up.chunksLock.Unlock()

	for logicChunkIndex, memChunk := range up.writableChunks {
		up.moveToSealed(memChunk, logicChunkIndex)
	}
}

func (up *UploadPipeline) maybeMoveToSealed(memChunk PageChunk, logicChunkIndex LogicChunkIndex) {
	if memChunk.IsComplete() {
		up.moveToSealed(memChunk, logicChunkIndex)
	}
}

func (up *UploadPipeline) moveToSealed(memChunk PageChunk, logicChunkIndex LogicChunkIndex) {
	newCount := atomic.AddInt32(&up.uploaderCount, 1)
	glog.V(4).Infof("%s uploaderCount %d ++> %d", up.filepath, newCount-1, newCount)

	sealedChunk := &SealedChunk{
		chunk: memChunk,
		// One for the sealedChunks slot, one for the upload below, which
		// drops its own. Execute() returns before SaveContent reads the
		// chunk, so a later seal must not free the buffer under it.
		referenceCounter: 2,
		accountant:       up.accountant,
		chunkSize:        up.ChunkSize,
		round:            up.accountant.Sealed(up.ChunkSize),
	}
	// An earlier chunk of this index may still be uploading. Its bytes are
	// neither in this chunk nor attached to the file yet, so it stays indexed
	// for readers until its own upload is done.
	up.sealedChunks[logicChunkIndex] = append(up.sealedChunks[logicChunkIndex], sealedChunk)
	delete(up.writableChunks, logicChunkIndex)

	// unlock before submitting the uploading jobs
	up.chunksLock.Unlock()
	upload := func() {
		// first add to the file chunks
		sealedChunk.chunk.SaveContent(up.saveToStorageFn)

		// notify waiting process
		newCount := atomic.AddInt32(&up.uploaderCount, -1)
		glog.V(4).Infof("%s uploaderCount %d --> %d", up.filepath, newCount+1, newCount)
		// Lock and Unlock are not required,
		// but it may signal multiple times during one wakeup,
		// and the waiting goroutine may miss some of them!
		up.uploaderCountCond.L.Lock()
		up.uploaderCountCond.Broadcast()
		up.uploaderCountCond.L.Unlock()

		// wait for readers
		up.chunksLock.Lock()
		defer up.chunksLock.Unlock()
		for up.IsLocked(logicChunkIndex) {
			up.readerCountCond.Wait()
		}

		// then remove from sealed chunks
		up.unindexLocked(logicChunkIndex, sealedChunk)
		sealedChunk.FreeReference(fmt.Sprintf("%s finished uploading chunk %d", up.filepath, logicChunkIndex))

	}
	if up.uploaders == nil { // no limit
		go upload()
	} else {
		up.uploaders.Execute(upload)
	}
	up.chunksLock.Lock()
}

// unindexLocked removes sealedChunk, whose upload is done, from the sealed
// chunks of logicChunkIndex. The chunks sealed before it that still upload
// stay readable, but their copies of the ranges it wrote are older than the
// copy it has just attached, so a read must no longer take those from them.
func (up *UploadPipeline) unindexLocked(logicChunkIndex LogicChunkIndex, sealedChunk *SealedChunk) {
	sealed := up.sealedChunks[logicChunkIndex]
	pos := slices.Index(sealed, sealedChunk)
	if pos < 0 {
		return // Shutdown has dropped it
	}
	if pos > 0 {
		ranges := sealedChunk.chunk.writtenRanges()
		for _, earlier := range sealed[:pos] {
			earlier.addMasked(ranges)
		}
	}
	sealedChunk.FreeReference(fmt.Sprintf("%s unindex chunk %d", up.filepath, logicChunkIndex))
	if len(sealed) == 1 {
		delete(up.sealedChunks, logicChunkIndex)
		return
	}
	up.sealedChunks[logicChunkIndex] = slices.Delete(slices.Clone(sealed), pos, pos+1)
}

// addMasked adds ranges to the chunk's masked ranges, which it keeps sorted
// and merged.
func (sc *SealedChunk) addMasked(ranges []fileRange) {
	masked := append(sc.masked, ranges...)
	slices.SortFunc(masked, func(a, b fileRange) int { return cmp.Compare(a.start, b.start) })
	merged := masked[:0]
	for _, r := range masked {
		if n := len(merged); n > 0 && r.start <= merged[n-1].stop {
			merged[n-1].stop = max(merged[n-1].stop, r.stop)
			continue
		}
		merged = append(merged, r)
	}
	sc.masked = merged
}

// readUnmaskedAt lays the bytes the chunk holds over p, except in its masked
// ranges, where p keeps what it has: the stored copy, written later. Masked
// bytes are not read at all, so an unreadable copy of them fails nothing.
func (sc *SealedChunk) readUnmaskedAt(p []byte, off int64, tsNs int64) (maxStop int64, err error) {
	stop := off + int64(len(p))
	for _, r := range sc.masked {
		if r.start >= stop {
			break
		}
		if r.stop <= off {
			continue
		}
		if off < r.start {
			gapStop, gapErr := sc.chunk.ReadDataAt(p[:r.start-off], off, tsNs)
			maxStop = max(maxStop, gapStop)
			if gapErr != nil {
				return maxStop, gapErr
			}
		}
		next := min(r.stop, stop)
		p, off = p[next-off:], next
	}
	if off < stop {
		gapStop, gapErr := sc.chunk.ReadDataAt(p, off, tsNs)
		maxStop, err = max(maxStop, gapStop), gapErr
	}
	return maxStop, err
}

// EvictOneWritableChunk force-seals one writable chunk so the accountant's
// Reserve loop can make progress. Strict pass picks the fullest gap-free
// chunk (issue #9330). Fallback picks the oldest non-empty writer when
// nothing is gap-free; without it Reserve deadlocks (cond.Wait only wakes
// on Release, Release only fires on upload completion). Without inUse, chunks
// used within evictIdle do not count. Callers must not hold up.chunksLock.
func (up *UploadPipeline) EvictOneWritableChunk(inUse bool) bool {
	up.chunksLock.Lock()
	defer up.chunksLock.Unlock()
	if inUse {
		return up.evictOneWritableChunkLocked(nil)
	}
	idleSince := time.Now().Add(-evictIdle).UnixNano()
	return up.evictOneWritableChunkLocked(func(c PageChunk) bool { return c.LastUsedTsNs() <= idleSince })
}

// evictOneWritableChunkLocked is EvictOneWritableChunk with chunksLock held,
// choosing among the chunks eligible accepts, or among all when it is nil.
// Sealing releases and retakes the lock.
func (up *UploadPipeline) evictOneWritableChunkLocked(eligible func(PageChunk) bool) bool {
	if len(up.writableChunks) == 0 {
		return false
	}

	bestIndex := LogicChunkIndex(-1)
	var bestBytes int64
	for lci, wc := range up.writableChunks {
		if eligible != nil && !eligible(wc) {
			continue
		}
		if !wc.IsContiguouslyWritten() {
			continue
		}
		if b := wc.WrittenSize(); b > bestBytes {
			bestIndex = lci
			bestBytes = b
		}
	}

	if bestIndex < 0 {
		oldestTsNs := int64(math.MaxInt64)
		var fallbackBytes int64
		for lci, wc := range up.writableChunks {
			if eligible != nil && !eligible(wc) {
				continue
			}
			b := wc.WrittenSize()
			if b == 0 {
				continue
			}
			ts := wc.LastWriteTsNs()
			if ts == 0 {
				continue
			}
			if ts < oldestTsNs || (ts == oldestTsNs && b > fallbackBytes) {
				bestIndex = lci
				oldestTsNs = ts
				fallbackBytes = b
			}
		}
	}

	if bestIndex < 0 {
		return false
	}
	up.moveToSealed(up.writableChunks[bestIndex], bestIndex)
	return true
}

// ProactiveFlush seals at most one idle writable chunk that is unlikely to
// receive further writes, submitting it for async upload. Returns true if a
// chunk was sealed. The caller (ChunkFlusher) invokes this periodically so
// that partially-written chunks drain continuously instead of piling up
// until fsync.
func (up *UploadPipeline) ProactiveFlush(nowNs int64, idleThresholdNs int64, maxHoldNs int64, fillRatio int64, frontierLag int, isSequential bool) bool {
	if up.concurrentWriterMax <= 0 || atomic.LoadInt32(&up.uploaderCount)*2 >= up.concurrentWriterMax {
		return false
	}

	up.chunksLock.Lock()
	defer up.chunksLock.Unlock()

	if len(up.writableChunks) == 0 {
		return false
	}

	frontier := atomic.LoadInt64(&up.lastWriteChunkIndex)
	isSeq := isSequential

	var bestIdx LogicChunkIndex = -1
	var bestBytes int64 = -1

	for lci, chunk := range up.writableChunks {
		lastWrite := chunk.LastWriteTsNs()
		if lastWrite == 0 {
			continue
		}
		age := nowNs - lastWrite
		if age < idleThresholdNs {
			continue
		}
		// Skip gappy chunks; FUSE writeback may still be in flight for the
		// hole and SaveContent would bake it into split volume chunks
		// (issue #9330). Failing here is just a missed flush — FlushAll
		// at close still seals everything.
		if !chunk.IsContiguouslyWritten() {
			continue
		}
		written := chunk.WrittenSize()
		nearlyFull := written >= fillRatio
		behindFrontier := isSeq && int64(lci) <= frontier-int64(frontierLag)
		stale := age >= maxHoldNs

		if !nearlyFull && !behindFrontier && !stale {
			continue
		}
		if written > bestBytes {
			bestIdx = lci
			bestBytes = written
		}
	}
	if bestIdx < 0 {
		return false
	}
	glog.V(3).Infof("%s proactive flush chunk %d (%d bytes written)", up.filepath, bestIdx, bestBytes)
	up.moveToSealed(up.writableChunks[bestIdx], bestIdx)
	return true
}

func (up *UploadPipeline) Shutdown() {
	up.swapFile.FreeResource()

	up.chunksLock.Lock()
	defer up.chunksLock.Unlock()
	// Free any writable chunks that were reserved but never sealed — on the
	// Destroy() path (truncate / metadata invalidation) there is no
	// preceding FlushData(), so dirty writable chunks would otherwise leak
	// both their memory and their write-budget slots.
	for logicChunkIndex, writableChunk := range up.writableChunks {
		glog.V(4).Infof("%s uploadpipeline shutdown writable chunk %d", up.filepath, logicChunkIndex)
		writableChunk.FreeResource()
		up.accountant.Release(up.ChunkSize)
		delete(up.writableChunks, logicChunkIndex)
	}
	for logicChunkIndex, sealedChunks := range up.sealedChunks {
		// only the slot reference; an in-flight upload frees the chunk itself
		for _, sealedChunk := range sealedChunks {
			sealedChunk.FreeReference(fmt.Sprintf("%s uploadpipeline shutdown chunk %d", up.filepath, logicChunkIndex))
		}
		delete(up.sealedChunks, logicChunkIndex)
	}
}
