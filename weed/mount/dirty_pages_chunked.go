package mount

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mount/page_writer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type ChunkedDirtyPages struct {
	fh             *FileHandle
	writeWaitGroup sync.WaitGroup
	lastErrLock    sync.Mutex
	lastErr        error
	// lostRanges holds the ranges whose upload failed, sorted and merged. Their
	// bytes are in no buffer and no chunk, so a read of them has to fail.
	// Guarded by lastErrLock.
	lostRanges     []lostRange
	collection     string
	replication    string
	uploadPipeline *page_writer.UploadPipeline
	hasWrites      atomic.Bool

	saveDataAsChunk func(util.FullPath) filer.SaveDataAsChunkFunctionType
	destroyed       atomic.Bool
	// attachLock keeps Destroy from landing between the destroyed check and
	// the chunk append, which would put old bytes into the replacing entry.
	attachLock sync.Mutex
}

var (
	_ = page_writer.DirtyPages(&ChunkedDirtyPages{})
)

var errDirtyPagesDiscarded = errors.New("dirty pages discarded")

func newMemoryChunkPages(fh *FileHandle, chunkSize int64) *ChunkedDirtyPages {

	dirtyPages := &ChunkedDirtyPages{
		fh:              fh,
		saveDataAsChunk: fh.wfs.saveDataAsChunk,
	}

	swapFileDir := fh.wfs.option.getUniqueCacheDirForWrite()

	dirtyPages.uploadPipeline = page_writer.NewUploadPipeline(fh.wfs.concurrentWriters, chunkSize,
		dirtyPages.saveChunkedFileIntervalToStorage, fh.wfs.option.ConcurrentWriters, swapFileDir,
		fh.wfs.writeBufferAccountant)

	return dirtyPages
}

func (pages *ChunkedDirtyPages) AddPage(offset int64, data []byte, isSequential bool, tsNs int64) (n int, err error) {
	// A failed chunk upload already dropped its data, so this handle can never
	// flush cleanly. Reject further writes so the writer fails fast instead of
	// pushing the rest of the file through a pipeline that cannot persist it.
	if err := pages.LastError(); err != nil {
		return 0, err
	}
	pages.hasWrites.Store(true)

	glog.V(4).Infof("%v memory AddPage [%d, %d)", pages.fh.fh, offset, offset+int64(len(data)))
	return pages.uploadPipeline.SaveDataAt(data, offset, isSequential, tsNs)
}

func (pages *ChunkedDirtyPages) HasWrites() bool {
	return pages.hasWrites.Load()
}

func (pages *ChunkedDirtyPages) HasPendingUploads() bool {
	return pages.hasWrites.Load() && pages.uploadPipeline.HasPendingUploads()
}

func (pages *ChunkedDirtyPages) FlushData() error {
	if !pages.hasWrites.Load() {
		return nil
	}
	pages.uploadPipeline.FlushAll()
	if err := pages.LastError(); err != nil {
		return fmt.Errorf("flush data: %w", err)
	}
	return nil
}

func (pages *ChunkedDirtyPages) SealData() {
	if pages.hasWrites.Load() {
		pages.uploadPipeline.SealAll()
	}
}

// LastError returns the first chunk upload failure on this handle. It is
// sticky: the failed chunk's data is gone, so the handle stays poisoned.
func (pages *ChunkedDirtyPages) LastError() error {
	pages.lastErrLock.Lock()
	defer pages.lastErrLock.Unlock()
	return pages.lastErr
}

func (pages *ChunkedDirtyPages) setLastError(err error) {
	pages.lastErrLock.Lock()
	defer pages.lastErrLock.Unlock()
	if pages.lastErr == nil {
		pages.lastErr = err
	}
}

// lostRange is a range of file offsets, [start, stop).
type lostRange struct {
	start, stop int64
}

// maxLostRanges bounds the lost ranges a handle keeps apart. Past it they
// become one range that spans them all, and the bytes between them.
const maxLostRanges = 1024

// addLostRange records that the bytes written to [start, stop) were dropped by
// a failed upload. Discarded pages record nothing: a truncate or newer content
// replaced them, so nothing is lost.
func (pages *ChunkedDirtyPages) addLostRange(start, stop int64) {
	pages.lastErrLock.Lock()
	defer pages.lastErrLock.Unlock()
	if pages.destroyed.Load() {
		return
	}
	// Merge with the ranges it overlaps or touches.
	first := sort.Search(len(pages.lostRanges), func(i int) bool { return pages.lostRanges[i].stop >= start })
	last := first
	for ; last < len(pages.lostRanges) && pages.lostRanges[last].start <= stop; last++ {
		start = min(start, pages.lostRanges[last].start)
		stop = max(stop, pages.lostRanges[last].stop)
	}
	pages.lostRanges = slices.Replace(pages.lostRanges, first, last, lostRange{start, stop})
	if n := len(pages.lostRanges); n > maxLostRanges {
		pages.lostRanges = []lostRange{{pages.lostRanges[0].start, pages.lostRanges[n-1].stop}}
	}
}

// HasLostUploads reports whether a failed upload dropped written data.
func (pages *ChunkedDirtyPages) HasLostUploads() bool {
	pages.lastErrLock.Lock()
	defer pages.lastErrLock.Unlock()
	return len(pages.lostRanges) > 0
}

// EachUnstored asks the pipeline first: a failed upload records its range before
// its chunk leaves there.
func (pages *ChunkedDirtyPages) EachUnstored(fn func(start, stop int64)) {
	if !pages.hasWrites.Load() {
		return
	}
	pages.uploadPipeline.EachUnstored(fn)
	pages.lastErrLock.Lock()
	defer pages.lastErrLock.Unlock()
	for _, lost := range pages.lostRanges {
		fn(lost.start, lost.stop)
	}
}

// lostDataError returns the error for a read of [start, stop) when the range
// holds bytes a failed upload dropped, or nil.
func (pages *ChunkedDirtyPages) lostDataError(start, stop int64) error {
	pages.lastErrLock.Lock()
	defer pages.lastErrLock.Unlock()
	i := sort.Search(len(pages.lostRanges), func(i int) bool { return pages.lostRanges[i].stop > start })
	if i == len(pages.lostRanges) || pages.lostRanges[i].start >= stop {
		return nil
	}
	lost := pages.lostRanges[i]
	return fmt.Errorf("%w: the upload of [%d,%d) failed: %w", page_writer.ErrDirtyDataUnreadable, lost.start, lost.stop, pages.lastErr)
}

func (pages *ChunkedDirtyPages) ReadDirtyDataAt(data []byte, startOffset int64, tsNs int64) (maxStop int64, err error) {
	if !pages.hasWrites.Load() {
		return
	}
	if maxStop, err = pages.uploadPipeline.MaybeReadDataAt(data, startOffset, tsNs); err != nil {
		return maxStop, err
	}
	// Checked after the buffers: a failed upload records its range before its
	// chunk leaves them. A range written again meanwhile fails too; the handle
	// cannot flush cleanly anyway.
	return maxStop, pages.lostDataError(startOffset, startOffset+int64(len(data)))
}

func (pages *ChunkedDirtyPages) saveChunkedFileIntervalToStorage(reader io.Reader, offset int64, size int64, modifiedTsNs int64, cleanupFn func()) {

	defer cleanupFn()

	fileFullPath := pages.fh.FullPath()
	fileName := fileFullPath.Name()
	save := pages.saveDataAsChunk(fileFullPath)
	var chunk *filer_pb.FileChunk
	err := util.RetryUntil("writeback upload "+string(fileFullPath), func() (err error) {
		if pages.destroyed.Load() {
			return errDirtyPagesDiscarded
		}
		chunk, err = save(reader, fileName, offset, modifiedTsNs, uint64(size))
		return err
	}, func(err error) bool {
		// close() already returned for a writeback handle, so nothing would
		// see the error and the buffered data is the only copy left.
		if !pages.fh.wfs.option.WritebackCache || !isRetryableUploadError(err) || pages.destroyed.Load() {
			return false
		}
		seeker, ok := reader.(io.Seeker)
		if !ok {
			return false
		}
		if _, seekErr := seeker.Seek(0, io.SeekStart); seekErr != nil {
			return false
		}
		glog.Warningf("%v writeback upload [%d,%d) failed, keeping the data and retrying: %v", fileFullPath, offset, offset+size, err)
		return true
	})
	if err != nil {
		glog.V(0).Infof("%v saveToStorage [%d,%d): %v", fileFullPath, offset, offset+size, err)
		pages.setLastError(err)
		// The pipeline drops the chunk once this returns, uploaded or not.
		pages.addLostRange(offset, offset+size)
		return
	}
	// Truncation or newer content replaced these pages while they uploaded.
	pages.attachLock.Lock()
	defer pages.attachLock.Unlock()
	if pages.destroyed.Load() {
		glog.V(3).Infof("%v saveToStorage %s [%d,%d): pages discarded, chunk not attached", fileFullPath, chunk.FileId, offset, offset+size)
		return
	}
	pages.fh.remoteInstallMu.Lock()
	pages.fh.AddChunks([]*filer_pb.FileChunk{chunk})
	pages.fh.entryChunkGroup.AddChunk(chunk)
	pages.fh.remoteInstallMu.Unlock()
	glog.V(3).Infof("%v saveToStorage %s [%d,%d)", fileFullPath, chunk.FileId, offset, offset+size)

}

// isRetryableUploadError also takes the failures the upload layer reassigns on,
// such as a filer proxy answering 500, but never a read-only verdict.
func isRetryableUploadError(err error) bool {
	if errors.Is(err, filer_pb.ErrReadOnly) {
		return false
	}
	return util.IsTransientError(err) || operation.ShouldReassignUpload(err)
}

func (pages *ChunkedDirtyPages) Destroy() {
	pages.attachLock.Lock()
	pages.destroyed.Store(true)
	pages.attachLock.Unlock()
	pages.lastErrLock.Lock()
	pages.lostRanges = nil
	pages.lastErrLock.Unlock()
	pages.uploadPipeline.Shutdown()
}

func (pages *ChunkedDirtyPages) EvictOneWritableChunk(inUse bool) bool {
	return pages.uploadPipeline.EvictOneWritableChunk(inUse)
}

func (pages *ChunkedDirtyPages) ProactiveFlush(nowNs, idleThresholdNs, maxHoldNs, fillRatio int64, frontierLag int, isSequential bool) bool {
	return pages.uploadPipeline.ProactiveFlush(nowNs, idleThresholdNs, maxHoldNs, fillRatio, frontierLag, isSequential)
}

func (pages *ChunkedDirtyPages) LockForRead(startOffset, stopOffset int64) {
	pages.uploadPipeline.LockForRead(startOffset, stopOffset)
}
func (pages *ChunkedDirtyPages) UnlockForRead(startOffset, stopOffset int64) {
	pages.uploadPipeline.UnlockForRead(startOffset, stopOffset)
}
