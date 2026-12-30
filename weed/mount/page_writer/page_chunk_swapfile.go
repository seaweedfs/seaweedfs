package page_writer

import (
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/mem"
)

var (
	_ = PageChunk(&SwapFileChunk{})
)

type ActualChunkIndex int

type SwapFile struct {
	dir                 string
	file                *os.File
	chunkSize           int64
	chunkTrackingLock   sync.Mutex
	activeChunkCount    int
	freeActualChunkList []ActualChunkIndex
	// refusedUntil is when, in unix nanoseconds, the file is tried again
	// after it refused a chunk or a write; see noteSwapRefused.
	refusedUntil atomic.Int64
}

type SwapFileChunk struct {
	sync.RWMutex
	swapfile         *SwapFile
	usage            *ChunkWrittenIntervalList
	logicChunkIndex  LogicChunkIndex
	actualChunkIndex ActualChunkIndex
	activityScore    *ActivityScore
	lastWriteTsNs    atomic.Int64
	//memChunk         *MemChunk
}

func NewSwapFile(dir string, chunkSize int64) *SwapFile {
	return &SwapFile{
		dir:       dir,
		file:      nil,
		chunkSize: chunkSize,
	}
}
func (sf *SwapFile) FreeResource() {
	sf.chunkTrackingLock.Lock()
	defer sf.chunkTrackingLock.Unlock()
	if sf.file != nil {
		sf.file.Close()
		os.Remove(sf.file.Name())
		sf.file = nil
	}
}

func (sf *SwapFile) NewSwapFileChunk(logicChunkIndex LogicChunkIndex) (tc *SwapFileChunk) {
	sf.chunkTrackingLock.Lock()
	defer sf.chunkTrackingLock.Unlock()

	if sf.file == nil {
		var err error
		sf.file, err = os.CreateTemp(sf.dir, "")
		if os.IsNotExist(err) {
			if mkdirErr := os.MkdirAll(sf.dir, 0700); mkdirErr != nil {
				glog.Errorf("create/recreate swap directory %s: %v", sf.dir, mkdirErr)
				return nil
			}
			sf.file, err = os.CreateTemp(sf.dir, "")
		}
		if err != nil {
			glog.Errorf("create swap file in %s: %v", sf.dir, err)
			return nil
		}
	}

	sf.activeChunkCount++

	// assign a new physical chunk
	var actualChunkIndex ActualChunkIndex
	if len(sf.freeActualChunkList) > 0 {
		actualChunkIndex = sf.freeActualChunkList[0]
		sf.freeActualChunkList = sf.freeActualChunkList[1:]
	} else {
		actualChunkIndex = ActualChunkIndex(sf.activeChunkCount)
	}

	swapFileChunk := &SwapFileChunk{
		swapfile:         sf,
		usage:            newChunkWrittenIntervalList(),
		logicChunkIndex:  logicChunkIndex,
		actualChunkIndex: actualChunkIndex,
		activityScore:    NewActivityScore(),
		// memChunk:         NewMemChunk(logicChunkIndex, sf.chunkSize),
	}

	// println(logicChunkIndex, "|", "++++", swapFileChunk.actualChunkIndex, swapFileChunk, sf)
	return swapFileChunk
}

func (sc *SwapFileChunk) FreeResource() {

	sc.Lock()
	defer sc.Unlock()

	sc.swapfile.chunkTrackingLock.Lock()
	defer sc.swapfile.chunkTrackingLock.Unlock()

	sc.swapfile.freeActualChunkList = append(sc.swapfile.freeActualChunkList, sc.actualChunkIndex)
	sc.swapfile.activeChunkCount--
	// println(sc.logicChunkIndex, "|", "----", sc.actualChunkIndex, sc, sc.swapfile)
}

func (sc *SwapFileChunk) WriteDataAt(src []byte, offset int64, tsNs int64) (n int) {
	sc.Lock()
	defer sc.Unlock()

	// println(sc.logicChunkIndex, "|", tsNs, "write at", offset, len(src), sc.actualChunkIndex)

	innerOffset := offset % sc.swapfile.chunkSize
	var err error
	n, err = sc.swapfile.file.WriteAt(src, int64(sc.actualChunkIndex)*sc.swapfile.chunkSize+innerOffset)
	sc.usage.MarkWritten(innerOffset, innerOffset+int64(n), tsNs)
	if err != nil {
		glog.Errorf("failed to write swap file %s: %v", sc.swapfile.file.Name(), err)
	}
	//sc.memChunk.WriteDataAt(src, offset, tsNs)
	sc.activityScore.MarkWrite()
	sc.lastWriteTsNs.Store(tsNs)

	return
}

func (sc *SwapFileChunk) ReadDataAt(p []byte, off int64, tsNs int64) (maxStop int64, err error) {
	sc.RLock()
	defer sc.RUnlock()

	// println(sc.logicChunkIndex, "|", tsNs, "read at", off, len(p), sc.actualChunkIndex)

	//memCopy := make([]byte, len(p))
	//copy(memCopy, p)

	chunkStartOffset := int64(sc.logicChunkIndex) * sc.swapfile.chunkSize
	for t := sc.usage.head.next; t != sc.usage.tail; t = t.next {
		logicStart := max(off, chunkStartOffset+t.StartOffset)
		logicStop := min(off+int64(len(p)), chunkStartOffset+t.stopOffset)
		if logicStart < logicStop {
			actualStart := logicStart - chunkStartOffset + int64(sc.actualChunkIndex)*sc.swapfile.chunkSize
			want := int(logicStop - logicStart)
			if n, readErr := sc.swapfile.file.ReadAt(p[logicStart-off:logicStop-off], actualStart); n < want {
				// The bytes were acknowledged to the writer, so a read that
				// serves this range from stored chunks or zeros returns data
				// the application did not write: fail it instead.
				if readErr == nil || readErr == io.EOF {
					readErr = io.ErrUnexpectedEOF
				}
				err = fmt.Errorf("%w: read swap file in %s [%d,%d) of chunk %d: %w", ErrDirtyDataUnreadable, sc.swapfile.dir, logicStart, logicStop, sc.logicChunkIndex, readErr)
				glog.Errorf("%v", err)
				return maxStop, err
			}
			maxStop = max(maxStop, logicStop)
		}
	}
	//sc.memChunk.ReadDataAt(memCopy, off, tsNs)
	//if bytes.Compare(memCopy, p) != 0 {
	//	println("read wrong data from swap file", off, sc.logicChunkIndex)
	//}

	sc.activityScore.MarkRead()

	return
}

func (sc *SwapFileChunk) IsComplete() bool {
	sc.RLock()
	defer sc.RUnlock()
	return sc.usage.IsComplete(sc.swapfile.chunkSize)
}

func (sc *SwapFileChunk) IsContiguouslyWritten() bool {
	sc.RLock()
	defer sc.RUnlock()
	return sc.usage.IsContiguouslyWritten()
}

func (sc *SwapFileChunk) ActivityScore() int64 {
	return sc.activityScore.ActivityScore()
}

func (sc *SwapFileChunk) WrittenSize() int64 {
	sc.RLock()
	defer sc.RUnlock()
	return sc.usage.WrittenSize()
}

func (sc *SwapFileChunk) LastWriteTsNs() int64 {
	return sc.lastWriteTsNs.Load()
}

func (sc *SwapFileChunk) LastUsedTsNs() int64 {
	return sc.activityScore.LastActiveTsNs()
}

func (sc *SwapFileChunk) writtenRanges() []fileRange {
	sc.RLock()
	defer sc.RUnlock()
	return sc.usage.fileRanges(int64(sc.logicChunkIndex) * sc.swapfile.chunkSize)
}

// copyWrittenTo reads back what the chunk holds and writes it into dst, each
// written range under its own timestamp.
func (sc *SwapFileChunk) copyWrittenTo(dst *MemChunk) error {
	sc.RLock()
	defer sc.RUnlock()
	chunkStart := int64(sc.logicChunkIndex) * sc.swapfile.chunkSize
	slotStart := int64(sc.actualChunkIndex) * sc.swapfile.chunkSize
	for t := sc.usage.head.next; t != sc.usage.tail; t = t.next {
		data := mem.Allocate(int(t.stopOffset - t.StartOffset))
		n, err := sc.swapfile.file.ReadAt(data, slotStart+t.StartOffset)
		if n < len(data) {
			mem.Free(data)
			if err == nil || err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return fmt.Errorf("read swap file in %s [%d,%d) of chunk %d: %w", sc.swapfile.dir, t.StartOffset, t.stopOffset, sc.logicChunkIndex, err)
		}
		dst.WriteDataAt(data, chunkStart+t.StartOffset, t.TsNs)
		mem.Free(data)
	}
	return nil
}

func (sc *SwapFileChunk) SaveContent(saveFn SaveToStorageFunc) {
	sc.RLock()
	defer sc.RUnlock()

	if saveFn == nil {
		return
	}
	// println(sc.logicChunkIndex, "|", "save")
	var failed error
	for t := sc.usage.head.next; t != sc.usage.tail; t = t.next {
		startOffset := t.StartOffset
		stopOffset := t.stopOffset
		tsNs := t.TsNs
		for t != sc.usage.tail && t.next.StartOffset == stopOffset {
			stopOffset = t.next.stopOffset
			t = t.next
			tsNs = max(tsNs, t.TsNs)
		}

		if failed != nil {
			// Not uploaded either: report it failed like the interval before, so
			// the handle knows these bytes are dropped with the chunk.
			saveFn(&failedReader{err: failed}, int64(sc.logicChunkIndex)*sc.swapfile.chunkSize+startOffset, stopOffset-startOffset, tsNs, func() {
			})
			continue
		}
		data := mem.Allocate(int(stopOffset - startOffset))
		n, err := sc.swapfile.file.ReadAt(data, startOffset+int64(sc.actualChunkIndex)*sc.swapfile.chunkSize)
		if n < len(data) {
			// The bytes were acknowledged to the writer, so uploading less than
			// the interval or skipping it would publish a hole. Hand the upload a
			// reader that fails, which records the failure on the handle like a
			// failed chunk upload, and upload no more of the chunk: the handle
			// cannot flush cleanly.
			if err == nil || err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			err = fmt.Errorf("read swap file in %s [%d,%d) of chunk %d: %w", sc.swapfile.dir, startOffset, stopOffset, sc.logicChunkIndex, err)
			glog.Errorf("%v", err)
			saveFn(&failedReader{err: err}, int64(sc.logicChunkIndex)*sc.swapfile.chunkSize+startOffset, int64(len(data)), tsNs, func() {
			})
			mem.Free(data)
			failed = err
			continue
		}
		reader := util.NewBytesReader(data)
		saveFn(reader, int64(sc.logicChunkIndex)*sc.swapfile.chunkSize+startOffset, int64(len(data)), tsNs, func() {
		})
		mem.Free(data)
	}

}

// failedReader fails every read with err.
type failedReader struct {
	err error
}

func (r *failedReader) Read([]byte) (int, error) {
	return 0, r.err
}
