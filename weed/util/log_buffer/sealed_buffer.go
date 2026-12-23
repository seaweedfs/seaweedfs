package log_buffer

import (
	"fmt"
	"sync"
	"time"
)

type MemBuffer struct {
	buf         []byte
	size        int
	startTime   time.Time
	stopTime    time.Time
	sealedAt    time.Time // set in a buffer that retains by age only
	startOffset int64     // First offset in this buffer
	offset      int64     // Last offset in this buffer (endOffset)
	// max pre-bump entry timestamp; stamped by the sealer after SealBuffer
	maxOriginalTsNs int64

	// snapshot is a GC-owned copy of buf[:size] shared by all readers of this
	// sealed window, so N subscribers reading the same window cost one copy
	// instead of N pooled copies. Created lazily by the first reader; travels
	// with the window when SealBuffer shifts slots. Immutable once created.
	snapMu   sync.Mutex
	snapshot []byte
}

// sharedSnapshot returns the shared read-only copy of this sealed window,
// creating it on first use. Callers must hold the LogBuffer read lock, which
// keeps buf stable (SealBuffer mutates slots only under the write lock).
func (mb *MemBuffer) sharedSnapshot() []byte {
	mb.snapMu.Lock()
	defer mb.snapMu.Unlock()
	if mb.snapshot == nil {
		mb.snapshot = append([]byte(nil), mb.buf[:mb.size]...)
	}
	return mb.snapshot
}

// sealedCopyMax is the largest window kept as a copy of its own size, so that a
// partition with little traffic does not hold BufferSize for each sealed window.
const sealedCopyMax = BufferSize / 4

type SealedBuffers struct {
	buffers []*MemBuffer // oldest first

	// keepFor, when set, keeps windows by age and maxBytes instead of by
	// count, and buffers holds only windows that were sealed. See
	// LogBuffer.RetainSealedFor.
	keepFor  time.Duration
	maxBytes int64
	bytes    int64 // held by buffers
}

func newSealedBuffers(size int) *SealedBuffers {
	sbs := &SealedBuffers{}

	sbs.buffers = make([]*MemBuffer, size)
	for i := 0; i < size; i++ {
		sbs.buffers[i] = &MemBuffer{}
	}

	return sbs
}

// SealBuffer adds the window buf[:pos] and drops the oldest. It returns the array for
// the next window: buf itself when a copy of the window was kept, or else the oldest one.
// snapshot is the copy readers already have of the whole window, or nil.
func (sbs *SealedBuffers) SealBuffer(startTime, stopTime time.Time, buf []byte, pos int, startOffset int64, endOffset int64, snapshot []byte) (newBuf []byte) {
	oldBuf := sbs.buffers[0].buf
	size := len(sbs.buffers)
	for i := 0; i < size-1; i++ {
		sbs.buffers[i].buf = sbs.buffers[i+1].buf
		sbs.buffers[i].size = sbs.buffers[i+1].size
		sbs.buffers[i].startTime = sbs.buffers[i+1].startTime
		sbs.buffers[i].stopTime = sbs.buffers[i+1].stopTime
		sbs.buffers[i].startOffset = sbs.buffers[i+1].startOffset
		sbs.buffers[i].offset = sbs.buffers[i+1].offset
		sbs.buffers[i].snapshot = sbs.buffers[i+1].snapshot // snapshot follows its window
		sbs.buffers[i].maxOriginalTsNs = sbs.buffers[i+1].maxOriginalTsNs
	}
	if pos <= sealedCopyMax && len(buf) <= BufferSize {
		// nothing writes to a snapshot, so it can stand in for the array
		if snapshot == nil {
			snapshot = append([]byte(nil), buf[:pos]...)
		}
		buf, oldBuf = snapshot, buf
	} else if len(oldBuf) < BufferSize {
		oldBuf = make([]byte, BufferSize)
	}
	sbs.buffers[size-1].buf = buf
	sbs.buffers[size-1].size = pos
	sbs.buffers[size-1].startTime = startTime
	sbs.buffers[size-1].stopTime = stopTime
	sbs.buffers[size-1].startOffset = startOffset
	sbs.buffers[size-1].offset = endOffset
	sbs.buffers[size-1].snapshot = snapshot
	sbs.buffers[size-1].maxOriginalTsNs = 0
	return oldBuf
}

// evictsFor reports whether the oldest window has to go before one of incoming
// bytes is filed at now. The newest PreviousBufferCount windows always stay,
// as they do in a buffer that keeps by count.
func (sbs *SealedBuffers) evictsFor(incoming int64, now time.Time) bool {
	if len(sbs.buffers) < PreviousBufferCount {
		return false
	}
	return now.Sub(sbs.buffers[0].sealedAt) > sbs.keepFor || sbs.bytes+incoming > sbs.maxBytes
}

func (sbs *SealedBuffers) dropOldest() {
	sbs.bytes -= int64(len(sbs.buffers[0].buf))
	sbs.buffers[0] = nil // the array under the slice outlives this
	sbs.buffers = sbs.buffers[1:]
}

func (sbs *SealedBuffers) file(sealed *MemBuffer) {
	sbs.bytes += int64(len(sealed.buf))
	sbs.buffers = append(sbs.buffers, sealed)
}

func (mb *MemBuffer) locateByTs(lastReadTime time.Time) (pos int, err error) {
	lastReadTs := lastReadTime.UnixNano()
	for pos < mb.size {
		size, t, readErr := readTs(mb.buf, pos)
		if readErr != nil {
			// Return error if buffer is corrupted
			return 0, fmt.Errorf("locateByTs: buffer corruption at pos %d: %w", pos, readErr)
		}
		if t > lastReadTs {
			return pos, nil
		}
		pos += size + 4
	}
	return mb.size, nil
}

func (mb *MemBuffer) String() string {
	return fmt.Sprintf("[%v,%v] bytes:%d", mb.startTime, mb.stopTime, mb.size)
}
