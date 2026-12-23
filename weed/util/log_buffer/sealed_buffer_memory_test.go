package log_buffer

import (
	"bytes"
	"testing"
	"time"
)

func readWindow(t *testing.T, lb *LogBuffer) {
	t.Helper()
	if view := lb.currentSnapshotView(0, lb.pos); !bytes.Equal(view.Bytes(), lb.buf[:lb.pos]) {
		t.Fatal("snapshot differs from the window")
	}
}

// Brokers keep a LogBuffer per partition, and most get a few entries per flush.
func TestSmallWindowsHoldLittleMemory(t *testing.T) {
	var flushed int
	lb := NewLogBuffer("small", time.Hour, func(_ *LogBuffer, _, _ time.Time, buf []byte, _, _ int64) { flushed += len(buf) }, nil, func() {})
	defer lb.ShutdownLogBuffer()

	for i := 0; i < PreviousBufferCount+2; i++ {
		for j := 0; j < 3; j++ {
			if err := lb.AddDataToBuffer(nil, []byte{byte(i), byte(j)}, time.Now().UnixNano()); err != nil {
				t.Fatal(err)
			}
			readWindow(t, lb)
		}
		// the sealed slot keeps this array, whatever the capacity of its slice
		if got := cap(lb.curSnap); got > minSnapshotSize {
			t.Fatalf("snapshot of a window of %d bytes takes %d bytes", lb.pos, got)
		}
		window := append([]byte(nil), lb.buf[:lb.pos]...)
		lb.ForceFlush()
		sealed := lb.prevBuffers.buffers[PreviousBufferCount-1]
		if !bytes.Equal(sealed.buf[:sealed.size], window) || !bytes.Equal(sealed.sharedSnapshot(), window) {
			t.Fatalf("window %d changed when it was sealed", i)
		}
	}
	if len(lb.buf) != BufferSize {
		t.Errorf("current window has room for %d bytes, want %d", len(lb.buf), BufferSize)
	}
	held := 0
	for _, sealed := range lb.prevBuffers.buffers {
		held += cap(sealed.buf) + cap(sealed.snapshot)
	}
	if held > minSnapshotSize {
		t.Errorf("sealed windows of a few bytes hold %d bytes", held)
	}
	if flushed == 0 {
		t.Error("nothing was flushed")
	}
}

// Windows of mixed sizes take turns between a copy and the array itself.
func TestSealedWindowsKeepTheirContent(t *testing.T) {
	lb := NewLogBuffer("mixed", time.Hour, func(*LogBuffer, time.Time, time.Time, []byte, int64, int64) {}, nil, func() {})
	defer lb.ShutdownLogBuffer()

	var windows [][]byte
	for i, size := range []int{10, sealedCopyMax + 1, 20, BufferSize / 2, sealedCopyMax + 1, 30, 40, BufferSize + 1, 50, sealedCopyMax + 1} {
		if err := lb.AddDataToBuffer(nil, bytes.Repeat([]byte{byte(i + 1)}, size), time.Now().UnixNano()); err != nil {
			t.Fatal(err)
		}
		if i%2 == 0 {
			readWindow(t, lb)
		}
		windows = append(windows, append([]byte(nil), lb.buf[:lb.pos]...))
		lb.ForceFlush()
		if len(lb.buf) != BufferSize {
			t.Fatalf("window after %d has room for %d bytes, want %d", i, len(lb.buf), BufferSize)
		}
		for back := 0; back < PreviousBufferCount && back <= i; back++ {
			sealed := lb.prevBuffers.buffers[PreviousBufferCount-1-back]
			if want := windows[i-back]; !bytes.Equal(sealed.buf[:sealed.size], want) || !bytes.Equal(sealed.sharedSnapshot(), want) {
				t.Fatalf("after window %d: window %d changed", i, i-back)
			}
		}
	}
}
