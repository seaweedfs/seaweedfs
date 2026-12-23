package log_buffer

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func addAt(tb testing.TB, lb *LogBuffer, ts time.Time, payload []byte) {
	tb.Helper()
	if err := lb.AddLogEntryToBuffer(&filer_pb.LogEntry{TsNs: ts.UnixNano(), Data: payload, Key: []byte("k")}); err != nil {
		tb.Fatalf("append at %v: %v", ts, err)
	}
}

// readAfter returns the timestamps a reader positioned at sinceNs gets from
// memory, in the order it gets them.
func readAfter(tb testing.TB, lb *LogBuffer, sinceNs int64) (got []int64, err error) {
	tb.Helper()
	pos := NewMessagePosition(sinceNs, EvictionGatedOffset)
	for {
		buf, _, _, err := lb.ReadFromBuffer(pos)
		if err != nil {
			return got, err
		}
		if buf == nil {
			return got, nil
		}
		before := len(got)
		data := buf.Bytes()
		for at := 0; at+4 < len(data); {
			size, ts, err := readTs(data, at)
			if err != nil {
				tb.Fatalf("entry at %d: %v", at, err)
			}
			if ts > pos.Time.UnixNano() {
				got = append(got, ts)
			}
			at += size + 4
		}
		if len(got) == before {
			return got, nil
		}
		pos = NewMessagePosition(got[len(got)-1], EvictionGatedOffset)
	}
}

// sealedWindows returns the windows lb keeps, oldest first.
func sealedWindows(lb *LogBuffer) []*MemBuffer {
	lb.RLock()
	defer lb.RUnlock()
	return append([]*MemBuffer(nil), lb.prevBuffers.buffers...)
}

// checkBytes checks that every window holds its entries and nothing more, and
// that the buffer accounts for them.
func checkBytes(tb testing.TB, lb *LogBuffer) {
	tb.Helper()
	lb.RLock()
	defer lb.RUnlock()
	sbs := lb.prevBuffers
	var held int64
	for i, window := range sbs.buffers {
		held += int64(len(window.buf))
		if len(window.buf) != window.size {
			tb.Fatalf("window %d holds %d bytes for %d bytes of entries", i, len(window.buf), window.size)
		}
	}
	if held != sbs.bytes {
		tb.Fatalf("the windows hold %d bytes, %d are accounted for", held, sbs.bytes)
	}
}

// A buffer that seals a window every five seconds reaches back 25 seconds when
// it keeps five windows, and as long as it was asked to when it keeps by age.
func TestRetainSealedForReachesBack(t *testing.T) {
	const keepFor = 5 * time.Minute
	for _, retain := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain=%v", retain), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				lb := NewLogBuffer("reach", 5*time.Second, nil, nil, nil)
				defer lb.ShutdownLogBuffer()
				if retain {
					lb.RetainSealedFor(keepFor, 1<<20)
				}

				start := time.Now()
				var appended []int64
				shortest, most := time.Duration(time.Hour), 0
				for elapsed := time.Duration(0); elapsed < 3*keepFor; elapsed += time.Second {
					now := time.Now()
					addAt(t, lb, now, []byte("x"))
					appended = append(appended, now.UnixNano())
					if now.Sub(start) > keepFor {
						reach := now.Sub(time.Unix(0, lb.GetLastEvictedTsNs()))
						shortest = min(shortest, reach)
						most = max(most, len(sealedWindows(lb)))
					}
					time.Sleep(time.Second)
				}

				if !retain {
					if shortest > 30*time.Second {
						t.Fatalf("control: five windows of five seconds reach back %v", shortest)
					}
					return
				}
				checkBytes(t, lb)
				if shortest < keepFor {
					t.Errorf("the buffer reached back only %v at times, want %v always", shortest, keepFor)
				}
				if limit := int(keepFor/(5*time.Second)) + 2; most > limit {
					t.Errorf("up to %d windows were kept, want at most %d: older ones must go", most, limit)
				}

				// All of it can be read, and nothing before it is passed over.
				since := time.Now().Add(-keepFor).UnixNano()
				got, err := readAfter(t, lb, since)
				if err != nil {
					t.Fatalf("reading from %v back: %v", keepFor, err)
				}
				var want []int64
				for _, ts := range appended {
					if ts > since {
						want = append(want, ts)
					}
				}
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Errorf("read %d entries from %v back, want the %d appended since", len(got), keepFor, len(want))
				}
				if _, err := readAfter(t, lb, start.UnixNano()); !errors.Is(err, ResumeFromDiskError) {
					t.Errorf("a position below the evicted windows read from memory: err %v, want ResumeFromDiskError", err)
				}
			})
		})
	}
}

// Past maxBytes the oldest windows go before their time, and the newest
// PreviousBufferCount stay even when they alone hold more than that.
func TestRetainSealedForIsBounded(t *testing.T) {
	const entry = 1000
	for _, tc := range []struct {
		name     string
		maxBytes int64
	}{
		{"holds many windows", 64 << 10},
		{"holds less than the newest windows", 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lb := NewLogBuffer("bounded", time.Hour, nil, nil, nil)
			defer lb.ShutdownLogBuffer()
			lb.RetainSealedFor(time.Hour, tc.maxBytes)

			base := time.Now()
			var stops []int64 // newest entry of each sealed window
			for w := 0; w < 200; w++ {
				var ts time.Time
				for i := 0; i <= w%3; i++ {
					ts = base.Add(time.Duration(w)*time.Second + time.Duration(i)*time.Millisecond)
					addAt(t, lb, ts, make([]byte, entry))
				}
				lb.ForceFlush() // seals
				stops = append(stops, ts.UnixNano())

				checkBytes(t, lb)
				kept := len(sealedWindows(lb))
				if held := lb.prevBuffers.bytes; kept > PreviousBufferCount && held > tc.maxBytes {
					t.Fatalf("after %d seals %d windows hold %d bytes, want at most %d", w+1, kept, held, tc.maxBytes)
				}
				if want := min(w+1, PreviousBufferCount); kept < want {
					t.Fatalf("after %d seals %d windows are kept, want at least %d", w+1, kept, want)
				}
				if gone := w + 1 - kept; gone > 0 {
					if got := lb.GetLastEvictedTsNs(); got != stops[gone-1] {
						t.Fatalf("after %d seals evicted through %d, want the newest dropped window's stop %d", w+1, got, stops[gone-1])
					}
				} else if got := lb.GetLastEvictedTsNs(); got != 0 {
					t.Fatalf("after %d seals evicted through %d with every window kept", w+1, got)
				}
			}
			if kept := len(sealedWindows(lb)); tc.maxBytes > 10*entry && kept < 20 {
				t.Errorf("%d windows of at most %d bytes are kept within %d bytes", kept, 3*entry, tc.maxBytes)
			}
		})
	}
}

// One seal can push out many windows: a burst, silence, then the next event.
// The watermarks a reader's gap checks trust have to cover all of them, in both
// timestamp spaces - events of several filers do not arrive in order, so the
// newest original timestamp may sit in any of the windows that go.
func TestRetainSealedForEvictsManyWindowsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lb := NewLogBuffer("many", time.Hour, nil, nil, nil)
		defer lb.ShutdownLogBuffer()
		lb.RetainSealedFor(5*time.Minute, 1<<20)

		base := time.Now()
		seal := func(offsets ...time.Duration) {
			for _, o := range offsets {
				addAt(t, lb, base.Add(o), []byte("x"))
			}
			lb.ForceFlush()
		}
		// The second window holds the newest original timestamp of the ten.
		seal(1 * time.Second)
		seal(50 * time.Second)
		for i := 0; i < 8; i++ {
			seal(time.Duration(2+i) * time.Second)
		}
		if got := len(sealedWindows(lb)); got != 10 {
			t.Fatalf("precondition: %d windows kept, want 10", got)
		}
		stops := make([]int64, 0, 10)
		for _, window := range sealedWindows(lb) {
			stops = append(stops, window.stopTime.UnixNano())
		}
		array := lb.prevBuffers.buffers // shares the array the windows sit in

		time.Sleep(10 * time.Minute)
		addAt(t, lb, time.Now(), []byte("x"))
		lb.ForceFlush()

		// Every one of the ten is past its time; the newest three stay to make
		// PreviousBufferCount with the one just sealed.
		if got := len(sealedWindows(lb)); got != PreviousBufferCount {
			t.Fatalf("%d windows kept, want %d", got, PreviousBufferCount)
		}
		gone := 10 - (PreviousBufferCount - 1)
		if got := lb.GetLastEvictedTsNs(); got != stops[gone-1] {
			t.Errorf("evicted through %d, want %d, the stop of the newest window that went", got, stops[gone-1])
		}
		if got, want := lb.GetLastEvictedOriginalTsNs(), base.Add(50*time.Second).UnixNano(); got != want {
			t.Errorf("evicted through %d by original timestamps, want %d, the newest in any window that went", got, want)
		}
		for i := 0; i < gone; i++ {
			if array[i] != nil {
				t.Errorf("window %d is gone but still referenced: its memory stays", i)
			}
		}
		checkBytes(t, lb)
	})
}

// Readers share a sealed window's bytes with the buffer itself, without a copy
// each or one more for all of them, so those bytes must never change: not when
// the array the window was filled in takes the next windows, and not when the
// window is dropped.
func TestRetainedWindowBytesAreSharedAndStable(t *testing.T) {
	lb := NewLogBuffer("stable", time.Hour, nil, nil, nil)
	defer lb.ShutdownLogBuffer()
	lb.RetainSealedFor(time.Hour, 20<<10)

	base := time.Now()
	addAt(t, lb, base, bytes.Repeat([]byte("a"), 2000))
	since := NewMessagePosition(base.Add(-time.Second).UnixNano(), EvictionGatedOffset)
	open, _, _, err := lb.ReadFromBuffer(since) // the window while it is open
	if err != nil || open == nil {
		t.Fatalf("read the open window: %v", err)
	}
	addAt(t, lb, base.Add(time.Millisecond), bytes.Repeat([]byte("b"), 2000))
	lb.ForceFlush()

	first, _, pooled1, err1 := lb.ReadFromBuffer(since)
	second, _, pooled2, err2 := lb.ReadFromBuffer(since)
	if err1 != nil || err2 != nil || first == nil || second == nil || pooled1 || pooled2 {
		t.Fatalf("read the sealed window: %v %v, pooled %v %v", err1, err2, pooled1, pooled2)
	}
	if window := sealedWindows(lb)[0]; &first.Bytes()[0] != &second.Bytes()[0] || &first.Bytes()[0] != &window.buf[0] {
		t.Error("readers of a sealed window got copies of it")
	}
	openBefore := append([]byte(nil), open.Bytes()...)
	sealedBefore := append([]byte(nil), first.Bytes()...)

	// Enough to push the window out, through the same array.
	for i := 1; i <= 30; i++ {
		addAt(t, lb, base.Add(time.Duration(i)*time.Second), bytes.Repeat([]byte("c"), 2000))
		lb.ForceFlush()
	}
	if lb.GetLastEvictedTsNs() < base.Add(time.Millisecond).UnixNano() {
		t.Fatal("precondition: the window is still there")
	}
	if !bytes.Equal(open.Bytes(), openBefore) {
		t.Error("the bytes a reader took from the open window changed")
	}
	if !bytes.Equal(first.Bytes(), sealedBefore) {
		t.Error("the bytes a reader took from the sealed window changed")
	}
}

// An entry larger than BufferSize counts at its size, and neither the open
// window nor the ones after it stay that large.
func TestRetainSealedForCountsOversizedEntries(t *testing.T) {
	lb := NewLogBuffer("oversized", time.Hour, nil, nil, nil)
	defer lb.ShutdownLogBuffer()
	lb.RetainSealedFor(time.Hour, BufferSize)

	base := time.Now()
	for i := 0; i < 10; i++ {
		addAt(t, lb, base.Add(time.Duration(i)*time.Second), []byte("small"))
		lb.ForceFlush()
	}
	if got := len(sealedWindows(lb)); got != 10 {
		t.Fatalf("precondition: %d windows kept, want 10", got)
	}
	addAt(t, lb, base.Add(time.Minute), make([]byte, BufferSize+1))
	lb.ForceFlush()
	checkBytes(t, lb)
	if got := len(sealedWindows(lb)); got != PreviousBufferCount {
		t.Errorf("%d windows kept beside an entry above the limit, want %d", got, PreviousBufferCount)
	}
	if len(lb.buf) != BufferSize {
		t.Errorf("the open window has %d bytes after an oversized entry, want %d", len(lb.buf), BufferSize)
	}
	addAt(t, lb, base.Add(2*time.Minute), []byte("small"))
	lb.ForceFlush()
	windows := sealedWindows(lb)
	if newest := windows[len(windows)-1]; len(newest.buf) > 1000 {
		t.Errorf("the window after an oversized entry holds %d bytes", len(newest.buf))
	}
}

// Readers at every distance from the head, with windows going out under them:
// each gets every entry in order, or is told that it was overtaken.
func TestRetainSealedForConcurrentReaders(t *testing.T) {
	lb := NewLogBuffer("concurrent", time.Second, nil, nil, nil)
	defer lb.ShutdownLogBuffer()

	const (
		step    = 10 * time.Millisecond // of the entries' own time: 100 to a window
		entries = 60000
	)
	base := time.Now().Add(-24 * time.Hour).Truncate(time.Second)
	at := func(i int) time.Time { return base.Add(time.Duration(i) * step) }
	addAt(t, lb, at(0), []byte("payload"))
	lb.RetainSealedFor(time.Hour, int64(10*100*lb.pos)) // ten windows

	var written atomic.Int64
	var wg sync.WaitGroup
	var overtaken, delivered [4]int
	for r := range overtaken {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for next := 0; next < entries; {
				// Each reader lets the writer get some windows ahead of it: none,
				// seven, fourteen, twenty-one.
				for want := min(next+700*r, entries); int(written.Load()) < want; {
					time.Sleep(50 * time.Microsecond)
				}
				got, err := readAfter(t, lb, at(next-1).UnixNano())
				for _, ts := range got {
					if want := at(next).UnixNano(); ts != want {
						t.Errorf("reader %d got %d for entry %d, want %d: entries were passed over in silence", r, ts, next, want)
						return
					}
					next++
					delivered[r]++
				}
				if errors.Is(err, ResumeFromDiskError) {
					// Everything through the watermark is on disk only.
					evicted := int((lb.GetLastEvictedTsNs() - base.UnixNano()) / int64(step))
					if evicted < next {
						t.Errorf("reader %d is refused entry %d, but only those through %d are gone", r, next, evicted)
						return
					}
					next = evicted + 1
					overtaken[r]++
				} else if err != nil {
					t.Errorf("reader %d: %v", r, err)
					return
				}
			}
		}()
	}
	written.Store(1)
	for i := 1; i < entries; i++ {
		addAt(t, lb, at(i), []byte("payload"))
		written.Store(int64(i + 1))
	}
	wg.Wait()
	t.Logf("delivered %v, overtaken %v times, %d windows kept", delivered, overtaken, len(sealedWindows(lb)))
	if overtaken[3] == 0 {
		t.Error("a reader twenty-one windows behind was never told that windows had gone")
	}
	checkBytes(t, lb)
}
