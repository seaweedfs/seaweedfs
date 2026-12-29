package page_writer

import (
	"bytes"
	"cmp"
	"fmt"
	"io"
	"math/rand"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// storedInterval is an interval an upload stored and attached to the file.
type storedInterval struct {
	off  int64
	data []byte
	tsNs int64
}

// storedFile collects what uploads attach, as the file's chunk list does.
type storedFile struct {
	mu        sync.Mutex
	intervals []storedInterval
}

func (s *storedFile) attach(off int64, data []byte, tsNs int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.intervals = append(s.intervals, storedInterval{off, data, tsNs})
}

// readAsMount reads [off, off+size) as the mount does: the stored intervals,
// the latest written on top, then the pipeline's dirty pages over them, all
// under the pipeline's read lock of the range.
func readAsMount(up *UploadPipeline, stored *storedFile, off int64, size int) ([]byte, error) {
	p := make([]byte, size)
	stop := off + int64(size)
	up.LockForRead(off, stop)
	defer up.UnlockForRead(off, stop)

	var intervals []storedInterval
	stored.mu.Lock()
	for _, s := range stored.intervals {
		if s.off < stop && off < s.off+int64(len(s.data)) {
			intervals = append(intervals, s)
		}
	}
	stored.mu.Unlock()
	sort.SliceStable(intervals, func(i, j int) bool { return intervals[i].tsNs < intervals[j].tsNs })
	for _, s := range intervals {
		lo, hi := max(s.off, off), min(s.off+int64(len(s.data)), stop)
		if lo < hi {
			copy(p[lo-off:hi-off], s.data[lo-s.off:hi-s.off])
		}
	}

	if _, err := up.MaybeReadDataAt(p, off, 0); err != nil {
		return nil, err
	}
	return p, nil
}

// gatedSave parks the upload of the interval starting at each offset until
// the test opens that offset's gate, then attaches it.
type gatedSave struct {
	stored  storedFile
	mu      sync.Mutex
	gates   map[int64]chan struct{}
	opened  map[int64]bool
	started chan int64
}

func newGatedSave(t *testing.T, offsets ...int64) *gatedSave {
	g := &gatedSave{
		gates:   make(map[int64]chan struct{}),
		opened:  make(map[int64]bool),
		started: make(chan int64, len(offsets)),
	}
	for _, off := range offsets {
		g.gates[off] = make(chan struct{})
	}
	// a failing test must not leave uploads parked
	t.Cleanup(func() {
		for _, off := range offsets {
			g.open(off)
		}
	})
	return g
}

func (g *gatedSave) save(reader io.Reader, offset int64, size int64, modifiedTsNs int64, cleanupFn func()) {
	defer cleanupFn()
	data, _ := io.ReadAll(reader)
	g.mu.Lock()
	gate := g.gates[offset]
	g.mu.Unlock()
	g.started <- offset
	<-gate
	g.stored.attach(offset, data, modifiedTsNs)
}

func (g *gatedSave) open(offset int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.opened[offset] {
		g.opened[offset] = true
		close(g.gates[offset])
	}
}

func (g *gatedSave) waitStarted(t *testing.T, offset int64) {
	t.Helper()
	select {
	case got := <-g.started:
		if got != offset {
			t.Fatalf("upload of offset %d started, want %d", got, offset)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("upload of offset %d never started", offset)
	}
}

func sealIndex0(up *UploadPipeline) {
	up.chunksLock.Lock()
	up.moveToSealed(up.writableChunks[0], 0)
	up.chunksLock.Unlock()
}

func sealedAt0(up *UploadPipeline) int {
	up.chunksLock.Lock()
	defer up.chunksLock.Unlock()
	return len(up.sealedChunks[0])
}

func waitSealedAt0(t *testing.T, up *UploadPipeline, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for sealedAt0(up) != want {
		if time.Now().After(deadline) {
			t.Fatalf("index 0 holds %d sealed chunks, want %d", sealedAt0(up), want)
		}
		time.Sleep(time.Millisecond)
	}
}

func checkChunkKind(t *testing.T, up *UploadPipeline, inMemory bool) {
	t.Helper()
	up.chunksLock.Lock()
	chunk := up.writableChunks[0]
	up.chunksLock.Unlock()
	if _, isMem := chunk.(*MemChunk); isMem != inMemory {
		t.Fatalf("writable chunk is %T, want in memory = %v", chunk, inMemory)
	}
}

func checkRead(t *testing.T, up *UploadPipeline, saver *gatedSave, want []byte) {
	t.Helper()
	got, err := readAsMount(up, &saver.stored, 0, len(want))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("read %q, want %q", got, want)
	}
}

// A chunk sealed while an earlier chunk of the same index still uploads must
// not hide the earlier chunk's bytes: they are attached to the file only when
// that upload is done, and until then the read finds them nowhere else.
func TestMaybeReadDataAt_ReadsChunkSealedBeforeAnUploadingOne(t *testing.T) {
	saver := newGatedSave(t, 0, 100)
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), 2*1024*1024, saver.save, 16, "", nil)
	defer up.Shutdown()

	first := bytes.Repeat([]byte{'a'}, 100)
	second := bytes.Repeat([]byte{'b'}, 100)
	want := append(append([]byte{}, first...), second...)

	up.SaveDataAt(first, 0, true, 1)
	sealIndex0(up)
	saver.waitStarted(t, 0)
	up.SaveDataAt(second, 100, true, 2)
	sealIndex0(up)
	saver.waitStarted(t, 100)

	checkRead(t, up, saver, want)

	// the later upload finishing first leaves the earlier chunk readable
	saver.open(100)
	waitSealedAt0(t, up, 1)
	checkRead(t, up, saver, want)

	saver.open(0)
	waitSealedAt0(t, up, 0)
	checkRead(t, up, saver, want)
}

// What was written is not stored while it waits in a chunk to be filled, nor while
// the chunk uploads.
func TestEachUnstored(t *testing.T) {
	for name, swapDir := range map[string]string{"memory": "", "swap": t.TempDir()} {
		t.Run(name, func(t *testing.T) {
			saver := newGatedSave(t, 100, 200)
			up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), 100, saver.save, 16, swapDir, nil)
			defer up.Shutdown()
			sequential := swapDir == ""
			check := func(want ...fileRange) {
				t.Helper()
				var got []fileRange
				deadline := time.Now().Add(5 * time.Second)
				for {
					got = got[:0]
					up.EachUnstored(func(start, stop int64) { got = append(got, fileRange{start, stop}) })
					slices.SortFunc(got, func(a, b fileRange) int { return cmp.Compare(a.start, b.start) })
					if slices.Equal(got, want) {
						return
					}
					if time.Now().After(deadline) {
						t.Fatalf("unstored %v, want %v", got, want)
					}
					time.Sleep(time.Millisecond)
				}
			}
			check()
			up.SaveDataAt(make([]byte, 10), 10, sequential, 1)
			up.SaveDataAt(make([]byte, 20), 30, sequential, 2)
			check(fileRange{10, 20}, fileRange{30, 50})
			up.SaveDataAt(make([]byte, 100), 100, sequential, 3)
			saver.waitStarted(t, 100)
			up.SaveDataAt(make([]byte, 100), 200, sequential, 4)
			saver.waitStarted(t, 200)
			check(fileRange{10, 20}, fileRange{30, 50}, fileRange{100, 200}, fileRange{200, 300})
			saver.open(200)
			check(fileRange{10, 20}, fileRange{30, 50}, fileRange{100, 200})
			saver.open(100)
			check(fileRange{10, 20}, fileRange{30, 50})
		})
	}
}

// Bytes written again after a seal come from the later chunk, also once the
// later chunk's upload is done while the earlier one still uploads: the
// earlier chunk must not lay its older copy over the stored newer one. Both
// memory and swap chunks.
func TestMaybeReadDataAt_LaterSealWinsOverlap(t *testing.T) {
	t.Run("memory", func(t *testing.T) { testLaterSealWinsOverlap(t, true, "") })
	t.Run("swap", func(t *testing.T) { testLaterSealWinsOverlap(t, false, t.TempDir()) })
}

func testLaterSealWinsOverlap(t *testing.T, inMemory bool, swapDir string) {
	saver := newGatedSave(t, 0, 25)
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), 2*1024*1024, saver.save, 16, swapDir, nil)
	defer up.Shutdown()

	up.SaveDataAt(bytes.Repeat([]byte{'a'}, 100), 0, inMemory, 1)
	checkChunkKind(t, up, inMemory)
	sealIndex0(up)
	saver.waitStarted(t, 0)
	up.SaveDataAt(bytes.Repeat([]byte{'b'}, 50), 25, inMemory, 2)
	checkChunkKind(t, up, inMemory)
	sealIndex0(up)
	saver.waitStarted(t, 25)

	want := append(append(bytes.Repeat([]byte{'a'}, 25), bytes.Repeat([]byte{'b'}, 50)...), bytes.Repeat([]byte{'a'}, 25)...)
	checkRead(t, up, saver, want)

	saver.open(25)
	waitSealedAt0(t, up, 1)
	checkRead(t, up, saver, want)

	saver.open(0)
	waitSealedAt0(t, up, 0)
	checkRead(t, up, saver, want)
}

// Three seals of one index, each writing part of the one before again, with
// the uploads finishing newest first: every read shows the latest version of
// every byte, and each earlier chunk keeps the edges nobody wrote after it.
func TestMaybeReadDataAt_ThreeSealsFinishingNewestFirst(t *testing.T) {
	saver := newGatedSave(t, 0, 20, 40)
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), 2*1024*1024, saver.save, 16, "", nil)
	defer up.Shutdown()

	up.SaveDataAt(bytes.Repeat([]byte{'a'}, 100), 0, true, 1)
	sealIndex0(up)
	saver.waitStarted(t, 0)
	up.SaveDataAt(bytes.Repeat([]byte{'b'}, 40), 20, true, 2)
	sealIndex0(up)
	saver.waitStarted(t, 20)
	up.SaveDataAt(bytes.Repeat([]byte{'c'}, 40), 40, true, 3)
	sealIndex0(up)
	saver.waitStarted(t, 40)

	want := []byte(strings.Repeat("a", 20) + strings.Repeat("b", 20) + strings.Repeat("c", 40) + strings.Repeat("a", 20))
	checkRead(t, up, saver, want)
	for i, off := range []int64{40, 20, 0} {
		saver.open(off)
		waitSealedAt0(t, up, 2-i)
		checkRead(t, up, saver, want)
	}
}

// A read that reaches past an earlier swap chunk's masked bytes does not read
// those: the stored copy has them, and the swap file may no longer hold them.
func TestMaybeReadDataAt_DoesNotReadMaskedBytes(t *testing.T) {
	saver := newGatedSave(t, 10, 0)
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), 2*1024*1024, saver.save, 16, t.TempDir(), nil)
	defer up.Shutdown()

	up.SaveDataAt(bytes.Repeat([]byte{'a'}, 90), 10, false, 1)
	checkChunkKind(t, up, false)
	sealIndex0(up)
	saver.waitStarted(t, 10)
	up.SaveDataAt(bytes.Repeat([]byte{'b'}, 100), 0, true, 2)
	checkChunkKind(t, up, true)
	sealIndex0(up)
	saver.waitStarted(t, 0)
	saver.open(0)
	waitSealedAt0(t, up, 1)

	// every byte of the earlier chunk is masked now: make them unreadable
	if err := up.swapFile.file.Truncate(0); err != nil {
		t.Fatal(err)
	}
	checkRead(t, up, saver, append(bytes.Repeat([]byte{'b'}, 100), 0))
}

// A chunk whose upload is done frees its buffer, and the write budget it
// holds, even while an earlier chunk of its index still uploads: what keeps
// memory bounded is that every finished upload gives back what it sealed.
func TestMoveToSealed_LaterUploadFreesItsChunkFirst(t *testing.T) {
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(2), 2*1024*1024, nil, 16, "", nil)
	defer up.Shutdown()

	first, second := newGatedChunk(), newGatedChunk()
	t.Cleanup(func() {
		select {
		case <-first.gate:
		default:
			close(first.gate)
		}
	})
	up.chunksLock.Lock()
	up.moveToSealed(first, 0)
	up.moveToSealed(second, 0)
	up.chunksLock.Unlock()

	close(second.gate)
	waitForFree(t, second)
	if got := first.freeCount.Load(); got != 0 {
		t.Fatalf("the earlier chunk was freed %d times while it uploads", got)
	}
	up.chunksLock.Lock()
	indexed := up.sealedChunks[0]
	up.chunksLock.Unlock()
	if len(indexed) != 1 || indexed[0].chunk != first {
		t.Fatalf("index 0 should hold only the earlier chunk, got %v", indexed)
	}

	close(first.gate)
	waitForFree(t, first)
	if got := second.freeCount.Load(); got != 1 {
		t.Errorf("the later chunk was freed %d times, want 1", got)
	}
	if got := first.freeCount.Load(); got != 1 {
		t.Errorf("the earlier chunk was freed %d times, want 1", got)
	}
}

// A reader sees every byte the writer was acknowledged, the latest version of
// bytes written again included, while the same index is sealed again before
// its earlier upload is done and uploads finish out of order. Writes and reads
// exclude each other as the mount's handle lock makes them; seals and uploads
// run beside both.
func TestReadWhileAppendSeesEveryAcknowledgedByte(t *testing.T) {
	const chunkSize = 64 * 1024
	const total = 8 * chunkSize

	var stored storedFile
	save := func(reader io.Reader, offset int64, size int64, modifiedTsNs int64, cleanupFn func()) {
		defer cleanupFn()
		data, err := io.ReadAll(reader)
		if err != nil {
			t.Errorf("read upload: %v", err)
			return
		}
		time.Sleep(time.Duration(rand.Intn(4000)) * time.Microsecond)
		stored.attach(offset, data, modifiedTsNs)
	}
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(16), chunkSize, save, 16, "", nil)
	defer up.Shutdown()

	var handle sync.RWMutex
	want := make([]byte, total)
	var frontier int64 // guarded by handle
	stop := make(chan struct{})
	writerDone := make(chan struct{})
	var wg sync.WaitGroup

	go func() { // appends, sometimes writing again the latest bytes
		defer close(writerDone)
		generation := 0
		var lastTsNs int64
		for {
			handle.Lock()
			if frontier >= total {
				handle.Unlock()
				return
			}
			var off int64
			var p []byte
			if frontier > 0 && rand.Intn(4) == 0 {
				chunkStart := (frontier - 1) / chunkSize * chunkSize
				lo := max(chunkStart, frontier-512)
				off = lo + rand.Int63n(frontier-lo)
				p = make([]byte, min(1+rand.Int63n(64), frontier-off))
				generation++
			} else {
				// a write stays within one chunk, as the mount splits them
				off = frontier
				p = make([]byte, min(int64(20+rand.Intn(60)), chunkSize-frontier%chunkSize))
			}
			for i := range p {
				p[i] = byte((int(off)+i+7*generation)%251) + 1
			}
			// strictly increasing, so the stored copies of a range order as written
			tsNs := max(time.Now().UnixNano(), lastTsNs+1)
			lastTsNs = tsNs
			if _, err := up.SaveDataAt(p, off, true, tsNs); err != nil {
				handle.Unlock()
				t.Errorf("write: %v", err)
				return
			}
			copy(want[off:], p)
			frontier = max(frontier, off+int64(len(p)))
			handle.Unlock()
			if rand.Intn(8) == 0 {
				time.Sleep(time.Duration(rand.Intn(300)) * time.Microsecond)
			}
		}
	}()
	wg.Add(2)
	go func() { // seals nobody waits for, as the proactive flusher's
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			up.ProactiveFlush(time.Now().UnixNano(), 0, 0, 0, 0, false)
			time.Sleep(time.Duration(rand.Intn(500)) * time.Microsecond)
		}
	}()
	go func() { // fsync / close
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			up.FlushAll()
			time.Sleep(time.Duration(rand.Intn(3000)) * time.Microsecond)
		}
	}()

	deadline := time.Now().Add(time.Minute)
	reads := 0
read:
	for {
		select {
		case <-writerDone:
			break read
		default:
		}
		if time.Now().After(deadline) {
			t.Error("the writer did not finish within a minute")
			break
		}
		handle.RLock()
		end := frontier
		if end == 0 {
			handle.RUnlock()
			time.Sleep(100 * time.Microsecond)
			continue
		}
		start := (end - 1) / chunkSize * chunkSize
		got, err := readAsMount(up, &stored, start, int(end-start))
		expected := append([]byte(nil), want[start:end]...)
		handle.RUnlock()
		reads++
		if err != nil {
			t.Errorf("read %d: %v", reads, err)
			break
		}
		if i := firstDifference(got, expected); i >= 0 {
			t.Errorf("read %d: byte at %d is %d, want %d (acknowledged up to %d)", reads, start+int64(i), got[i], expected[i], end)
			break
		}
	}
	close(stop)
	select {
	case <-writerDone:
	case <-time.After(30 * time.Second):
		t.Fatal("the writer is stuck")
	}
	wg.Wait()
	up.FlushAll()
	t.Logf("%d reads", reads)
}

func firstDifference(a, b []byte) int {
	if len(a) != len(b) {
		panic(fmt.Sprintf("lengths differ: %d and %d", len(a), len(b)))
	}
	for i := range a {
		if a[i] != b[i] {
			return i
		}
	}
	return -1
}
