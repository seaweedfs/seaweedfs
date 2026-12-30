package page_writer

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// swapRefused reports whether the pipeline's swap file is in its backoff.
func swapRefused(up *UploadPipeline) bool {
	return time.Now().UnixNano() < up.swapFile.refusedUntil.Load()
}

// unusableSwapDir is a swap directory that cannot be created: its parent is a
// file.
func unusableSwapDir(t *testing.T) string {
	t.Helper()
	notADir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notADir, nil, 0600); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(notADir, "swap")
}

// refuseSwapWrites swaps the pipeline's swap file for a read-only handle on the
// same file: writes fail and reads still work, like a full disk.
func refuseSwapWrites(t *testing.T, up *UploadPipeline) {
	t.Helper()
	readOnly, err := os.Open(up.swapFile.file.Name())
	if err != nil {
		t.Fatal(err)
	}
	if err := up.swapFile.file.Close(); err != nil {
		t.Fatal(err)
	}
	up.swapFile.file = readOnly
}

// uploads records what a pipeline uploads and replays it in modification
// order, the order the filer resolves overlapping chunks in.
type uploads struct {
	mu     sync.Mutex
	pieces []upload
}

type upload struct {
	offset int64
	tsNs   int64
	data   []byte
}

func (u *uploads) save(reader io.Reader, offset int64, size int64, tsNs int64, cleanupFn func()) {
	data, err := io.ReadAll(reader)
	if err != nil {
		panic(err)
	}
	u.mu.Lock()
	u.pieces = append(u.pieces, upload{offset: offset, tsNs: tsNs, data: data})
	u.mu.Unlock()
	cleanupFn()
}

func (u *uploads) image(size int) []byte {
	u.mu.Lock()
	pieces := append([]upload(nil), u.pieces...)
	u.mu.Unlock()
	sort.SliceStable(pieces, func(i, j int) bool { return pieces[i].tsNs < pieces[j].tsNs })
	image := make([]byte, size)
	for _, p := range pieces {
		copy(image[p.offset:], p.data)
	}
	return image
}

// uploadsIn counts the uploads within [start, stop).
func (u *uploads) uploadsIn(start, stop int64) int {
	u.mu.Lock()
	defer u.mu.Unlock()
	n := 0
	for _, p := range u.pieces {
		if p.offset >= start && p.offset < stop {
			n++
		}
	}
	return n
}

func readBack(up *UploadPipeline, off int64, size int) []byte {
	p := make([]byte, size)
	up.MaybeReadDataAt(p, off, 0)
	return p
}

// When the swap file cannot be created, SaveDataAt used to fail the write.
// It keeps the chunk in memory instead: the data reads back, uploads, and the
// write budget the chunk reserved is given back once it is uploaded.
func TestSaveDataAtKeepsDataInMemoryWhenSwapFileCannotBeCreated(t *testing.T) {
	for _, tc := range []struct {
		name       string
		accountant *WriteBufferAccountant
	}{
		{name: "no write budget"},
		{name: "write budget", accountant: NewWriteBufferAccountant(1 << 20)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			saved := &uploads{}
			up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), 1024, saved.save, 16, unusableSwapDir(t), tc.accountant)
			defer up.Shutdown()

			// A write that is not sequential is bound for the swap file.
			if n, err := up.SaveDataAt([]byte("data"), 0, false, 1); err != nil || n != 4 {
				t.Fatalf("SaveDataAt = %d, %v; want 4, nil", n, err)
			}
			if _, inMemory := up.writableChunks[0].(*MemChunk); !inMemory {
				t.Fatalf("chunk is %T, want a *MemChunk", up.writableChunks[0])
			}
			if !swapRefused(up) {
				t.Error("the refused swap file did not start the backoff")
			}
			if got := readBack(up, 0, 4); string(got) != "data" {
				t.Errorf("read back %q, want %q", got, "data")
			}
			up.FlushAll()
			if got := saved.image(4); string(got) != "data" {
				t.Errorf("uploaded %q, want %q", got, "data")
			}
			// FlushAll returns once the upload is done; the upload frees the
			// chunk, and its budget, right after.
			deadline := time.Now().Add(2 * time.Second)
			for tc.accountant.Used() != 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if used := tc.accountant.Used(); used != 0 {
				t.Errorf("write budget still holds %d bytes", used)
			}
		})
	}
}

// A swap chunk whose write fails used to make SaveDataAt report a short write.
// What the chunk holds moves into a chunk in memory, which takes the write, so
// both the earlier and the refused write read back and upload, from one chunk.
func TestSaveDataAtCarriesOnInMemoryWhenTheSwapFileRefusesAWrite(t *testing.T) {
	saved := &uploads{}
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), 1024, saved.save, 16, t.TempDir(), nil)
	defer up.Shutdown()

	if n, err := up.SaveDataAt([]byte("data"), 0, false, 1); err != nil || n != 4 {
		t.Fatalf("first write = %d, %v", n, err)
	}
	if _, swapped := up.writableChunks[0].(*SwapFileChunk); !swapped {
		t.Fatalf("first chunk is %T, want a *SwapFileChunk", up.writableChunks[0])
	}
	refuseSwapWrites(t, up)

	if n, err := up.SaveDataAt([]byte("more"), 4, false, 2); err != nil || n != 4 {
		t.Fatalf("write the swap file refuses = %d, %v; want 4, nil", n, err)
	}
	if _, inMemory := up.writableChunks[0].(*MemChunk); !inMemory {
		t.Fatalf("chunk after the refusal is %T, want a *MemChunk", up.writableChunks[0])
	}
	if got := readBack(up, 0, 8); string(got) != "datamore" {
		t.Errorf("read back %q, want %q", got, "datamore")
	}

	// Within the backoff a new chunk bound for the swap file stays in memory.
	if n, err := up.SaveDataAt([]byte("next"), 3*1024, false, 3); err != nil || n != 4 {
		t.Fatalf("write in another chunk = %d, %v", n, err)
	}
	if _, inMemory := up.writableChunks[3].(*MemChunk); !inMemory {
		t.Errorf("chunk within the backoff is %T, want a *MemChunk", up.writableChunks[3])
	}

	up.FlushAll()
	image := saved.image(3*1024 + 4)
	if got := string(image[:8]); got != "datamore" {
		t.Errorf("uploaded %q, want %q", got, "datamore")
	}
	if n := saved.uploadsIn(0, 1024); n != 1 {
		t.Errorf("chunk 0 uploaded in %d pieces, want one", n)
	}
	if got := string(image[3*1024:]); got != "next" {
		t.Errorf("uploaded %q at chunk 3, want %q", got, "next")
	}
}

// Without the swap file a file keeps only a few writable chunks in memory:
// creating one past swapRefusedWritableChunks seals another first. Every
// write still uploads.
func TestSwapRefusedWritesKeepAFewChunksInMemory(t *testing.T) {
	saved := &uploads{}
	const chunkSize, chunks = 1024, 50
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), chunkSize, saved.save, 16, unusableSwapDir(t), nil)
	defer up.Shutdown()

	want := make([]byte, chunks*chunkSize)
	for i := 0; i < chunks; i++ {
		// Out of order and part of a chunk each: no chunk completes on its own.
		index := (i * 7) % chunks
		piece := []byte(fmt.Sprintf("%02d", index))
		off := int64(index*chunkSize + 100)
		if n, err := up.SaveDataAt(piece, off, false, int64(i+1)); err != nil || n != len(piece) {
			t.Fatalf("write %d = %d, %v", i, n, err)
		}
		copy(want[off:], piece)
		up.chunksLock.Lock()
		writable := len(up.writableChunks)
		up.chunksLock.Unlock()
		if writable > swapRefusedWritableChunks {
			t.Fatalf("after write %d the file holds %d writable chunks, want at most %d", i, writable, swapRefusedWritableChunks)
		}
	}
	up.FlushAll()
	if got := saved.image(len(want)); !bytes.Equal(got, want) {
		t.Error("uploaded data differs from what was written")
	}
}

// Within the backoff a refused swap file is not tried again, even once it
// would take writes; after the backoff, chunks bound for it go there again.
func TestSwapRefusalBackoffPasses(t *testing.T) {
	saved := swapRefusalBackoff
	swapRefusalBackoff = 200 * time.Millisecond
	t.Cleanup(func() { swapRefusalBackoff = saved })

	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(2), 1024, nil, 16, t.TempDir(), nil)
	defer up.Shutdown()
	if _, err := up.SaveDataAt([]byte("data"), 0, false, 1); err != nil {
		t.Fatal(err)
	}
	refuseSwapWrites(t, up)
	if _, err := up.SaveDataAt([]byte("data"), 1024, false, 2); err != nil {
		t.Fatal(err)
	}
	if !swapRefused(up) {
		t.Fatal("the refused write did not start the backoff")
	}

	// The disk has room again, but the backoff still holds.
	writable, err := os.OpenFile(up.swapFile.file.Name(), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	up.swapFile.file.Close()
	up.swapFile.file = writable
	if _, err := up.SaveDataAt([]byte("data"), 2*1024, false, 3); err != nil {
		t.Fatal(err)
	}
	if _, inMemory := up.writableChunks[2].(*MemChunk); !inMemory {
		t.Errorf("chunk within the backoff is %T, want a *MemChunk", up.writableChunks[2])
	}

	time.Sleep(250 * time.Millisecond)
	if _, err := up.SaveDataAt([]byte("data"), 5*1024, false, 4); err != nil {
		t.Fatal(err)
	}
	if _, swapped := up.writableChunks[5].(*SwapFileChunk); !swapped {
		t.Errorf("chunk after the backoff is %T, want a *SwapFileChunk", up.writableChunks[5])
	}
}

// Writers, readers, the proactive flusher and the write-budget evictor run
// together while every swap write fails. Each writer owns its own chunks, so
// what it wrote is what must upload.
func TestSwapRefusedWritesUnderConcurrentFlushAndReads(t *testing.T) {
	saved := swapRefusalBackoff
	swapRefusalBackoff = 0 // every new swap-bound chunk tries the swap file and fails
	t.Cleanup(func() { swapRefusalBackoff = saved })

	const chunkSize, writers, chunksPerWriter, rounds = 1024, 4, 12, 6
	uploaded := &uploads{}
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(3), chunkSize, uploaded.save, 16, t.TempDir(), nil)
	defer up.Shutdown()
	// Open the swap file, then make it refuse writes.
	if _, err := up.SaveDataAt([]byte("x"), 0, false, 1); err != nil {
		t.Fatal(err)
	}
	refuseSwapWrites(t, up)

	size := writers * chunksPerWriter * chunkSize
	want := make([]byte, size)
	want[0] = 'x'
	var mu sync.Mutex
	var tsNs int64 = 1
	nextTs := func() int64 {
		mu.Lock()
		defer mu.Unlock()
		tsNs++
		return tsNs
	}

	stop := make(chan struct{})
	var background sync.WaitGroup
	background.Add(3)
	go func() {
		defer background.Done()
		p := make([]byte, chunkSize)
		for {
			select {
			case <-stop:
				return
			default:
			}
			up.MaybeReadDataAt(p, int64(len(p)), 0)
		}
	}()
	go func() {
		defer background.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			up.ProactiveFlush(time.Now().UnixNano(), 0, 0, 0, 1, false)
		}
	}()
	go func() {
		defer background.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			up.EvictOneWritableChunk(true)
			time.Sleep(time.Millisecond)
		}
	}()

	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			first := w * chunksPerWriter
			for r := 0; r < rounds; r++ {
				for c := 0; c < chunksPerWriter; c++ {
					index := first + (c*5+r)%chunksPerWriter
					off := int64(index*chunkSize + 1 + r*16)
					piece := []byte(fmt.Sprintf("w%dr%dc%02d", w, r, index))
					if n, err := up.SaveDataAt(piece, off, r%2 == 0, nextTs()); err != nil || n != len(piece) {
						t.Errorf("writer %d: write = %d, %v", w, n, err)
						return
					}
					mu.Lock()
					copy(want[off:], piece)
					mu.Unlock()
				}
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	background.Wait()
	up.FlushAll()

	if got := uploaded.image(size); !bytes.Equal(got, want) {
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("uploaded data differs first at byte %d: got %q, want %q", i, got[i], want[i])
			}
		}
	}
}

// swapReadBackProbe collects what the pipeline hands to its uploader and the
// errors the uploader meets reading it, the way a chunk upload does.
type swapReadBackProbe struct {
	mu       sync.Mutex
	uploaded map[int64][]byte
	errs     []error
}

func (p *swapReadBackProbe) save(reader io.Reader, offset int64, size int64, modifiedTsNs int64, cleanupFn func()) {
	defer cleanupFn()
	body, err := io.ReadAll(reader)
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		p.errs = append(p.errs, err)
		return
	}
	if p.uploaded == nil {
		p.uploaded = make(map[int64][]byte)
	}
	p.uploaded[offset] = body
}

// Dirty pages in the swap file were acknowledged to the writer. When they
// cannot be read back at upload time the interval must fail the upload, not
// go out short or be skipped, and the chunk must still release its budget.
func TestSwapChunkReadBackFailureFailsTheUpload(t *testing.T) {
	for _, tc := range []struct {
		name   string
		breakF func(t *testing.T, f *os.File)
	}{
		{"closed swap file", func(t *testing.T, f *os.File) {
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
		}},
		{"truncated swap file", func(t *testing.T, f *os.File) {
			if err := f.Truncate(0); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe := &swapReadBackProbe{}
			accountant := NewWriteBufferAccountant(1 << 20)
			up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(1), 1024, probe.save, 16, t.TempDir(), accountant)
			defer up.Shutdown()
			// Not sequential: the chunk goes to the swap file.
			if n, err := up.SaveDataAt([]byte("data"), 0, false, 1); err != nil || n != 4 {
				t.Fatalf("write = %d, %v", n, err)
			}
			tc.breakF(t, up.swapFile.file)
			up.FlushAll()

			probe.mu.Lock()
			defer probe.mu.Unlock()
			if len(probe.uploaded) != 0 {
				t.Errorf("uploaded %v from a swap file that cannot be read", probe.uploaded)
			}
			if len(probe.errs) != 1 {
				t.Fatalf("upload read errors = %v, want exactly one", probe.errs)
			}
			t.Logf("upload error: %v", probe.errs[0])
			waitForBudgetRelease(t, accountant)
		})
	}
}

// A swap file cut short fails only the intervals it no longer holds, and the
// upload of the first failed interval ends the chunk's save: the handle cannot
// flush cleanly anyway.
func TestSwapChunkReadBackFailureKeepsReadableIntervals(t *testing.T) {
	probe := &swapReadBackProbe{}
	accountant := NewWriteBufferAccountant(1 << 20)
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(1), 1024, probe.save, 16, t.TempDir(), accountant)
	defer up.Shutdown()
	if _, err := up.SaveDataAt([]byte("head"), 0, false, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := up.SaveDataAt([]byte("tail"), 600, false, 2); err != nil {
		t.Fatal(err)
	}
	// The chunk is slot 1 of the swap file: [1024, 2048). Cut it inside the
	// second interval.
	if err := up.swapFile.file.Truncate(1024 + 602); err != nil {
		t.Fatal(err)
	}
	up.FlushAll()

	probe.mu.Lock()
	defer probe.mu.Unlock()
	if string(probe.uploaded[0]) != "head" || len(probe.uploaded) != 1 {
		t.Errorf("uploaded %v, want only the first interval", probe.uploaded)
	}
	if len(probe.errs) != 1 || !errors.Is(probe.errs[0], io.ErrUnexpectedEOF) {
		t.Errorf("upload read errors = %v, want one unexpected EOF", probe.errs)
	}
	waitForBudgetRelease(t, accountant)
}

// The intervals after the one that cannot be read back are not uploaded
// either. Each is reported as failed, so that the handle knows every range of
// the chunk whose bytes are dropped with it.
func TestSwapChunkReadBackFailureFailsTheLaterIntervals(t *testing.T) {
	probe := &swapReadBackProbe{}
	accountant := NewWriteBufferAccountant(1 << 20)
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(1), 1024, probe.save, 16, t.TempDir(), accountant)
	defer up.Shutdown()
	if _, err := up.SaveDataAt([]byte("head"), 0, false, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := up.SaveDataAt([]byte("tail"), 600, false, 2); err != nil {
		t.Fatal(err)
	}
	// The chunk is slot 1 of the swap file: [1024, 2048). Cut it inside the
	// first interval.
	if err := up.swapFile.file.Truncate(1024 + 2); err != nil {
		t.Fatal(err)
	}
	up.FlushAll()

	probe.mu.Lock()
	defer probe.mu.Unlock()
	if len(probe.uploaded) != 0 {
		t.Errorf("uploaded %v from a chunk that cannot be read back", probe.uploaded)
	}
	if len(probe.errs) != 2 {
		t.Errorf("upload read errors = %v, want one for each interval", probe.errs)
	}
	waitForBudgetRelease(t, accountant)
}

func waitForBudgetRelease(t *testing.T, accountant *WriteBufferAccountant) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for accountant.Used() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("write budget still holds %d bytes after the failed upload", accountant.Used())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A swap chunk whose file refuses a write and cannot be read back either cannot
// move into memory: the write fails as the swap file made it fail, and the
// chunk's upload fails the flush, since the bytes it held are lost.
func TestRefusedSwapChunkThatCannotBeReadBackFailsTheWrite(t *testing.T) {
	probe := &swapReadBackProbe{}
	accountant := NewWriteBufferAccountant(1 << 20)
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), 1024, probe.save, 16, t.TempDir(), accountant)
	defer up.Shutdown()
	if n, err := up.SaveDataAt([]byte("data"), 0, false, 1); err != nil || n != 4 {
		t.Fatalf("first write = %d, %v", n, err)
	}
	if err := up.swapFile.file.Close(); err != nil {
		t.Fatal(err)
	}
	if n, err := up.SaveDataAt([]byte("more"), 4, false, 2); err == nil || n != 0 {
		t.Fatalf("write the swap file refuses and cannot give back = %d, %v; want 0 and an error", n, err)
	}
	if _, swapped := up.writableChunks[0].(*SwapFileChunk); !swapped {
		t.Fatalf("chunk after the failed write is %T, want the *SwapFileChunk still", up.writableChunks[0])
	}
	up.FlushAll()

	probe.mu.Lock()
	defer probe.mu.Unlock()
	if len(probe.errs) != 1 || len(probe.uploaded) != 0 {
		t.Errorf("upload read errors = %v, uploaded %v; want one error and nothing uploaded", probe.errs, probe.uploaded)
	}
	waitForBudgetRelease(t, accountant)
}

// The swap file takes the first half of an overwrite and refuses the rest, as
// a full copy-on-write disk can: the chunk then holds the new first half and
// the old second half. The data must upload as written whatever order the
// uploads finish in. A swap chunk sealed beside a memory chunk uploaded the old
// half under the overwrite's timestamp, and when it finished last it won the
// tie: equal timestamps resolve to the later chunk.
func TestRefusedPartialOverwriteUploadsTheNewBytes(t *testing.T) {
	saved := &uploads{}
	firstDone := make(chan struct{})
	var once sync.Once
	save := func(reader io.Reader, offset int64, size int64, tsNs int64, cleanupFn func()) {
		data, err := io.ReadAll(reader)
		if err != nil {
			panic(err)
		}
		if bytes.Contains(data, []byte("LDOL")) {
			// Old bytes finish last if anything else is uploading.
			select {
			case <-firstDone:
			case <-time.After(time.Second):
			}
		}
		saved.mu.Lock()
		saved.pieces = append(saved.pieces, upload{offset: offset, tsNs: tsNs, data: data})
		saved.mu.Unlock()
		once.Do(func() { close(firstDone) })
		cleanupFn()
	}
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), 1024, save, 16, t.TempDir(), nil)
	defer up.Shutdown()

	if _, err := up.SaveDataAt([]byte("OLDOLDOL"), 0, false, 1); err != nil {
		t.Fatal(err)
	}
	// The overwrite: the swap file takes its first half, then refuses it.
	if _, err := up.SaveDataAt([]byte("NEW!"), 0, false, 2); err != nil {
		t.Fatal(err)
	}
	refuseSwapWrites(t, up)
	if n, err := up.SaveDataAt([]byte("NEW!NEW!"), 0, false, 2); err != nil || n != 8 {
		t.Fatalf("overwrite the swap file refuses = %d, %v; want 8, nil", n, err)
	}
	if got := readBack(up, 0, 8); string(got) != "NEW!NEW!" {
		t.Errorf("read back %q, want %q", got, "NEW!NEW!")
	}
	up.FlushAll()
	if got := saved.image(8); string(got) != "NEW!NEW!" {
		t.Errorf("uploaded %q, want %q", got, "NEW!NEW!")
	}
}

// The bytes a refused swap chunk held stay readable until they upload, even
// once the index is sealed again. A swap chunk sealed beside a memory chunk was
// replaced in the sealed slot by the memory chunk's seal, and reads of what only
// it held found nothing until its upload finished.
func TestReadsSeeARefusedSwapChunkUntilItUploads(t *testing.T) {
	saved := &uploads{}
	release := make(chan struct{})
	save := func(reader io.Reader, offset int64, size int64, tsNs int64, cleanupFn func()) {
		<-release
		saved.save(reader, offset, size, tsNs, cleanupFn)
	}
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), 1024, save, 16, t.TempDir(), nil)
	defer up.Shutdown()
	releaseUploads := sync.OnceFunc(func() { close(release) })
	defer releaseUploads()

	if _, err := up.SaveDataAt([]byte("data"), 0, false, 1); err != nil {
		t.Fatal(err)
	}
	refuseSwapWrites(t, up)
	if n, err := up.SaveDataAt([]byte("more"), 4, false, 2); err != nil || n != 4 {
		t.Fatalf("write the swap file refuses = %d, %v; want 4, nil", n, err)
	}
	// Nothing has uploaded yet, and the index is sealed again.
	if !up.EvictOneWritableChunk(true) {
		t.Fatal("no writable chunk to seal")
	}
	if got := readBack(up, 0, 8); string(got) != "datamore" {
		t.Errorf("read back %q before the uploads finished, want %q", got, "datamore")
	}
	releaseUploads()
	up.FlushAll()
	if got := saved.image(8); string(got) != "datamore" {
		t.Errorf("uploaded %q, want %q", got, "datamore")
	}
}

// settledMemChunkCount waits for the memory chunks of earlier tests to be
// freed, which their uploads do just after FlushAll returns.
func settledMemChunkCount(t *testing.T) int64 {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	last := atomic.LoadInt64(&memChunkCounter)
	for time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
		now := atomic.LoadInt64(&memChunkCounter)
		if now == last {
			return now
		}
		last = now
	}
	return last
}

// Without a swap file, files keep chunks in memory only up to the ceiling all
// files share. Past it a file with a chunk of its own seals that chunk for the
// new one, and a file with none fails the write as the refused swap file did,
// instead of memory growing with the number of open files.
func TestSwapRefusedChunksStayUnderTheSharedMemoryCeiling(t *testing.T) {
	const chunkSize = 1024
	base := settledMemChunkCount(t)
	limit := int(base/4) + 2 // the ceiling is 4 * limit, at least 8 above base
	ceiling := int64(4 * limit)
	room := int(ceiling - base)

	var files []*UploadPipeline
	defer func() {
		for _, up := range files {
			up.Shutdown()
		}
	}()
	for i := 0; i < room+3; i++ {
		up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), chunkSize, nil, limit, unusableSwapDir(t), nil)
		files = append(files, up)
		// Part of a chunk: it does not complete, so nothing seals it.
		n, err := up.SaveDataAt([]byte("x"), 100, false, int64(i+1))
		if i < room && (err != nil || n != 1) {
			t.Fatalf("file %d of %d below the ceiling: write = %d, %v", i, room, n, err)
		}
		if i >= room && (err == nil || n != 0) {
			t.Fatalf("file %d with nothing to seal past the ceiling: write = %d, %v; want 0 and an error", i, n, err)
		}
	}
	if got := atomic.LoadInt64(&memChunkCounter); got > ceiling {
		t.Errorf("%d memory chunks, want at most the ceiling of %d", got, ceiling)
	}
	// Nor does a swap chunk that refuses a write move into memory past it.
	swapped := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), chunkSize, nil, limit, t.TempDir(), nil)
	files = append(files, swapped)
	if n, err := swapped.SaveDataAt([]byte("data"), 0, false, 1); err != nil || n != 4 {
		t.Fatalf("write to the swap file = %d, %v", n, err)
	}
	refuseSwapWrites(t, swapped)
	before := atomic.LoadInt64(&memChunkCounter)
	if n, err := swapped.SaveDataAt([]byte("more"), 4, false, 2); err == nil || n != 0 {
		t.Errorf("past the ceiling, a write the swap file refuses = %d, %v; want 0 and an error", n, err)
	}
	if got := atomic.LoadInt64(&memChunkCounter); got != before {
		t.Errorf("memory chunks went from %d to %d past the ceiling", before, got)
	}
	// That swap chunk is now the file's only chunk. Sealing it would free no
	// memory, so a write at another index fails too.
	if n, err := swapped.SaveDataAt([]byte("next"), 5*chunkSize, false, 3); err == nil || n != 0 {
		t.Errorf("past the ceiling with only a swap chunk to seal: write = %d, %v; want 0 and an error", n, err)
	}
	if got := atomic.LoadInt64(&memChunkCounter); got != before {
		t.Errorf("memory chunks went from %d to %d after sealing a swap chunk", before, got)
	}
	// A file with a chunk of its own carries on: it seals that one.
	if n, err := files[0].SaveDataAt([]byte("y"), 5*chunkSize+100, false, 1000); err != nil || n != 1 {
		t.Errorf("past the ceiling, a file with a chunk to seal: write = %d, %v", n, err)
	}
}

// Writers of one file stay within swapRefusedWritableChunks together. A seal
// releases the lock, another writer may create a chunk meanwhile, and the
// count is checked again before a chunk is created.
func TestSwapRefusedWritersShareThePerFileBound(t *testing.T) {
	const chunkSize, writers, chunksEach = 1024, 4, 50
	// A high limit keeps the shared ceiling out of the way.
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(2), chunkSize, nil, 64, unusableSwapDir(t), nil)
	defer up.Shutdown()
	var over atomic.Int32
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < chunksEach; i++ {
				off := int64(w*chunksEach+i)*chunkSize + 100
				if n, err := up.SaveDataAt([]byte("x"), off, false, int64(w*chunksEach+i+1)); err != nil || n != 1 {
					t.Errorf("writer %d: write = %d, %v", w, n, err)
					return
				}
				up.chunksLock.Lock()
				if len(up.writableChunks) > swapRefusedWritableChunks {
					over.Add(1)
				}
				up.chunksLock.Unlock()
			}
		}(w)
	}
	wg.Wait()
	if n := over.Load(); n > 0 {
		t.Errorf("the file held more than %d writable chunks %d times", swapRefusedWritableChunks, n)
	}
}

// Both bounds at once. At the shared ceiling a file seals one of its memory
// chunks to make room for a new one, and that seal releases the lock. Here the
// seal waits for the only upload slot while memory frees up and another writer
// brings the file back to swapRefusedWritableChunks. The per-file count must be
// checked again once the seal returns.
func TestSwapRefusedSealForTheCeilingRechecksThePerFileBound(t *testing.T) {
	const chunkSize = 1024
	base := settledMemChunkCount(t)
	// The ceiling, 4 * limit, leaves room for the file's chunks and two more.
	limit := int((base+swapRefusedWritableChunks+2)/4) + 1
	ceiling := int64(4 * limit)
	var others []*UploadPipeline
	defer func() {
		for _, other := range others {
			other.Shutdown()
		}
	}()
	for i := int64(0); i < ceiling-base-swapRefusedWritableChunks; i++ {
		other := NewUploadPipeline(util.NewLimitedConcurrentExecutor(1), chunkSize, nil, limit, unusableSwapDir(t), nil)
		others = append(others, other)
		if _, err := other.SaveDataAt([]byte("x"), 100, false, 1); err != nil {
			t.Fatalf("other file %d: %v", i, err)
		}
	}

	gate := make(chan struct{})
	openGate := sync.OnceFunc(func() { close(gate) })
	defer openGate()
	save := func(reader io.Reader, offset int64, size int64, tsNs int64, cleanupFn func()) {
		<-gate
		cleanupFn()
	}
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(1), chunkSize, save, limit, unusableSwapDir(t), nil)
	defer up.Shutdown()
	writable := func() int {
		up.chunksLock.Lock()
		defer up.chunksLock.Unlock()
		return len(up.writableChunks)
	}
	next := int64(0)
	write := func() {
		t.Helper()
		next++
		if n, err := up.SaveDataAt([]byte("x"), next*chunkSize+100, false, next); err != nil || n != 1 {
			t.Fatalf("write %d = %d, %v", next, n, err)
		}
	}
	for writable() < swapRefusedWritableChunks {
		write()
	}
	if got := atomic.LoadInt64(&memChunkCounter); got < ceiling {
		t.Fatalf("%d memory chunks, want the ceiling of %d", got, ceiling)
	}
	// An upload holds the only slot.
	if !up.EvictOneWritableChunk(true) {
		t.Fatal("no chunk to seal")
	}
	// A write at the ceiling seals one more chunk and waits for the slot.
	sealing := make(chan error, 1)
	go func() {
		_, err := up.SaveDataAt([]byte("x"), 1000*chunkSize+100, false, 1000)
		sealing <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for writable() != swapRefusedWritableChunks-2 {
		if time.Now().After(deadline) {
			t.Fatalf("the write did not seal a chunk: %d writable", writable())
		}
		time.Sleep(time.Millisecond)
	}
	// Meanwhile memory frees up, and the file is written back to the bound.
	for writable() < swapRefusedWritableChunks {
		others[len(others)-1].Shutdown()
		others = others[:len(others)-1]
		write()
	}
	openGate()
	if err := <-sealing; err != nil {
		t.Fatalf("the write that sealed for the ceiling: %v", err)
	}
	if n := writable(); n > swapRefusedWritableChunks {
		t.Errorf("the file holds %d writable chunks, want at most %d", n, swapRefusedWritableChunks)
	}
}

// At the shared ceiling, a swap chunk created for a write that the swap file
// then refuses cannot move into memory. It holds nothing, so it is dropped.
// Otherwise empty chunks pile up against the file's bound, and a later write
// finds nothing to seal.
func TestRefusedEmptySwapChunksAreDroppedAtTheCeiling(t *testing.T) {
	const chunkSize = 1024
	saved := swapRefusalBackoff
	swapRefusalBackoff = 0 // every write tries the swap file again
	t.Cleanup(func() { swapRefusalBackoff = saved })
	base := settledMemChunkCount(t)
	limit := int(base/4) + 2
	ceiling := int64(4 * limit)
	var others []*UploadPipeline
	shutdownOthers := func() {
		for _, other := range others {
			other.Shutdown()
		}
		others = nil
	}
	defer shutdownOthers()
	for atomic.LoadInt64(&memChunkCounter) < ceiling {
		other := NewUploadPipeline(util.NewLimitedConcurrentExecutor(1), chunkSize, nil, limit, unusableSwapDir(t), nil)
		others = append(others, other)
		if _, err := other.SaveDataAt([]byte("x"), 100, false, 1); err != nil {
			t.Fatalf("other file %d: %v", len(others), err)
		}
	}

	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), chunkSize, nil, limit, t.TempDir(), nil)
	defer up.Shutdown()
	if _, err := up.SaveDataAt([]byte("data"), 0, false, 1); err != nil {
		t.Fatal(err)
	}
	refuseSwapWrites(t, up)
	for i := 1; i <= swapRefusedWritableChunks; i++ {
		if n, err := up.SaveDataAt([]byte("x"), int64(i)*chunkSize, false, int64(i+1)); err == nil || n != 0 {
			t.Fatalf("refused write %d at the ceiling = %d, %v; want 0 and an error", i, n, err)
		}
	}
	if n := emptyWritableChunks(up); n != 0 {
		t.Fatalf("the refused writes left %d empty writable chunks, want none", n)
	}

	// Once memory frees up, the file writes again, within its bound.
	shutdownOthers()
	for i := 1; i <= 2*swapRefusedWritableChunks; i++ {
		if n, err := up.SaveDataAt([]byte("x"), int64(100+i)*chunkSize, false, int64(100+i)); err != nil || n != 1 {
			t.Fatalf("write %d after memory freed up = %d, %v", i, n, err)
		}
		if n := writableCount(up); n > swapRefusedWritableChunks {
			t.Fatalf("the file holds %d writable chunks, want at most %d", n, swapRefusedWritableChunks)
		}
	}
}

func writableCount(up *UploadPipeline) int {
	up.chunksLock.Lock()
	defer up.chunksLock.Unlock()
	return len(up.writableChunks)
}

func emptyWritableChunks(up *UploadPipeline) int {
	up.chunksLock.Lock()
	defer up.chunksLock.Unlock()
	n := 0
	for _, chunk := range up.writableChunks {
		if chunk.WrittenSize() == 0 {
			n++
		}
	}
	return n
}

// At the shared ceiling, a file whose swap file refuses a write into its swap
// chunk seals one of its own memory chunks and moves the swap chunk into
// memory, as it does for a new chunk, instead of failing the write.
func TestRefusedSwapChunkAtTheCeilingSealsAMemoryChunkOfItsFile(t *testing.T) {
	const chunkSize = 1024
	base := settledMemChunkCount(t)
	limit := int(base/4) + 2
	ceiling := int64(4 * limit)
	var saved uploads
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), chunkSize, saved.save, limit, t.TempDir(), nil)
	defer up.Shutdown()
	if _, err := up.SaveDataAt([]byte("data"), 0, false, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := up.SaveDataAt([]byte("m"), chunkSize, true, 2); err != nil {
		t.Fatal(err)
	}
	if !isMemChunk(up.writableChunks[1]) {
		t.Fatalf("sequential chunk is %T, want a *MemChunk", up.writableChunks[1])
	}
	var others []*UploadPipeline
	defer func() {
		for _, other := range others {
			other.Shutdown()
		}
	}()
	for atomic.LoadInt64(&memChunkCounter) < ceiling {
		other := NewUploadPipeline(util.NewLimitedConcurrentExecutor(1), chunkSize, nil, limit, unusableSwapDir(t), nil)
		others = append(others, other)
		if _, err := other.SaveDataAt([]byte("x"), 100, false, 1); err != nil {
			t.Fatalf("other file %d: %v", len(others), err)
		}
	}

	refuseSwapWrites(t, up)
	if n, err := up.SaveDataAt([]byte("more"), 4, false, 3); err != nil || n != 4 {
		t.Fatalf("write the swap file refuses at the ceiling = %d, %v; want 4, nil", n, err)
	}
	if !isMemChunk(up.writableChunks[0]) {
		t.Errorf("chunk 0 is %T, want a *MemChunk", up.writableChunks[0])
	}
	up.FlushAll()
	want := append([]byte("datamore"), make([]byte, chunkSize-8)...)
	want = append(want, 'm')
	if got := saved.image(chunkSize + 1); !bytes.Equal(got, want) {
		t.Errorf("uploaded %q, want %q", got, want)
	}
}

// A file that filled its swap file with more chunks than it keeps in memory
// seals one of them before a refused swap chunk moves into memory, so it
// stays within swapRefusedWritableChunks.
func TestRefusedSwapChunkMovesWithinThePerFileBound(t *testing.T) {
	const chunkSize = 1024
	var saved uploads
	// A high limit keeps the per-pipeline cap and the shared ceiling out of the way.
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), chunkSize, saved.save, 64, t.TempDir(), nil)
	defer up.Shutdown()
	for i := 0; i < swapRefusedWritableChunks; i++ {
		if _, err := up.SaveDataAt([]byte("x"), int64(i)*chunkSize, false, int64(i+1)); err != nil {
			t.Fatal(err)
		}
	}
	refuseSwapWrites(t, up)
	off := int64(swapRefusedWritableChunks) * chunkSize
	if n, err := up.SaveDataAt([]byte("y"), off, false, 100); err != nil || n != 1 {
		t.Fatalf("write the swap file refuses = %d, %v; want 1, nil", n, err)
	}
	if n := writableCount(up); n > swapRefusedWritableChunks {
		t.Errorf("the file holds %d writable chunks, want at most %d", n, swapRefusedWritableChunks)
	}
	up.FlushAll()
	want := make([]byte, off+1)
	for i := 0; i < swapRefusedWritableChunks; i++ {
		want[int64(i)*chunkSize] = 'x'
	}
	want[off] = 'y'
	if got := saved.image(int(off + 1)); !bytes.Equal(got, want) {
		t.Error("uploaded data differs from what was written")
	}
}
