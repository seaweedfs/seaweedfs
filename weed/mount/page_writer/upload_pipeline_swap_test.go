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
// The chunk is sealed with what it holds and the data goes into memory, so
// both the earlier and the refused write read back and upload.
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
	// The sealed swap chunk leaves the dirty pages once uploaded, so only the
	// part in memory is certain to read back from here; the uploads below
	// carry both.
	if got := readBack(up, 4, 4); string(got) != "more" {
		t.Errorf("read back %q, want %q", got, "more")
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
			up.EvictOneWritableChunk()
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

// A swap chunk sealed because its swap file refused a write is uploaded
// through the same read-back. When the file cannot be read either, the bytes it
// held cannot be uploaded: that fails the upload, while the data written again
// into memory still goes out.
func TestSealedSwapChunkThatCannotBeReadBackFailsTheUpload(t *testing.T) {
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
	if n, err := up.SaveDataAt([]byte("more"), 4, false, 2); err != nil || n != 4 {
		t.Fatalf("write the swap file refuses = %d, %v; want 4, nil", n, err)
	}
	if _, inMemory := up.writableChunks[0].(*MemChunk); !inMemory {
		t.Fatalf("chunk after the refusal is %T, want a *MemChunk", up.writableChunks[0])
	}
	up.FlushAll()

	probe.mu.Lock()
	defer probe.mu.Unlock()
	if len(probe.errs) != 1 {
		t.Errorf("upload read errors = %v, want exactly one for the sealed swap chunk", probe.errs)
	}
	if string(probe.uploaded[4]) != "more" || len(probe.uploaded) != 1 {
		t.Errorf("uploaded %v, want only the bytes kept in memory", probe.uploaded)
	}
	waitForBudgetRelease(t, accountant)
}
