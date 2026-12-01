package page_writer

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// When the swap file cannot be created, SaveDataAt must fail the write
// instead of keeping a nil swap chunk and writing through it, and give back
// the write budget it reserved for the chunk.
func TestSaveDataAtFailsWhenSwapFileCannotBeCreated(t *testing.T) {
	for _, tc := range []struct {
		name       string
		accountant *WriteBufferAccountant
	}{
		{name: "no write budget"},
		{name: "write budget", accountant: NewWriteBufferAccountant(1 << 20)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			notADir := filepath.Join(t.TempDir(), "file")
			if err := os.WriteFile(notADir, nil, 0600); err != nil {
				t.Fatal(err)
			}
			up := NewUploadPipeline(nil, 1024, nil, 16, filepath.Join(notADir, "swap"), tc.accountant)

			// A write that is not sequential goes to the swap file.
			n, err := up.SaveDataAt([]byte("data"), 0, false, 0)
			if err == nil {
				t.Fatalf("SaveDataAt = %d, nil; want an error", n)
			}
			if _, found := up.writableChunks[0]; found {
				t.Error("the failed write left a writable chunk behind")
			}
			if used := tc.accountant.Used(); used != 0 {
				t.Errorf("write budget still holds %d bytes", used)
			}
		})
	}
}

// A swap chunk whose file write fails stores nothing, so SaveDataAt must
// report the short write instead of claiming the bytes.
func TestSaveDataAtReportsFailedSwapWrite(t *testing.T) {
	up := NewUploadPipeline(nil, 1024, nil, 16, t.TempDir(), nil)
	defer up.Shutdown()
	if n, err := up.SaveDataAt([]byte("data"), 0, false, 0); err != nil || n != 4 {
		t.Fatalf("first write = %d, %v", n, err)
	}
	if err := up.swapFile.file.Close(); err != nil {
		t.Fatal(err)
	}
	if n, err := up.SaveDataAt([]byte("more"), 4, false, 0); err == nil || n != 0 {
		t.Fatalf("write through a closed swap file = %d, %v; want 0 and an error", n, err)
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
