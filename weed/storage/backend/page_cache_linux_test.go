//go:build linux

package backend

import (
	"os"
	"path/filepath"
	"testing"
	"time"
	"unsafe"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweedfs/weed/stats"
)

const testFileSize = 3*pageCacheDropWindow + 12345

// residentFraction reports how much of [from, to) of f is in the page cache.
func residentFraction(t *testing.T, f *os.File, from, to int64) float64 {
	t.Helper()
	m, err := unix.Mmap(int(f.Fd()), 0, int(to), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		t.Fatalf("mmap: %v", err)
	}
	defer unix.Munmap(m)
	vec := make([]byte, (to+pageSize-1)/pageSize)
	if _, _, errno := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&m[0])), uintptr(len(m)), uintptr(unsafe.Pointer(&vec[0]))); errno != 0 {
		t.Fatalf("mincore: %v", errno)
	}
	vec = vec[from/pageSize:]
	resident := 0
	for _, v := range vec {
		if v&1 != 0 {
			resident++
		}
	}
	return float64(resident) / float64(len(vec))
}

func skipWithoutDroppableCache(t *testing.T, dir string) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		t.Fatalf("statfs: %v", err)
	}
	// Type is int32 on 32-bit platforms, where RAMFS_MAGIC overflows it.
	switch uint32(st.Type) {
	case unix.TMPFS_MAGIC, unix.RAMFS_MAGIC:
		t.Skipf("%s is memory-backed; its pages cannot be dropped", dir)
	case unix.OVERLAYFS_SUPER_MAGIC:
		// sync_file_range does not reach the upper file, so dirty pages stay.
		t.Skipf("%s is overlayfs", dir)
	}
}

func writeTestFile(t *testing.T, path string) {
	t.Helper()
	data := make([]byte, testFileSize)
	for i := range data {
		data[i] = byte(i)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func TestReadCacheDropperDropsWhatItRead(t *testing.T) {
	dir := t.TempDir()
	skipWithoutDroppableCache(t, dir)
	path := filepath.Join(dir, "1.dat")
	writeTestFile(t, path)

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := unix.Fsync(int(f.Fd())); err != nil {
		t.Fatal(err)
	}

	before := testutil.ToFloat64(stats.VolumeServerBackgroundReadBytesCounter.WithLabelValues(BackgroundOpCopy))
	d := NewReadCacheDropper(f, BackgroundOpCopy, true)
	buf := make([]byte, 1<<20)
	var off int64
	for {
		n, _ := f.ReadAt(buf, off)
		if n == 0 {
			break
		}
		d.Done(off, int64(n))
		off += int64(n)
		if off == 2*pageCacheDropWindow {
			// The windows already passed are gone while the pass is still running.
			if got := residentFraction(t, f, 0, off); got > 0.05 {
				t.Errorf("resident fraction mid-pass = %.2f, want ~0", got)
			}
		}
	}
	d.Close()

	if off != testFileSize {
		t.Fatalf("read %d bytes, want %d", off, testFileSize)
	}
	if got := residentFraction(t, f, 0, testFileSize); got > 0.01 {
		t.Errorf("resident fraction after Close = %.2f, want ~0", got)
	}
	after := testutil.ToFloat64(stats.VolumeServerBackgroundReadBytesCounter.WithLabelValues(BackgroundOpCopy))
	if after-before != testFileSize {
		t.Errorf("read bytes counter grew by %v, want %d", after-before, testFileSize)
	}
}

func TestWriteCacheDropperDropsWhatItWrote(t *testing.T) {
	dir := t.TempDir()
	skipWithoutDroppableCache(t, dir)
	f, err := os.Create(filepath.Join(dir, "1.cpd"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	before := testutil.ToFloat64(stats.VolumeServerBackgroundCacheDroppedBytesCounter.WithLabelValues(BackgroundOpVacuum))
	d := NewWriteCacheDropper(f, BackgroundOpVacuum, 0)
	buf := make([]byte, 1<<20)
	var written int64
	for written < testFileSize {
		chunk := buf
		if rem := testFileSize - written; rem < int64(len(chunk)) {
			chunk = chunk[:rem]
		}
		if _, err := f.Write(chunk); err != nil {
			t.Fatal(err)
		}
		d.Wrote(int64(len(chunk)))
		written += int64(len(chunk))
	}
	d.Close()

	if got := residentFraction(t, f, 0, testFileSize); got > 0.01 {
		t.Errorf("resident fraction after Close = %.2f, want ~0", got)
	}
	after := testutil.ToFloat64(stats.VolumeServerBackgroundCacheDroppedBytesCounter.WithLabelValues(BackgroundOpVacuum))
	if after-before != testFileSize {
		t.Errorf("dropped bytes counter grew by %v, want %d", after-before, testFileSize)
	}

	// The writer never truncates or rewrites: the bytes on disk are what was written.
	got, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(got)) != testFileSize {
		t.Fatalf("file size %d, want %d", len(got), testFileSize)
	}
}

func TestReadCacheDropperKeepsPagesItDidNotReach(t *testing.T) {
	dir := t.TempDir()
	skipWithoutDroppableCache(t, dir)
	path := filepath.Join(dir, "1.dat")
	writeTestFile(t, path)

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := unix.Fsync(int(f.Fd())); err != nil {
		t.Fatal(err)
	}
	// Warm the whole file, then read only the first window in scattered,
	// backward-moving pieces, as vacuum does when keys and offsets disagree.
	if _, err := os.ReadFile(path); err != nil {
		t.Fatal(err)
	}
	d := NewReadCacheDropper(f, BackgroundOpVacuum, false)
	piece := int64(1 << 20)
	buf := make([]byte, piece)
	for i := int64(pageCacheDropWindow/piece) - 1; i >= 0; i-- {
		n, _ := f.ReadAt(buf, i*piece)
		d.Done(i*piece, int64(n))
	}
	d.Close()

	if got := residentFraction(t, f, 0, pageCacheDropWindow); got > 0.01 {
		t.Errorf("first window resident fraction = %.2f, want ~0", got)
	}
	if got := residentFraction(t, f, 2*pageCacheDropWindow, testFileSize); got < 0.9 {
		t.Errorf("pages past the read range were dropped: resident fraction %.2f", got)
	}
}

// sync_file_range fails on a pipe, standing in for a failed writeback.
func TestWriteCacheDropperReturnsWritebackError(t *testing.T) {
	for _, n := range []int64{100, pageCacheDropWindow + 100} {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		d := NewWriteCacheDropper(w, BackgroundOpCopy, 0)
		d.Wrote(n)
		if err := d.Close(); err == nil {
			t.Errorf("wrote %d: Close returned nil after a failed writeback", n)
		}
		if err := d.Close(); err == nil {
			t.Errorf("wrote %d: a second Close lost the writeback error", n)
		}
		r.Close()
		w.Close()
	}
}

// Each of several streams in one file gets what it asked for before it reads there.
func TestReadCacheDropperReadsAhead(t *testing.T) {
	dir := t.TempDir()
	skipWithoutDroppableCache(t, dir)
	path := filepath.Join(dir, "1.dat")
	writeTestFile(t, path)
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := unix.Fsync(int(f.Fd())); err != nil {
		t.Fatal(err)
	}
	if err := unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED); err != nil {
		t.Fatal(err)
	}

	const n = 4 << 20
	d := NewReadCacheDropper(f, BackgroundOpEcEncode, false)
	defer d.Close()
	for _, off := range []int64{0, pageCacheDropWindow} {
		d.ReadAhead(off, n)
	}
	for _, off := range []int64{0, pageCacheDropWindow} {
		deadline := time.Now().Add(10 * time.Second)
		for got := 0.0; got < 1; got = residentFraction(t, f, off, off+n) {
			if time.Now().After(deadline) {
				if got == 0 {
					t.Skip("the file system does not read ahead into the page cache")
				}
				t.Fatalf("%.2f of the range at %d was read ahead", got, off)
			}
			time.Sleep(time.Millisecond)
		}
		if got := residentFraction(t, f, off+n, off+2*n); got != 0 {
			t.Errorf("%.2f of what lies behind the range at %d was read, too", got, off)
		}
	}
	// Only what has been read is dropped, not what lies between two of the streams.
	for _, off := range []int64{0, pageCacheDropWindow, n / 4, pageCacheDropWindow + n/4} {
		d.Done(off, n/4)
	}
	if got := residentFraction(t, f, 0, n/4); got != 0 {
		t.Errorf("%.2f of what has been read is left", got)
	}
	for _, off := range []int64{0, pageCacheDropWindow} {
		if got := residentFraction(t, f, off+n/2, off+n); got < 1 {
			t.Errorf("%.2f of what is not read yet at %d is left", got, off)
		}
	}
	d.ReadAhead(testFileSize-1, n) // the end of the file is within the range
}
