//go:build !freebsd

package mount

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/mount/page_writer"
)

// A read of bytes that were acknowledged to the writer but sit in a swap file
// that can no longer be read must fail. Serving the range from the stored
// chunks or from zeros returns data the application did not write, with no
// error anywhere.
func TestReadFailsWhenBufferedBytesCannotBeReadFromSwapFile(t *testing.T) {
	swapDir := t.TempDir()
	w, fh, _, out := openSwapWriteHandle(t, swapDir)
	write := func(offset uint64, value byte) (uint32, fuse.Status) {
		return w.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: out.Fh, Offset: offset, Size: 256}, bytes.Repeat([]byte{value}, 256))
	}
	read := func(offset uint64, size uint32) ([]byte, fuse.Status) {
		buf := make([]byte, size)
		res, code := w.Read(nil, &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: out.Fh, Offset: offset, Size: size}, buf)
		if code != fuse.OK {
			return nil, code
		}
		got, status := res.Bytes(buf)
		if status != fuse.OK {
			t.Fatalf("read result bytes: %v", status)
		}
		return append([]byte(nil), got...), code
	}
	if n, code := write(256, 'A'); n != 256 || code != fuse.OK {
		t.Fatalf("buffered write = %d, %v", n, code)
	}
	// The only writable chunk slot is taken, so this write goes to the swap file.
	if n, code := write(4096, 'B'); n != 256 || code != fuse.OK {
		t.Fatalf("swap file write = %d, %v", n, code)
	}
	swapFiles, err := os.ReadDir(swapDir)
	if err != nil || len(swapFiles) != 1 {
		t.Fatalf("swap dir = %v, %v; want one swap file", swapFiles, err)
	}
	wantB := bytes.Repeat([]byte{'B'}, 256)
	if got, code := read(4096, 256); code != fuse.OK || !bytes.Equal(got, wantB) {
		t.Fatalf("read of the swap-buffered range before the cut = %v, %q; want OK and 256 'B'", code, got)
	}

	// An outside cleanup cuts the swap file after the write was acknowledged.
	if err := os.Truncate(filepath.Join(swapDir, swapFiles[0].Name()), 0); err != nil {
		t.Fatal(err)
	}

	if got, code := read(4096, 256); code != fuse.EIO {
		t.Fatalf("read of the swap-buffered range after the cut = %v, %q; want EIO", code, got)
	}
	// A read that merely reaches into the swap-buffered range fails too, even
	// when it starts in a chunk without dirty data.
	if got, code := read(3584, 1024); code != fuse.EIO {
		t.Fatalf("read across the chunk boundary into the swap-buffered range = %v, %q; want EIO", code, got)
	}
	// copy_file_range reads its source through the same path.
	if n, err := readDataByFileHandleWithContext(context.Background(), make([]byte, 256), fh, 4096); err == nil || !errors.Is(err, page_writer.ErrDirtyDataUnreadable) {
		t.Fatalf("readDataByFileHandle of the swap-buffered range = %d, %v; want ErrDirtyDataUnreadable", n, err)
	}

	// The failure belongs to that read: the handle is not poisoned. A range the
	// swap file does not hold still reads, and a write still goes through.
	wantA := bytes.Repeat([]byte{'A'}, 256)
	if got, code := read(256, 256); code != fuse.OK || !bytes.Equal(got, wantA) {
		t.Fatalf("read of the memory-buffered range = %v, %q; want OK and 256 'A'", code, got)
	}
	if n, code := write(512, 'C'); n != 256 || code != fuse.OK {
		t.Fatalf("write after the failed read = %d, %v; want OK", n, code)
	}
	// The upload path still reports the loss: the unreadable bytes can never be
	// flushed.
	if code := w.Fsync(nil, &fuse.FsyncIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: out.Fh}); code == fuse.OK {
		t.Fatal("fsync succeeded although acknowledged bytes could not be uploaded")
	}
}

func writeAt(w *WFS, fh *FileHandle, offset uint64, size int, value byte) (uint32, fuse.Status) {
	return w.Write(nil, &fuse.WriteIn{Fh: uint64(fh.fh), Offset: offset, Size: uint32(size)}, bytes.Repeat([]byte{value}, size))
}

func readAt(t *testing.T, w *WFS, fh *FileHandle, offset uint64, size uint32) ([]byte, fuse.Status) {
	t.Helper()
	buf := make([]byte, size)
	res, code := w.Read(nil, &fuse.ReadIn{Fh: uint64(fh.fh), Offset: offset, Size: size}, buf)
	if code != fuse.OK {
		return nil, code
	}
	got, status := res.Bytes(buf)
	if status != fuse.OK {
		t.Fatalf("read result bytes: %v", status)
	}
	return append([]byte(nil), got...), code
}

// A chunk uploads in the background once it is full. On a full cluster the
// upload fails after the write was acknowledged, and the chunk is dropped. A
// read of those bytes used to return the hole they left, or the bytes the file
// had there before, with no error: a program that reads back what it wrote
// before it closes the file went on with wrong data. The read must fail, and
// only that read: other ranges of the file still read.
func TestReadFailsWhenTheUploadOfWrittenBytesFailed(t *testing.T) {
	for name, stored := range map[string][]byte{
		"new file, not zeros":              nil,
		"existing file, not the old bytes": bytes.Repeat([]byte{'O'}, 2048),
	} {
		t.Run(name, func(t *testing.T) {
			w, fh := openFailedUploadHandle(t, stored, 1024)
			if n, code := writeAt(w, fh, 0, 512, 'A'); n != 512 || code != fuse.OK {
				t.Fatalf("buffered write = %d, %v", n, code)
			}
			// A whole chunk: it uploads at once, and the upload fails.
			if n, code := writeAt(w, fh, 1024, 1024, 'B'); n != 1024 || code != fuse.OK {
				t.Fatalf("write of the chunk = %d, %v", n, code)
			}
			waitForUploadSlot(w)

			checkReads := func(when string) {
				t.Helper()
				for _, lost := range []struct{ offset, size int }{{1024, 1024}, {1536, 100}, {512, 1024}} {
					if got, code := readAt(t, w, fh, uint64(lost.offset), uint32(lost.size)); code != fuse.EIO {
						t.Fatalf("%s: read of [%d,%d) = %v, %.16q...; want EIO", when, lost.offset, lost.offset+lost.size, code, got)
					}
				}
				if got, code := readAt(t, w, fh, 0, 512); code != fuse.OK || !bytes.Equal(got, bytes.Repeat([]byte{'A'}, 512)) {
					t.Fatalf("%s: read of the other written range = %v, %q; want OK and 512 'A'", when, code, got)
				}
				untouched := make([]byte, 512)
				if stored != nil {
					untouched = stored[512:1024]
				}
				if got, code := readAt(t, w, fh, 512, 512); code != fuse.OK || !bytes.Equal(got, untouched) {
					t.Fatalf("%s: read of the range no write touched = %v, %q; want OK and %q", when, code, got, untouched)
				}
			}
			checkReads("after the failed upload")
			// copy_file_range reads its source through the same path.
			if n, err := readDataByFileHandleWithContext(context.Background(), make([]byte, 1024), fh, 1024); !errors.Is(err, page_writer.ErrDirtyDataUnreadable) || !errors.Is(err, errNoWritableVolumes) {
				t.Fatalf("readDataByFileHandle of the lost range = %d, %v; want ErrDirtyDataUnreadable wrapping the upload error", n, err)
			}

			// The flush uploads the other range and reports the failure. The lost
			// bytes stay lost.
			if code := w.Fsync(nil, &fuse.FsyncIn{Fh: uint64(fh.fh)}); code == fuse.OK {
				t.Fatal("fsync succeeded although acknowledged bytes could not be uploaded")
			}
			waitForUploadSlot(w)
			checkReads("after the failed fsync")
		})
	}
}

// A swap chunk that cannot be read back when it uploads fails at the first
// interval and uploads none after it. Those are dropped with the chunk too, so
// a read of them fails like a read of the first, and the gap between them,
// which was never written, still reads.
func TestReadFailsForEveryIntervalOfASwapChunkThatCannotBeUploaded(t *testing.T) {
	w, fh := openFailedUploadHandle(t, nil, 1<<40)
	swapDir := w.option.uniqueCacheDirForWrite
	if n, code := writeAt(w, fh, 256, 256, 'A'); n != 256 || code != fuse.OK {
		t.Fatalf("buffered write = %d, %v", n, code)
	}
	// The only writable chunk slot is taken, so these go to the swap file.
	for _, write := range []struct {
		offset uint64
		value  byte
	}{{4096, 'B'}, {4608, 'C'}} {
		if n, code := writeAt(w, fh, write.offset, 256, write.value); n != 256 || code != fuse.OK {
			t.Fatalf("swap file write at %d = %d, %v", write.offset, n, code)
		}
	}
	swapFiles, err := os.ReadDir(swapDir)
	if err != nil || len(swapFiles) != 1 {
		t.Fatalf("swap dir = %v, %v; want one swap file", swapFiles, err)
	}
	// An outside cleanup cuts the swap file after the writes were acknowledged.
	if err := os.Truncate(filepath.Join(swapDir, swapFiles[0].Name()), 0); err != nil {
		t.Fatal(err)
	}
	if code := w.Fsync(nil, &fuse.FsyncIn{Fh: uint64(fh.fh)}); code == fuse.OK {
		t.Fatal("fsync succeeded although acknowledged bytes could not be uploaded")
	}
	waitForUploadSlot(w)

	for _, offset := range []uint64{4096, 4608} {
		if got, code := readAt(t, w, fh, offset, 256); code != fuse.EIO {
			t.Errorf("read of the interval at %d = %v, %.16q...; want EIO", offset, code, got)
		}
	}
	if got, code := readAt(t, w, fh, 4352, 256); code != fuse.OK || !bytes.Equal(got, make([]byte, 256)) {
		t.Errorf("read of the gap between the intervals = %v, %q; want OK and zeros", code, got)
	}
	if got, code := readAt(t, w, fh, 256, 256); code != fuse.OK || !bytes.Equal(got, bytes.Repeat([]byte{'A'}, 256)) {
		t.Errorf("read of the uploaded range = %v, %q; want OK and 256 'A'", code, got)
	}
}
