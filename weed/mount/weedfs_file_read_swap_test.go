//go:build !freebsd

package mount

import (
	"bytes"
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
	if n, err := readDataByFileHandle(make([]byte, 256), fh, 4096); err == nil || !errors.Is(err, page_writer.ErrDirtyDataUnreadable) {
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
