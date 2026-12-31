//go:build linux

package backend

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

const pageCacheDropSupported = true

// reopenPrivate opens f's file again as a new open file description, which
// has its own writeback error cursor.
func reopenPrivate(f *os.File) (*os.File, error) {
	return os.Open(fmt.Sprintf("/proc/self/fd/%d", f.Fd()))
}

func adviseSequential(f *os.File) error {
	return unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_SEQUENTIAL)
}

// readAhead starts to read the range into the page cache and does not wait. A call with
// FADV_WILLNEED reads no more than the device takes at a time or its readahead, which is
// 128 KB by default, whichever is more.
func readAhead(f *os.File, off, n int64) error {
	const step = 128 << 10
	for ; n > 0; off, n = off+step, n-step {
		if err := unix.Fadvise(int(f.Fd()), off, min(n, step), unix.FADV_WILLNEED); err != nil {
			return err
		}
	}
	return nil
}

// FADV_DONTNEED skips dirty pages, so it never loses data.
func dropPages(f *os.File, off, n int64) error {
	if n <= 0 {
		return nil
	}
	return unix.Fadvise(int(f.Fd()), off, n, unix.FADV_DONTNEED)
}

func startWriteback(f *os.File, off, n int64) error {
	if n <= 0 {
		return nil
	}
	return unix.SyncFileRange(int(f.Fd()), off, n, unix.SYNC_FILE_RANGE_WRITE)
}

func waitWriteback(f *os.File, off, n int64) error {
	if n <= 0 {
		return nil
	}
	return unix.SyncFileRange(int(f.Fd()), off, n, unix.SYNC_FILE_RANGE_WRITE_AND_WAIT)
}
