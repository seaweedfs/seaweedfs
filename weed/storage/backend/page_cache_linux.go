//go:build linux

package backend

import (
	"os"

	"golang.org/x/sys/unix"
)

const pageCacheDropSupported = true

func adviseSequential(f *os.File) error {
	return unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_SEQUENTIAL)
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
