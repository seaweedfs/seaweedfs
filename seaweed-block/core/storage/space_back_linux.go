package storage

import (
	"os"

	"golang.org/x/sys/unix"
)

// punchHole frees the file's room for [off, off+n), which then reads as zeros.
func punchHole(f *os.File, off, n int64) error {
	for {
		err := unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, off, n)
		if err != unix.EINTR {
			return err
		}
	}
}
