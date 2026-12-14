//go:build linux

package logonly

import (
	"os"

	"golang.org/x/sys/unix"
)

// dataSync is fdatasync: the file's data and the metadata needed to read
// it back, not its timestamps.
func dataSync(f *os.File) error { return unix.Fdatasync(int(f.Fd())) }

// prealloc reserves size bytes (zero-filled) so later writes inside them
// change no file size.
func prealloc(f *os.File, size int64) error { return unix.Fallocate(int(f.Fd()), 0, 0, size) }
