//go:build linux

package storage

import (
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

// fenceDirectAlign is the offset, length and buffer alignment of a fence
// write through the page-cache-bypassing descriptor (4 KiB covers 512-byte
// and 4 KiB logical blocks).
const fenceDirectAlign = 4096

// openFenceDirect opens path for fence writes that bypass the page cache
// (O_DIRECT), so a fence slice never waits behind other writers' writeback.
// A filesystem that refuses O_DIRECT returns an error: the fence then writes
// through the page cache as before.
func openFenceDirect(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_WRONLY|unix.O_DIRECT, 0)
}

// alignedZeros is n zero bytes whose start is fenceDirectAlign-aligned.
func alignedZeros(n int) []byte {
	b := make([]byte, n+fenceDirectAlign)
	skip := (fenceDirectAlign - int(uintptr(unsafe.Pointer(&b[0]))%fenceDirectAlign)) % fenceDirectAlign
	return b[skip : skip+n]
}

// fenceDataSync makes a fence slice durable: its data and the device cache
// (fdatasync; the WAL is preallocated, so no size metadata is due).
func fenceDataSync(f *os.File) error { return fdatasyncFile(f) }
