//go:build !unix

package chunk_cache

import "os"

// allocatedSize is how many bytes of disk f holds; here only what it has
// written counts, since this platform does not preallocate.
func allocatedSize(f *os.File) int64 {
	return 0
}

func allocatedSizeOf(info os.FileInfo) int64 {
	return 0
}
