//go:build linux

package storage

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// dropFileCache asks the kernel to drop the file's clean page-cache pages
// (the clear's cache drop). It is advice, NOT a media guarantee: C7's guarantee is
// the reboot, since a clear runs only in a boot after the last
// potential mutation. An error refuses the clear.
var dropFileCache = func(f *os.File) error {
	if err := fileCacheAdvise(f); err != nil {
		return fmt.Errorf("%w: %v", ErrPageCacheNotDropped, err)
	}
	return nil
}

// fileCacheAdvise is the page-cache drop advice (a seam for tests).
var fileCacheAdvise = func(f *os.File) error {
	return unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
}

// currentBootID identifies this boot: a dirty mark written in an earlier boot
// is stale, since that boot's page cache is gone. Unknown or invalid is an
// error (ErrBootIdentityUnknown), never a value to compare.
func currentBootID() (string, error) {
	id, err := bootIDSource()
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrBootIdentityUnknown, err)
	}
	if !validBootID(id) {
		return "", fmt.Errorf("%w: %q", ErrBootIdentityUnknown, id)
	}
	return id, nil
}

// devBootSentinel: none on Linux; only a canonical boot UUID is valid.
const devBootSentinel = ""

// bootIDSource reads this boot's identity (a seam for tests).
var bootIDSource = func() (string, error) {
	raw, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", err
	}
	return string(trimNewline(raw)), nil
}

func trimNewline(b []byte) []byte {
	for len(b) > 0 && (b[len(b)-1] == '\n' || b[len(b)-1] == '\r') {
		b = b[:len(b)-1]
	}
	return b
}
