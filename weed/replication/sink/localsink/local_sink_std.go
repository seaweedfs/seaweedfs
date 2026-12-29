//go:build !windows

package localsink

import (
	"errors"
	"syscall"
)

// sanitizeFsKey is a no-op on non-Windows filesystems. The Windows build
// strips characters that are illegal in NTFS paths.
func sanitizeFsKey(key string) string {
	return key
}

// symlinkUnsupported reports a file system that cannot hold symlinks, where a
// retry would never pass.
func symlinkUnsupported(err error) bool {
	return errors.Is(err, syscall.EPERM) || errors.Is(err, errors.ErrUnsupported)
}
