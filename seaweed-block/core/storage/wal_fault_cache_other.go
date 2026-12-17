//go:build !linux

package storage

import (
	"fmt"
	"os"
)

// dropFileCache has no page-cache drop here: the clear refuses
// (ErrPageCacheNotDropped). The block volume serves on Linux only.
var dropFileCache = func(*os.File) error {
	return fmt.Errorf("%w: not available on this platform", ErrPageCacheNotDropped)
}

// currentBootID: elsewhere than Linux there is no boot identity source; a
// fixed identity makes every mark read as this boot's (the conservative
// side: a mark always refuses until a clear).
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

// devBootSentinel is the development hosts' fixed boot identity (no boot
// identity source here); valid only in this non-Linux build.
const devBootSentinel = "nonlinux-development-host"

// bootIDSource is a seam for tests.
var bootIDSource = func() (string, error) { return devBootSentinel, nil }
