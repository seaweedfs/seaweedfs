//go:build windows

package csi

import "os"

// checkPrivateDir has no POSIX owner or mode to check on Windows.
func checkPrivateDir(string, os.FileMode) error { return nil }
