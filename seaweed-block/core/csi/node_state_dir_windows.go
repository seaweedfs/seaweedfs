//go:build windows

package csi

import "os"

// checkPrivateDir checks nothing on Windows. The CSI node plugin runs on Linux
// only; this file lets the package build and its tests run elsewhere.
func checkPrivateDir(string, os.FileMode) error { return nil }
