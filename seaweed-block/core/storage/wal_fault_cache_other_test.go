//go:build !linux

package storage

import "os"

// Off Linux there is no page-cache drop and the clear refuses. These
// development-host tests exercise the clear's other steps, so the drop
// succeeds here.
func init() { dropFileCache = func(*os.File) error { return nil } }
