//go:build windows

package main

import (
	"fmt"
	"os"
	"path/filepath"
)

// miniLock on Windows (mini is a Linux tool; this keeps the package
// building): an exclusive create of <dir>/.mini.lock, removed at the end.
func miniLock(dir string) (func(), error) {
	p := filepath.Join(dir, ".mini.lock")
	f, err := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("%s is in use by another sw-block mini", dir)
	}
	return func() { f.Close(); _ = os.Remove(p) }, nil
}
