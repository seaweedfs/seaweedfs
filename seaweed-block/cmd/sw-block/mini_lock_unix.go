//go:build !windows

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// miniLock takes <dir>/.mini.lock exclusively for the life of one mini, so
// a second mini (a fresh start or a --reuse) on the same dir is refused
// before it writes anything. The lock ends with the process.
func miniLock(dir string) (func(), error) {
	f, err := os.OpenFile(filepath.Join(dir, ".mini.lock"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("%s is in use by another sw-block mini", dir)
	}
	return func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN); f.Close() }, nil
}
