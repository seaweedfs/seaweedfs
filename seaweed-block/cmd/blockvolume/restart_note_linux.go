package main

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// inMemory: dir is on a memory file system, which a loss of power clears.
func inMemory(dir string) error {
	var s unix.Statfs_t
	if err := unix.Statfs(dir, &s); err != nil {
		return err
	}
	if s.Type != unix.TMPFS_MAGIC && s.Type != unix.RAMFS_MAGIC {
		return fmt.Errorf("%s is not on a memory file system", dir)
	}
	return nil
}
