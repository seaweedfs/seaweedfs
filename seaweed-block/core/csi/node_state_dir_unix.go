//go:build !windows

package csi

import (
	"fmt"
	"os"
	"syscall"
)

// checkPrivateDir refuses dir unless it is a directory, not a symlink, owned
// by this process's user, with none of the permission bits in forbid.
func checkPrivateDir(dir string, forbid os.FileMode) error {
	fi, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%s is a symlink", dir)
	}
	if !fi.IsDir() {
		return fmt.Errorf("%s is not a directory", dir)
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && int(st.Uid) != os.Geteuid() {
		return fmt.Errorf("%s is owned by uid %d, not this plugin's uid %d", dir, st.Uid, os.Geteuid())
	}
	if perm := fi.Mode().Perm(); perm&forbid != 0 {
		return fmt.Errorf("%s has mode %#o", dir, perm)
	}
	return nil
}
