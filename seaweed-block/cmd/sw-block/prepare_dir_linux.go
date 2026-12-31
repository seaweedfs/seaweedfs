package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// prepareOneDir makes the names that are missing from base to path and gives
// path the owner, and the mode if one is given. base must be there, and what
// lies above it is trusted, links too. Nobody
// else may move or mount anything at base, above it or on the way meanwhile:
// it looks at one name after the other and promises nothing about a change in
// between. What lies below path is not looked at.
func prepareOneDir(base, path string, uid, gid int, mode *os.FileMode) error {
	at := base
	if err := plainDir(at); err != nil {
		return err
	}
	for _, name := range strings.Split(strings.TrimPrefix(path, base), "/")[1:] {
		at = filepath.Join(at, name)
		own := os.FileMode(0o755)
		if at == path {
			own = 0o700
		}
		err := os.Mkdir(at, 0o700)
		if err == nil {
			err = os.Chmod(at, own) // whatever the umask
		}
		if err == nil || os.IsExist(err) {
			err = plainDir(at)
		}
		if err != nil {
			return err
		}
	}
	dir, err := os.OpenFile(path, unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer dir.Close()
	info, err := dir.Stat()
	if err != nil {
		return err
	}
	if st := info.Sys().(*syscall.Stat_t); int(st.Uid) != uid || int(st.Gid) != gid {
		if err := dir.Chown(uid, gid); err != nil {
			return err
		}
	}
	if mode != nil && info.Mode() != *mode|os.ModeDir {
		return dir.Chmod(*mode)
	}
	return nil
}

func plainDir(path string) error {
	info, err := os.Lstat(path)
	if err == nil && !info.IsDir() {
		err = fmt.Errorf("%s is not a directory (%s); a link is not followed", path, info.Mode().Type())
	}
	return err
}
