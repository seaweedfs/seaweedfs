package command

import (
	"bytes"
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func sameDownloadMetadata(before, after os.FileInfo) bool {
	// ctime also covers ownership, ACL and permission changes.
	a := before.Sys().(*syscall.Stat_t)
	b := after.Sys().(*syscall.Stat_t)
	return a.Uid == b.Uid && a.Gid == b.Gid && a.Ctim == b.Ctim
}

func copyDownloadACL(src, dst *os.File) error {
	// A new file can inherit a directory ACL even when the original had none.
	for _, name := range []string{"security.selinux", "system.posix_acl_access"} {
		want, err := downloadAttr(src, name)
		if err != nil {
			return err
		}
		got, err := downloadAttr(dst, name)
		if err != nil {
			return err
		}
		if bytes.Equal(want, got) {
			continue
		}
		if name == "security.selinux" {
			return fmt.Errorf("download would change the SELinux label of %s", src.Name())
		}
		if want == nil {
			err = unix.Fremovexattr(int(dst.Fd()), name)
		} else {
			err = unix.Fsetxattr(int(dst.Fd()), name, want, 0)
		}
		if err != nil {
			return fmt.Errorf("preserve %s on %s: %w", name, src.Name(), err)
		}
	}
	return nil
}

func downloadAttr(f *os.File, name string) ([]byte, error) {
	fd := int(f.Fd())
	size, err := unix.Fgetxattr(fd, name, nil)
	if err == unix.ENODATA || err == unix.ENOTSUP {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s on %s: %w", name, f.Name(), err)
	}
	if size == 0 {
		return nil, nil
	}
	buf := make([]byte, size)
	n, err := unix.Fgetxattr(fd, name, buf)
	if err != nil {
		return nil, fmt.Errorf("read %s on %s: %w", name, f.Name(), err)
	}
	return buf[:n], nil
}
