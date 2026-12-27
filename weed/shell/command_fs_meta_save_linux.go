package shell

import (
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func setMetaAccess(f, old *os.File, mode os.FileMode) error {
	// With an extended POSIX ACL the group bits represent the ACL mask.
	// Setting the ACL also sets the mode, without granting the group extra access.
	const accessACL = "system.posix_acl_access"
	acl := make([]byte, 64*1024) // Linux xattr value limit
	n, err := unix.Fgetxattr(int(old.Fd()), accessACL, acl)
	switch err {
	case nil:
		if err := unix.Fsetxattr(int(f.Fd()), accessACL, acl[:n], 0); err != nil {
			return err
		}
		if mode&(os.ModeSticky|os.ModeSetgid) == 0 {
			return nil
		}
		// Preserve the ACL mask when restoring special bits.
		info, err := f.Stat()
		if err != nil {
			return err
		}
		mode = info.Mode().Perm() | (mode &^ os.ModePerm)
	case unix.ENODATA:
		// The staged file may have inherited a default ACL from the directory.
		if err := unix.Fremovexattr(int(f.Fd()), accessACL); err != nil && err != unix.ENODATA {
			return err
		}
	case unix.EOPNOTSUPP:
		// Both files are on the same filesystem without ACL support.
	default:
		return err
	}
	return f.Chmod(mode)
}

func metaPermissionsChanged(before, after os.FileInfo) bool {
	// ctime also changes on chown and ACL updates that leave the mode intact.
	return before.Sys().(*syscall.Stat_t).Ctim != after.Sys().(*syscall.Stat_t).Ctim
}

func publishNewMetaFile(tmp, name string) error {
	err := unix.Renameat2(unix.AT_FDCWD, tmp, unix.AT_FDCWD, name, unix.RENAME_NOREPLACE)
	if err == unix.ENOSYS || err == unix.EINVAL || err == unix.EOPNOTSUPP {
		return os.Link(tmp, name)
	}
	return err
}
