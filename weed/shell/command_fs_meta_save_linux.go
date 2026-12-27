package shell

import (
	"os"

	"golang.org/x/sys/unix"
)

func setMetaAccess(f *os.File, name string, mode os.FileMode) error {
	// With an extended POSIX ACL the group bits represent the ACL mask.
	// Setting the ACL also sets the mode, without granting the group extra access.
	const accessACL = "system.posix_acl_access"
	acl := make([]byte, 64*1024) // Linux xattr value limit
	n, err := unix.Lgetxattr(name, accessACL, acl)
	switch err {
	case nil:
		return unix.Fsetxattr(int(f.Fd()), accessACL, acl[:n], 0)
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
