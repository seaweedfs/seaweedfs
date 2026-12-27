package shell

import (
	"os"
	"syscall"

	"github.com/ebitengine/purego"
)

// The macOS release builds disable cgo. Use the descriptor-based system ACL
// functions so a path change cannot redirect the permission copy.
func setMetaAccess(f, old *os.File, mode os.FileMode) error {
	getACL, err := purego.Dlsym(purego.RTLD_DEFAULT, "acl_get_fd")
	if err != nil {
		return err
	}
	setACL, err := purego.Dlsym(purego.RTLD_DEFAULT, "acl_set_fd")
	if err != nil {
		return err
	}
	freeACL, err := purego.Dlsym(purego.RTLD_DEFAULT, "acl_free")
	if err != nil {
		return err
	}
	acl, _, errno := purego.SyscallN(getACL, old.Fd())
	if acl == 0 && syscall.Errno(uint32(errno)) == syscall.ENOENT {
		// An empty ACL clears any entries inherited by the staged file.
		initACL, err := purego.Dlsym(purego.RTLD_DEFAULT, "acl_init")
		if err != nil {
			return err
		}
		acl, _, errno = purego.SyscallN(initACL, 0)
	}
	if acl == 0 {
		return os.NewSyscallError("read backup ACL", syscall.Errno(uint32(errno)))
	}
	defer purego.SyscallN(freeACL, acl)
	if result, _, errno := purego.SyscallN(setACL, f.Fd(), acl); int32(result) != 0 {
		return os.NewSyscallError("acl_set_fd", syscall.Errno(uint32(errno)))
	}
	return f.Chmod(mode)
}
