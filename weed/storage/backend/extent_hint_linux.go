//go:build linux

package backend

import (
	"os"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

const (
	DatLayoutOpPrealloc   = "prealloc"
	DatLayoutOpExtentHint = "extent_hint"
)

// ExtentSizeHint is the XFS extent size hint set on each new .dat, so
// volumes growing side by side on one disk do not interleave their extents.
const ExtentSizeHint = 64 << 20

// fsxattr mirrors struct fsxattr from linux/fs.h.
type fsxattr struct {
	xflags     uint32
	extsize    uint32
	nextents   uint32
	projid     uint32
	cowextsize uint32
	pad        [8]byte
}

const fsXflagExtsize = 0x00000800

// setExtentSizeHint sets ExtentSizeHint on an empty file on XFS. Other
// filesystems are skipped and report applied=false with no error.
func setExtentSizeHint(f *os.File) (applied bool, err error) {
	fd := int(f.Fd())
	var st unix.Statfs_t
	if err = unix.Fstatfs(fd, &st); err != nil {
		return false, err
	}
	if st.Type != unix.XFS_SUPER_MAGIC {
		return false, nil
	}
	var attr fsxattr
	if err = ioctlFsxattr(fd, fsIocFsGetXattr, &attr); err != nil {
		return false, err
	}
	attr.xflags |= fsXflagExtsize
	attr.extsize = ExtentSizeHint
	if err = ioctlFsxattr(fd, fsIocFsSetXattr, &attr); err != nil {
		return false, err
	}
	return true, nil
}

func ioctlFsxattr(fd int, req uintptr, attr *fsxattr) error {
	if _, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), req, uintptr(unsafe.Pointer(attr))); errno != 0 {
		return errno
	}
	return nil
}

var extentHintWarned atomic.Bool

func warnExtentHint(fileName string, err error) {
	if extentHintWarned.CompareAndSwap(false, true) {
		glog.Warningf("set extent size hint on %s: %v", fileName, err)
		return
	}
	glog.V(1).Infof("set extent size hint on %s: %v", fileName, err)
}
