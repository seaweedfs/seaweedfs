//go:build linux

package backend

import (
	"errors"
	"io"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

const readModeSupported = true

func adviseRandom(f *os.File) error {
	return unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_RANDOM)
}

func openDirect(name string) (*os.File, error) {
	return OpenVolumeFile(name, os.O_RDONLY|syscall.O_DIRECT)
}

func modeUnsupported(err error) bool {
	return errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOSYS)
}

// pread runs fn on f's descriptor, holding it open for the call, and retries EINTR.
func pread(f *os.File, fn func(fd int) (int, error)) (n int, err error) {
	rc, err := f.SyscallConn()
	if err != nil {
		return 0, err
	}
	if cerr := rc.Read(func(fd uintptr) bool {
		for {
			n, err = fn(int(fd))
			if err != unix.EINTR {
				return true
			}
		}
	}); cerr != nil {
		return 0, cerr
	}
	return n, err
}

// readDontCache reads like ReadAt with RWF_DONTCACHE, so the pages read are
// dropped once copied out. unsupported reports a kernel or filesystem without it.
func readDontCache(f *os.File, p []byte, off int64) (n int, unsupported bool, err error) {
	for n < len(p) {
		var m int
		m, err = pread(f, func(fd int) (int, error) {
			return unix.Preadv2(fd, [][]byte{p[n:]}, off+int64(n), unix.RWF_DONTCACHE)
		})
		if err != nil {
			if n == 0 && modeUnsupported(err) {
				return 0, true, err
			}
			return n, false, &os.PathError{Op: "preadv2", Path: f.Name(), Err: err}
		}
		if m == 0 {
			return n, false, io.EOF
		}
		n += m
	}
	return n, false, nil
}

func readDirect(f *os.File, p []byte, off int64) (n int, unsupported bool, err error) {
	n, err = readAligned(func(buf []byte, at int64) (int, error) {
		return pread(f, func(fd int) (int, error) { return unix.Pread(fd, buf, at) })
	}, p, off)
	if err != nil && n == 0 && modeUnsupported(err) {
		return 0, true, err
	}
	if err != nil && err != io.EOF {
		err = &os.PathError{Op: "pread", Path: f.Name(), Err: err}
	}
	return n, false, err
}
