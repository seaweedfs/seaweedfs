package node

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// private: only root and this program's user may change it.
func private(st fs.FileInfo) error {
	s, ok := st.Sys().(*syscall.Stat_t)
	if !ok || (s.Uid != 0 && int(s.Uid) != os.Geteuid()) || st.Mode().Perm()&0o022 != 0 {
		return fmt.Errorf("%s (%v) can be changed by others than root", st.Name(), st.Mode())
	}
	return nil
}

func statxOf(root *os.Root) (unix.Statx_t, error) {
	var st unix.Statx_t
	f, err := root.Open(".")
	if err != nil {
		return st, err
	}
	defer f.Close()
	err = unix.Statx(int(f.Fd()), "", unix.AT_EMPTY_PATH, unix.STATX_BASIC_STATS|unix.STATX_MNT_ID, &st)
	return st, err
}

// mounted asks the two questions of the volume's process (cmd/blockvolume,
// dataDisk.mounted): the root of a mount, and of a whole file system.
func mounted(root *os.Root) error {
	st, err := statxOf(root)
	if err != nil {
		return err
	}
	if st.Attributes_mask&unix.STATX_ATTR_MOUNT_ROOT == 0 || st.Mask&unix.STATX_MNT_ID == 0 {
		return errors.New("this kernel does not tell mounts apart (Linux 5.8 does)")
	}
	mounts, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return err
	}
	if st.Attributes&unix.STATX_ATTR_MOUNT_ROOT != 0 {
		id := strconv.FormatUint(st.Mnt_id, 10)
		for line := range strings.Lines(string(mounts)) {
			if f := strings.Fields(line); len(f) > 3 && f[0] == id && f[3] == "/" {
				return nil
			}
		}
	}
	return errNotMounted
}

// serialOf is what the device of the file system tells, "" if it tells none.
// The kernel's own word comes first, then what udev has read from the device.
func serialOf(root *os.Root) (string, error) {
	st, err := statxOf(root)
	if err != nil {
		return "", err
	}
	device, err := filepath.EvalSymlinks(fmt.Sprintf("/sys/dev/block/%d:%d", st.Dev_major, st.Dev_minor))
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil // no block device
	}
	if err != nil {
		return "", err
	}
	if _, err := os.Lstat(filepath.Join(device, "partition")); err == nil {
		device = filepath.Dir(device)
	}
	for _, name := range []string{"serial", "device/serial"} {
		b, err := os.ReadFile(filepath.Join(device, name))
		if s := strings.TrimSpace(string(b)); s != "" {
			return s, nil
		}
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
	}
	number, err := os.ReadFile(filepath.Join(device, "dev"))
	if err != nil {
		return "", err
	}
	b, err := os.ReadFile("/run/udev/data/b" + strings.TrimSpace(string(number)))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	for _, key := range []string{"SCSI_IDENT_SERIAL", "ID_SCSI_SERIAL", "ID_SERIAL_SHORT", "ID_SERIAL"} {
		for line := range strings.Lines(string(b)) {
			if v, ok := strings.CutPrefix(line, "E:"+key+"="); ok && strings.TrimSpace(v) != "" {
				return strings.TrimSpace(v), nil
			}
		}
	}
	return "", nil
}

// usableOf is the size of the disk's file system without the part that only root
// may take.
func usableOf(root *os.Root) (uint64, error) {
	f, err := root.Open(".")
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var st unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &st); err != nil {
		return 0, err
	}
	return (st.Blocks - (st.Bfree - st.Bavail)) * uint64(st.Bsize), nil
}

// lockFile takes path for the life of this process.
func lockFile(path string) error {
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_CREAT|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return err
	}
	return unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB)
}

// lockVolume takes the lock that a volume's process holds, as that process does
// (core/frontend/durable, lockVolume): its user must be able to open the file.
func lockVolume(name string) (unlock func(), err error) {
	if _, err := layout.NamedRecordEntry(name); err != nil {
		return nil, err
	}
	path := lockPlace + "/" + name + ".lock"
	const flags = unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK // a pipe would hold up the opening
	fd, err := unix.Open(path, flags, 0)
	if errors.Is(err, unix.ENOENT) {
		fd, err = unix.Open(path, flags|unix.O_CREAT, 0o644)
		if err == nil {
			err = unix.Fchmod(fd, 0o644) // whatever the umask is
		}
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = unix.Close(fd)
		return nil, errors.Join(err, fmt.Errorf("%s is not a plain file", path))
	}
	if err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	return func() { _ = unix.Close(fd) }, nil
}

func lockedByAnother(err error) bool { return errors.Is(err, unix.EWOULDBLOCK) }

// renameNew gives what is in dir a new name there, never one that is taken.
func renameNew(dir *os.Root, from, to string) error {
	f, err := dir.Open(".")
	if err != nil {
		return err
	}
	defer f.Close()
	return unix.Renameat2(int(f.Fd()), from, int(f.Fd()), to, unix.RENAME_NOREPLACE)
}

// allocated is the room that a file takes on its disk.
func allocated(st fs.FileInfo) uint64 {
	if s, ok := st.Sys().(*syscall.Stat_t); ok {
		return uint64(s.Blocks) * 512
	}
	return 0
}

func umask(mask int) { unix.Umask(mask) }

// uptime is the clock of systemd's monotonic times.
func uptime() time.Duration {
	var t unix.Timespec
	_ = unix.ClockGettime(unix.CLOCK_MONOTONIC, &t) // it never fails
	return time.Duration(t.Nano())
}
