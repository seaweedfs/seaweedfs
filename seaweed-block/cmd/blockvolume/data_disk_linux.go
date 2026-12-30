package main

import (
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

var statx = unix.Statx // replaced in tests

// lookAt says what the held fd is: type, owner, mode and mount. A field that the
// kernel does not fill is 0, which would read as root, or as nobody may write.
func lookAt(fd int) (*unix.Statx_t, error) {
	st := new(unix.Statx_t)
	if err := statx(fd, "", unix.AT_EMPTY_PATH, unix.STATX_BASIC_STATS|unix.STATX_MNT_ID, st); err != nil {
		return nil, fmt.Errorf("%w: %w", errDiskUnknown, err)
	}
	return st, told(st, unix.STATX_TYPE|unix.STATX_MODE|unix.STATX_UID|unix.STATX_MNT_ID)
}

// told: the kernel has filled the fields of st that are asked for here.
func told(st *unix.Statx_t, fields uint32) error {
	for _, f := range []struct {
		bit  uint32
		name string
	}{{unix.STATX_TYPE, "type"}, {unix.STATX_MODE, "mode"}, {unix.STATX_UID, "owner"}, {unix.STATX_INO, "inode"}, {unix.STATX_MNT_ID, "mount id"}} {
		if fields&^st.Mask&f.bit != 0 {
			return fmt.Errorf("%w: --disk-root: the kernel does not tell its %s (Linux 5.8 does)", errDiskRefused, f.name)
		}
	}
	return nil
}

// below holds the entry name of the held directory dir: one name, not a link,
// and on the disk's own mount. It opens nothing for reading or writing, so a
// device or a pipe there is only looked at. path is its name for people.
//
// Not openat2: the shipped units set RestrictSUIDSGID=, and under it that call
// does not exist. This walk is no general replacement: it is right only while
// the directories are private and nobody of this user moves one: see the premise.
func (d *dataDisk) below(dir int, name, path string) (int, *unix.Statx_t, error) {
	if name == "" || name == "." || name == ".." || strings.Contains(name, "/") {
		return -1, nil, fmt.Errorf("%w: %s: %q is not one name", errDiskRefused, path, name)
	}
	fd, err := unix.Openat(dir, name, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ENOENT) {
		return -1, nil, err
	}
	if err != nil {
		return -1, nil, fmt.Errorf("%w: %s: %w", errDiskUnknown, path, err)
	}
	st, err := lookAt(fd)
	switch {
	case err != nil:
		err = fmt.Errorf("%s: %w", path, err)
	case st.Mode&unix.S_IFMT == unix.S_IFLNK:
		err = d.refuseEntry(path, "is a link")
	case st.Mnt_id != d.mount:
		err = d.refuseEntry(path, "is a mount of its own")
	default:
		return fd, st, nil
	}
	_ = unix.Close(fd)
	return -1, nil, err
}

// directoryBelow is below for a directory that only root and this process's
// user may change.
func (d *dataDisk) directoryBelow(dir int, name, path string) (int, error) {
	fd, st, err := d.below(dir, name, path)
	if err != nil {
		return -1, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR {
		err = d.refuseEntry(path, "is not a directory")
	} else {
		err = d.private(st, path)
	}
	if err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	return fd, nil
}

// open holds the permit and the disk and compares the two. Nothing is written.
func (d *dataDisk) open() error {
	if err := d.lockPermit(); err != nil {
		return err
	}
	fd, err := unix.Open(d.root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) {
		return d.refuse(err.Error())
	}
	if err != nil {
		return fmt.Errorf("%w: disk %s at %s: %w", errDiskUnknown, d.id, d.root, err)
	}
	if err := d.mounted(fd); err != nil {
		return err
	}
	return d.hold(fd)
}

// mounted: the held directory is the root of a mounted file system. An old mark
// can lie under the mount point, so the mark does not show this. The kernel's
// word for the root of a mount is not enough either: a unit with
// ProtectSystem=strict and ReadWritePaths=PATH binds PATH onto itself. The root
// field of the mount is then PATH, and "/" for a mounted file system.
func (d *dataDisk) mounted(fd int) error {
	st, err := lookAt(fd)
	if err != nil {
		return fmt.Errorf("disk %s at %s: %w", d.id, d.root, err)
	}
	if st.Attributes_mask&unix.STATX_ATTR_MOUNT_ROOT == 0 {
		return fmt.Errorf("%w: --disk-root needs a kernel that tells mounts apart (5.8)", errDiskRefused)
	}
	mounts, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return fmt.Errorf("%w: --disk-root needs /proc: %w", errDiskUnknown, err)
	}
	if st.Attributes&unix.STATX_ATTR_MOUNT_ROOT == 0 || mountRoot(string(mounts), st.Mnt_id) != "/" {
		return d.refuse("not the root of a mounted file system")
	}
	d.mount = st.Mnt_id
	return d.private(st, d.root)
}

// mountRoot is the root field of mount id in a mountinfo, "" if it is not there.
func mountRoot(mounts string, id uint64) string {
	for line := range strings.Lines(mounts) {
		if f := strings.Fields(line); len(f) > 3 && f[0] == strconv.FormatUint(id, 10) {
			return f[3]
		}
	}
	return ""
}

// maxDiskFile is more than any mark or permit has.
const maxDiskFile = 64 << 10

// readHeld reads the mark or the permit that is held as fd, if it is a plain
// file that only root and this process's user may change.
func (d *dataDisk) readHeld(fd int, path string) ([]byte, error) {
	st, err := lookAt(fd)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, fmt.Errorf("%w: %s is not a plain file", errDiskRefused, path)
	}
	if err := d.private(st, path); err != nil {
		return nil, err
	}
	f, err := os.Open(fdPath(fd))
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", errDiskUnknown, path, err)
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxDiskFile+1))
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", errDiskUnknown, path, err)
	}
	if len(b) > maxDiskFile {
		return nil, fmt.Errorf("%w: %s is longer than %d bytes: that is no mark and no permit", errDiskRefused, path, maxDiskFile)
	}
	return b, nil
}

// hold compares the mark in the directory fd with the permit and holds the
// durable root.
func (d *dataDisk) hold(fd int) error {
	path := filepath.Join(d.root, diskMarkName)
	mark, _, err := d.below(fd, diskMarkName, path)
	if errors.Is(err, unix.ENOENT) {
		return d.refuse("there is no mark")
	}
	if err != nil {
		return err
	}
	b, err := d.readHeld(mark, path)
	_ = unix.Close(mark)
	if err != nil {
		return err
	}
	if err := d.checkMark(b); err != nil {
		return err
	}
	var names []string // from the disk's root down to the durable root
	if d.base != "." {
		names = strings.Split(d.base, "/")
	}
	base := fd
	path = d.root
	for _, name := range names {
		path = filepath.Join(path, name)
		if base, err = d.directoryBelow(base, name, path); errors.Is(err, unix.ENOENT) {
			return fmt.Errorf("%w: disk %s has no directory %s: make it before the first start. Nothing was created", errDiskRefused, d.id, path)
		} else if err != nil {
			return err
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.fd, d.baseFD = fd, base
	return nil
}

// lockPermit takes the shared lock on the permit and keeps it to the end of
// the process: while it is held the disk is not given up. It does not wait:
// whoever started this process tries again.
func (d *dataDisk) lockPermit() error {
	fd, err := unix.Open(d.permit, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if errors.Is(err, unix.ENOENT) {
		return d.refusePermit("there is none")
	}
	if err != nil {
		return fmt.Errorf("%w: the permit %s: %w", errDiskUnknown, d.permit, err)
	}
	return d.holdPermit(fd)
}

// holdPermit locks the open permit fd and compares it with the start. It may
// have been taken back between the opening and the lock.
func (d *dataDisk) holdPermit(fd int) error {
	err := unix.Flock(fd, unix.LOCK_SH|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		return fmt.Errorf("%w: the permit %s: somebody else holds it", errDiskUnknown, d.permit)
	}
	if err != nil {
		return fmt.Errorf("%w: the permit %s: %w", errDiskUnknown, d.permit, err)
	}
	var held, named unix.Stat_t
	if err := unix.Fstat(fd, &held); err != nil {
		return fmt.Errorf("%w: the permit %s: %w", errDiskUnknown, d.permit, err)
	}
	switch err := unix.Lstat(d.permit, &named); {
	case errors.Is(err, unix.ENOENT) || (err == nil && (held.Dev != named.Dev || held.Ino != named.Ino)):
		return d.refusePermit("it was taken back during this start")
	case err != nil:
		return fmt.Errorf("%w: the permit %s: %w", errDiskUnknown, d.permit, err)
	}
	b, err := d.readHeld(fd, d.permit)
	if err != nil {
		return err
	}
	return d.checkPermit(b)
}

func (d *dataDisk) refuseEntry(path, what string) error {
	return fmt.Errorf("%w: %s %s: nothing on the way to the volume's files may lead off disk %s. The record was not written", errDiskRefused, path, what, d.id)
}

// holdVolume holds the volume's own directory, made if it is missing, and
// returns the path that the rest of the process uses as its durable root.
func (d *dataDisk) holdVolume(id string) (string, error) {
	path := filepath.Join(d.root, d.base, id)
	if err := unix.Mkdirat(d.baseFD, id, 0o700); err != nil && !errors.Is(err, unix.EEXIST) {
		return "", fmt.Errorf("%w: %s: %w", errDiskUnknown, path, err)
	}
	fd, err := d.directoryBelow(d.baseFD, id, path)
	if errors.Is(err, unix.ENOENT) {
		err = fmt.Errorf("%w: %s: %w", errDiskUnknown, path, err)
	}
	if err != nil {
		return "", err
	}
	d.volumeFD, d.volume = fd, id
	log.Printf("blockvolume: data disk %s: the volume's directory %s is held as %s", d.id, path, fdPath(fd))
	return fdPath(fd), nil
}

// checkFiles looks once, under the volume's lock and before its store opens, at
// everything in the volume's directory: plain files and directories of this
// disk only, which nobody but this user may change.
func (d *dataDisk) checkFiles() error {
	path := filepath.Join(d.root, d.base, d.volume)
	st, err := lookAt(d.volumeFD) // once more: its mode may have changed since it was held
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if err := d.private(st, path); err != nil {
		return err
	}
	return d.checkDirectory(d.volumeFD, path)
}

func (d *dataDisk) checkDirectory(dir int, path string) error {
	list, err := unix.Openat(dir, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0) // dir itself: it is held without the right to read
	if err != nil {
		return fmt.Errorf("%w: %s: %w", errDiskUnknown, path, err)
	}
	f := os.NewFile(uintptr(list), path)
	defer f.Close()
	names, err := f.Readdirnames(-1)
	if err != nil {
		return fmt.Errorf("%w: %s: %w", errDiskUnknown, path, err)
	}
	for _, name := range names {
		if err := d.checkEntry(dir, name, filepath.Join(path, name)); err != nil {
			return err
		}
	}
	return nil
}

// private: only root and this process's user may change what st describes. An
// access list that lets others write shows in the group's bits.
func (d *dataDisk) private(st *unix.Statx_t, path string) error {
	switch {
	case st.Uid != 0 && int(st.Uid) != os.Geteuid():
		return fmt.Errorf("%w: %s belongs to another user (%d) than root or this process's (%d)", errDiskRefused, path, st.Uid, os.Geteuid())
	case st.Mode&0o022 != 0:
		return fmt.Errorf("%w: %s has mode %04o: others than its user may change it. Take that right away (chmod go-w)", errDiskRefused, path, st.Mode&0o7777)
	}
	return nil
}

func (d *dataDisk) checkEntry(dir int, name, path string) error {
	fd, st, err := d.below(dir, name, path)
	if errors.Is(err, unix.ENOENT) {
		err = fmt.Errorf("%w: %s: %w", errDiskUnknown, path, err)
	}
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	kind := st.Mode & unix.S_IFMT
	if kind != unix.S_IFREG && kind != unix.S_IFDIR {
		return d.refuseEntry(path, "is neither a plain file nor a directory")
	}
	if err := d.private(st, path); err != nil {
		return err
	}
	if kind == unix.S_IFDIR {
		return d.checkDirectory(fd, path)
	}
	return nil
}

// stillMounted: the disk's place shows the same directory of the same mount as
// the one that is held.
func (d *dataDisk) stillMounted() error {
	var held, now unix.Statx_t
	const want = unix.STATX_INO | unix.STATX_MNT_ID
	if err := statx(d.fd, "", unix.AT_EMPTY_PATH, want, &held); err != nil {
		return fmt.Errorf("%w: disk %s: %w", errDiskUnknown, d.id, err)
	}
	err := statx(unix.AT_FDCWD, d.root, 0, want, &now)
	gone := errors.Is(err, unix.ENOENT)
	if err != nil && !gone {
		return fmt.Errorf("%w: disk %s at %s: %w", errDiskUnknown, d.id, d.root, err)
	}
	if err := told(&held, want); err != nil {
		return err
	}
	if !gone {
		if err := told(&now, want); err != nil {
			return err
		}
	}
	if gone || held.Mnt_id != now.Mnt_id || held.Ino != now.Ino || held.Dev_major != now.Dev_major || held.Dev_minor != now.Dev_minor {
		return fmt.Errorf("%w: %s no longer shows disk %s: it was unmounted or covered while the volume opened. The record was not written. Mount the disk again and start again; do not restore before", errDiskRefused, d.root, d.id)
	}
	return nil
}
