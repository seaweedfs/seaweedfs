//go:build linux

package lifecycle

import (
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

var recordKernelSyncfsErrors = detectRecordSyncfs()

// recordBatchSyncfsSupported reports whether syncfs on dir's filesystem
// returns the writeback errors a per-file fsync would. Overlay, FUSE and
// network mounts keep per-file fsync: syncfs does not reach their backing files.
func recordBatchSyncfsSupported(dir string) bool {
	if !recordKernelSyncfsErrors {
		return false
	}
	var st unix.Statfs_t
	if unix.Statfs(dir, &st) != nil {
		return false
	}
	fsType := uint32(st.Type)
	if hooks := durableRecordHooksForTest.Load(); hooks != nil && hooks.statfsType != nil {
		fsType = hooks.statfsType(dir, fsType)
	}
	return filesystemReportsSyncfsErrors(fsType)
}

func filesystemReportsSyncfsErrors(fsType uint32) bool {
	switch fsType {
	case unix.EXT4_SUPER_MAGIC, unix.XFS_SUPER_MAGIC, unix.BTRFS_SUPER_MAGIC, unix.TMPFS_MAGIC:
		return true
	}
	return false
}

func detectRecordSyncfs() bool {
	var u unix.Utsname
	if unix.Uname(&u) != nil {
		return false
	}
	return kernelHasSyncfsErrors(unix.ByteSliceToString(u.Release[:]))
}

func kernelHasSyncfsErrors(release string) bool {
	parts := strings.SplitN(release, ".", 3)
	if len(parts) < 2 {
		return false
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return false
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		return false
	}
	return major > 5 || major == 5 && minor >= 8
}

func syncRecordFilesystem(fd *os.File) error { return unix.Syncfs(int(fd.Fd())) }
