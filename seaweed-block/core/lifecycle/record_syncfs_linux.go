//go:build linux

package lifecycle

import (
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

var recordBatchSyncfsSupported = detectRecordSyncfs()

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
