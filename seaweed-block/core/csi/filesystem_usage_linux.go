package csi

import (
	"context"
	"os"

	"golang.org/x/sys/unix"
)

// FilesystemUsage answers from the counters the filesystem keeps in memory, so
// it does not wait for a volume that has stopped answering.
func (r *realMountUtil) FilesystemUsage(_ context.Context, path string) (FilesystemUsage, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return FilesystemUsage{}, &os.PathError{Op: "statfs", Path: path, Err: err}
	}
	block := uint64(st.Bsize)
	return FilesystemUsage{
		TotalBytes:     int64(st.Blocks * block),
		UsedBytes:      int64((st.Blocks - st.Bfree) * block),
		AvailableBytes: int64(st.Bavail * block),
		TotalInodes:    int64(st.Files),
		UsedInodes:     int64(st.Files - st.Ffree),
		FreeInodes:     int64(st.Ffree),
	}, nil
}
