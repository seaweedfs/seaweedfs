package csi

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestFilesystemUsageIsWhatStatfsSays(t *testing.T) {
	dir := t.TempDir()
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		t.Fatal(err)
	}
	got, err := new(realMountUtil).FilesystemUsage(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(st.Blocks) * int64(st.Bsize); got.TotalBytes != want || got.TotalBytes == 0 {
		t.Errorf("total %d bytes; statfs says %d", got.TotalBytes, want)
	}
	if got.UsedBytes < 0 || got.AvailableBytes < 0 || got.UsedBytes+got.AvailableBytes > got.TotalBytes {
		t.Errorf("used %d and available %d do not fit in %d bytes", got.UsedBytes, got.AvailableBytes, got.TotalBytes)
	}
	if got.UsedInodes+got.FreeInodes != got.TotalInodes {
		t.Errorf("used %d and free %d inodes are not the %d there are", got.UsedInodes, got.FreeInodes, got.TotalInodes)
	}

	if _, err := new(realMountUtil).FilesystemUsage(context.Background(), filepath.Join(dir, "gone")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a path that does not exist: %v; want os.ErrNotExist", err)
	}
}
