//go:build linux

package weed_server

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestWriteToFile_FailsOnWritebackError(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "vol_42.idx")
	// sync_file_range fails on a FIFO, standing in for a failed writeback.
	if err := unix.Mkfifo(dst, 0o644); err != nil {
		t.Fatal(err)
	}
	// fsync fails on a FIFO too; let the writeback report the failure.
	syncFile := syncCopiedFile
	t.Cleanup(func() { syncCopiedFile = syncFile })
	syncCopiedFile = func(*os.File) error { return nil }
	go func() {
		r, err := os.Open(dst)
		if err != nil {
			return
		}
		defer r.Close()
		_, _ = io.Copy(io.Discard, r)
	}()
	stream := &fakeCopyFileStream{
		responses: []*volume_server_pb.CopyFileResponse{{FileContent: []byte("data"), ModifiedTsNs: 1234567890}},
	}

	if _, err := writeToFile(stream, dst, util.NewWriteThrottler(0), false, false, nil); err == nil {
		t.Fatal("writeToFile succeeded after a failed writeback")
	}
	if _, err := os.Lstat(dst); !os.IsNotExist(err) {
		t.Errorf("incomplete file should be removed; stat err = %v", err)
	}
}
