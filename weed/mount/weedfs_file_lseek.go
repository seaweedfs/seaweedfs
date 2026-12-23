package mount

import (
	"context"
	"syscall"

	"github.com/seaweedfs/seaweedfs/weed/util"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// These are non-POSIX extensions
const (
	SEEK_DATA uint32 = 3 // seek to next data after the offset
	SEEK_HOLE uint32 = 4 // seek to next hole after the offset
	ENXIO            = fuse.Status(syscall.ENXIO)
)

// Lseek finds next data or hole segments after the specified offset
// See https://man7.org/linux/man-pages/man2/lseek.2.html
func (wfs *WFS) Lseek(cancel <-chan struct{}, in *fuse.LseekIn, out *fuse.LseekOut) fuse.Status {
	// not a documented feature
	if in.Padding != 0 {
		return fuse.EINVAL
	}

	if in.Whence != SEEK_DATA && in.Whence != SEEK_HOLE {
		return fuse.EINVAL
	}

	// file must exist
	fh := wfs.GetHandle(FileHandleId(in.Fh))
	if fh == nil {
		return fuse.EBADF
	}

	// lock the file until the proper offset was calculated
	fhActiveLock := fh.wfs.fhLockTable.AcquireLock("Lseek", fh.fh, util.SharedLock)
	defer fh.wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)

	// A remote download can replace the group under the shared handle lock.
	fh.entryLock.RLock()
	defer fh.entryLock.RUnlock()

	// Upload workers append chunks under the entry lock.
	entry := fh.GetEntry()
	entry.RLock()
	fileSize := int64(filer.FileSize(entry.Entry))
	// Inline content and an uncached remote file's data are not in the chunk group.
	dataOutsideChunks := len(entry.Entry.GetContent()) > 0 || entry.Entry.IsInRemoteOnly()
	entry.RUnlock()
	offset := max(int64(in.Offset), 0)

	glog.V(4).Infof(
		"Lseek %s fh %d in [%d,%d], whence %d",
		fh.FullPath(), fh.fh, offset, fileSize, in.Whence,
	)

	// can neither seek beyond file nor seek to a hole at the end of the file with SEEK_DATA
	if offset > fileSize {
		return ENXIO
	} else if in.Whence == SEEK_DATA && offset == fileSize {
		return ENXIO
	}

	// Pending uploads are not in the chunk group either; report one data
	// range up to the end of the file, as lseek(2) allows. The same for what
	// a failed upload dropped: a copy that skips holes has to meet the error.
	if fh.hasDirtySSEStageLocked() || dataOutsideChunks || fh.dirtyPages.HasPendingUploads() || fh.dirtyPages.HasLostUploads() {
		if in.Whence == SEEK_DATA {
			out.Offset = uint64(offset)
		} else {
			out.Offset = uint64(fileSize)
		}
		return fuse.OK
	}

	// Create a context that will be cancelled when the cancel channel receives a signal
	ctx, cancelFunc := context.WithCancel(context.Background())
	defer cancelFunc() // Ensure cleanup

	go func() {
		select {
		case <-cancel:
			cancelFunc()
		case <-ctx.Done():
			// Clean exit when lseek operation completes
		}
	}()

	// search chunks for the offset
	fh.refreshChunkView()
	found, offset, err := fh.entryChunkGroup.SearchChunks(ctx, offset, fileSize, in.Whence)
	if err != nil {
		glog.Errorf("Lseek %s: %v", fh.FullPath(), err)
		return fuse.EIO
	}
	if found {
		out.Offset = uint64(offset)
		return fuse.OK
	}

	if in.Whence == SEEK_DATA {
		return ENXIO
	}

	// If no explicit hole was found, the hole after the final data range is
	// implicit and starts at the end of the file.
	out.Offset = uint64(fileSize)
	return fuse.OK
}
