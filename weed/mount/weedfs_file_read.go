package mount

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"syscall"

	"github.com/seaweedfs/seaweedfs/weed/mount/page_writer"
	"github.com/seaweedfs/seaweedfs/weed/util"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

/**
 * Read data
 *
 * Read should send exactly the number of bytes requested except
 * on EOF or error, otherwise the rest of the data will be
 * substituted with zeroes.  An exception to this is when the file
 * has been opened in 'direct_io' mode, in which case the return
 * value of the read system call will reflect the return value of
 * this operation.
 *
 * fi->fh will contain the value set by the open method, or will
 * be undefined if the open method didn't set any value.
 *
 * Valid replies:
 *   fuse_reply_buf
 *   fuse_reply_iov
 *   fuse_reply_data
 *   fuse_reply_err
 *
 * @param req request handle
 * @param ino the inode number
 * @param size number of bytes to read
 * @param off offset to read from
 * @param fi file information
 */
func (wfs *WFS) Read(cancel <-chan struct{}, in *fuse.ReadIn, buff []byte) (fuse.ReadResult, fuse.Status) {
	fh := wfs.GetHandle(FileHandleId(in.Fh))
	if fh == nil {
		return nil, fuse.ENOENT
	}

	buffered := in.ReadFlags&fuse.READ_LOCKOWNER == 0
	if buffered && fh.formerEnd.readBegins(int64(in.Offset), int64(in.Size)) {
		go fh.tellLonger() // a notify can wait for this read
	}
	fhActiveLock := fh.wfs.fhLockTable.AcquireLock("Read", fh.fh, util.SharedLock)
	defer func() { fh.wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock) }()
	if buffered {
		defer fh.formerEnd.readEnds(int64(in.Offset), int64(in.Size))
	}

	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()

	offset := int64(in.Offset)
	totalRead, err := readDataByFileHandleWithContext(ctx, buff, fh, offset)
	// A conditional GET on a dirty stage can race our own delayed POST.
	// The generic entry refresh cannot replace a dirty handle. Drop the
	// shared lock before reconciling and retry at most once.
	staged := fh.sseStage
	if err != nil && staged != nil && staged.partial != nil && ctx.Err() == nil && sseRevisionGone(err) {
		etag, path := staged.partial.etag, staged.partial.path
		fh.wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
		fhActiveLock = fh.wfs.fhLockTable.AcquireLock("reconcileSSERead", fh.fh, util.ExclusiveLock)
		if wfs.GetHandle(FileHandleId(in.Fh)) != fh {
			return nil, fuse.EBADF
		}
		// A peer rename can change the GET target without changing the ETag.
		if fh.sseStage == staged && staged.partial != nil && staged.partial.etag == etag && staged.partial.path == path {
			if st := wfs.recoverCSIReadLocked(ctx, fh, staged); st != fuse.OK {
				if ctx.Err() != nil {
					return nil, fuse.EINTR
				}
				return nil, st
			}
		}
		totalRead, err = readDataByFileHandleWithContext(ctx, buff, fh, offset)
		if sseRevisionGone(err) && ctx.Err() == nil {
			return nil, fuse.Status(syscall.ESTALE)
		}
	}
	// A failed read of buffered dirty data is not retried after a refresh: the
	// filer entry has no say over bytes that are only in the swap file.
	if staged == nil && err != nil && err != errNativeSSERead && err != errSSES3Permission && !errors.Is(err, page_writer.ErrDirtyDataUnreadable) && ctx.Err() == nil {
		// The chunk views a read resolves can name data a concurrent overwrite
		// already replaced: the filer queues replaced file ids for deletion at
		// commit while this handle only learns the new list when the metadata
		// event lands. Refreshing the entry installs the chunks that exist;
		// it takes the exclusive handle lock, so drop the shared one first.
		fh.wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
		retry := fh.refreshEntryForRead(ctx)
		fhActiveLock = fh.wfs.fhLockTable.AcquireLock("Read", fh.fh, util.SharedLock)
		if retry && ctx.Err() == nil {
			totalRead, err = readDataByFileHandleWithContext(ctx, buff, fh, offset)
		}
	}
	if err != nil {
		if err == errNativeSSERead {
			return nil, fuse.ENOTSUP
		}
		if err == errSSES3Permission {
			return nil, fuse.EACCES
		}
		// The kernel's FUSE contract answers an interrupted request with EINTR
		// on the original request, never EIO. Interrupts come from any signal
		// the reader handles, Go's preemption SIGURG included, so they are
		// routine and not worth a warning.
		if ctx.Err() != nil {
			glog.V(3).Infof("file handle read %s %d: interrupted: %v", fh.FullPath(), totalRead, err)
			return nil, fuse.EINTR
		}
		glog.Warningf("file handle read %s %d: %v", fh.FullPath(), totalRead, err)
		return nil, fuse.EIO
	}

	if IsDebugFileReadWrite {
		// print(".")
		mirrorData := make([]byte, totalRead)
		fh.mirrorFile.ReadAt(mirrorData, offset)
		if bytes.Compare(mirrorData, buff[:totalRead]) != 0 {

			againBuff := make([]byte, len(buff))
			againRead, _ := readDataByFileHandleWithContext(ctx, againBuff, fh, offset)
			againCorrect := bytes.Compare(mirrorData, againBuff[:againRead]) == 0
			againSame := bytes.Compare(buff[:totalRead], againBuff[:againRead]) == 0

			fmt.Printf("\ncompare %v [%d,%d) size:%d againSame:%v againCorrect:%v\n", fh.mirrorFile.Name(), offset, offset+totalRead, totalRead, againSame, againCorrect)
			//fmt.Printf("read mirrow data: %v\n", mirrorData)
			//fmt.Printf("read actual data: %v\n", againBuff[:totalRead])
		}
	}

	// A direct read is answered short as it is: the program takes that for the
	// end of the file, or the kernel follows up with a buffered one.
	if totalRead < int64(len(buff)) && buffered {
		if totalRead, err = fh.readFormer(ctx, buff, offset, totalRead); err != nil {
			if ctx.Err() != nil {
				return nil, fuse.EINTR
			}
			glog.V(0).Infof("file handle read %s at %d: %v", fh.FullPath(), offset, err)
			return nil, fuse.Status(syscall.ESTALE)
		}
	}

	return fuse.ReadResultData(buff[:totalRead]), fuse.OK
}

func readDataByFileHandle(buff []byte, fhIn *FileHandle, offset int64) (int64, error) {
	// read data from source file
	size := len(buff)
	fhIn.lockForRead(offset, size)
	defer fhIn.unlockForRead(offset, size)

	n, tsNs, err := fhIn.readFromChunks(buff, offset)
	if err == nil || err == io.EOF {
		maxStop, dirtyErr := fhIn.readFromDirtyPages(buff, offset, tsNs)
		if dirtyErr != nil {
			// Buffered bytes of this range cannot be read back: the read
			// must fail rather than return the stored chunks or zeros.
			return 0, dirtyErr
		}
		n = max(maxStop-offset, n)
	}
	if err == io.EOF {
		err = nil
	}
	return n, err
}

func readDataByFileHandleWithContext(ctx context.Context, buff []byte, fhIn *FileHandle, offset int64) (int64, error) {
	// read data from source file
	size := len(buff)
	fhIn.lockForRead(offset, size)
	defer fhIn.unlockForRead(offset, size)

	n, tsNs, err := fhIn.readFromChunksWithContext(ctx, buff, offset)
	if err == nil || err == io.EOF {
		maxStop, dirtyErr := fhIn.readFromDirtyPages(buff, offset, tsNs)
		if dirtyErr != nil {
			// Buffered bytes of this range cannot be read back: the read
			// must fail rather than return the stored chunks or zeros.
			return 0, dirtyErr
		}
		n = max(maxStop-offset, n)
	}
	if err == io.EOF {
		err = nil
	}
	return n, err
}
