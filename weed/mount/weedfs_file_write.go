package mount

import (
	"net/http"
	"syscall"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// isAppendWrite honors current F_SETFL flags; adapters without flags use the open.
func (wfs *WFS) isAppendWrite(in *fuse.WriteIn) bool {
	if in.Flags != 0 {
		return in.Flags&syscall.O_APPEND != 0
	}
	return wfs.fhMap.isAppendHandle(FileHandleId(in.Fh))
}

/**
 * Write data
 *
 * Write should return exactly the number of bytes requested
 * except on error.  An exception to this is when the file has
 * been opened in 'direct_io' mode, in which case the return value
 * of the write system call will reflect the return value of this
 * operation.
 *
 * Unless FUSE_CAP_HANDLE_KILLPRIV is disabled, this method is
 * expected to reset the setuid and setgid bits.
 *
 * fi->fh will contain the value set by the open method, or will
 * be undefined if the open method didn't set any value.
 *
 * Valid replies:
 *   fuse_reply_write
 *   fuse_reply_err
 *
 * @param req request handle
 * @param ino the inode number
 * @param buf data to write
 * @param size number of bytes to write
 * @param off offset to write to
 * @param fi file information
 */
func (wfs *WFS) Write(cancel <-chan struct{}, in *fuse.WriteIn, data []byte) (written uint32, code fuse.Status) {
	fh := wfs.GetHandle(FileHandleId(in.Fh))
	var givenUp uint64
	if fh != nil && wfs.isSyncDirectWrite(fh, in) {
		givenUp = fh.givenUp.Load()
		// After the handle's lock is released: the flush takes it.
		defer func() {
			if code == fuse.OK {
				code = wfs.flushAndFollow(fh, FileHandleId(in.Fh), in.Uid, in.Gid, false)
				fh.awaitDirSaved()
				// A flush in parallel may have given these bytes up first.
				if code == fuse.OK && wfs.fhMap.takeAppendLost(fh, FileHandleId(in.Fh), givenUp) {
					code = fuse.EIO
				}
			}
		}()
	}

	if wfs.option.SSES3CSIWrite {
		if fh == nil {
			return 0, fuse.EBADF
		}
		ctx, close := ctxFromCancel(cancel)
		defer close()
		if code := wfs.stageCSIEncryptedWrite(ctx, fh, in.Offset, data, wfs.isAppendWrite(in)); code != fuse.OK {
			return 0, code
		}
		return uint32(len(data)), fuse.OK
	}

	// Check quota including uncommitted writes for real-time enforcement
	if wfs.IsOverQuotaWithUncommitted() {
		return 0, fuse.Status(syscall.ENOSPC)
	}

	if fh == nil {
		return 0, fuse.ENOENT
	}

	fh.dirtyPages.writerPattern.MonitorWriteAt(int64(in.Offset), int(in.Size))

	fhActiveLock := fh.wfs.fhLockTable.AcquireLock("Write", fh.fh, util.ExclusiveLock)
	defer fh.wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	// Bytes are given up under this lock, so none of these yet.
	givenUp = fh.givenUp.Load()
	if wfs.shuttingDown.Load() {
		return 0, fuse.EIO
	}

	entry := fh.GetEntry()
	if entry == nil {
		return 0, fuse.OK
	}
	// Plain bytes among an S3 object's ciphertext corrupt it, and the
	// object keeps its key metadata, so S3 would decrypt them into garbage.
	// A truncate to zero first clears the encryption and lets writes in.
	if entry.sseType() != filer_pb.SSEType_NONE {
		return 0, fuse.ENOTSUP
	}

	if err := fh.cacheRemoteOnlyEntry(cancel); err != nil {
		glog.Errorf("write %s: %v", fh.FullPath(), err)
		return 0, fuse.EIO
	}
	// The cache may have installed a newer entry of the file, encrypted since.
	if entry.sseType() != filer_pb.SSEType_NONE {
		return 0, fuse.ENOTSUP
	}
	// After the cache, whose chunks carry the filer's time.
	writeNow := time.Now()
	tsNs := fh.writeTsNs(writeNow.UnixNano())

	// The bytes the filer kept inside the entry, as a write before this one.
	if err := fh.bufferInlineContent(entry.Entry, tsNs); err != nil {
		glog.Errorf("%v", err)
		return 0, writeErrorToFuseStatus(err)
	}

	// Size and times cover only the bytes buffered, or the next flush
	// publishes a hole where the data should be. A partly buffered write
	// is reported as a short write, or as an error to kernel writeback,
	// which ignores the count.
	offset := int64(in.Offset)
	appends := wfs.isAppendWrite(in)
	if wfs.isDirectAppend(in) {
		// The kernel's idea of the end may be behind another mount's records.
		offset = int64(entry.Attributes.FileSize)
	} else if appends && in.WriteFlags&fuse.WRITE_CACHE == 0 && offset < int64(entry.Attributes.FileSize) {
		// So it is here. Not every flush has the filer place these bytes: the
		// periodic one does not, nor is there an append to inline content.
		offset = int64(entry.Attributes.FileSize)
		wfs.dropKernelFileCache(fh.inode)
	}
	buffered, err := fh.dirtyPages.AddPage(offset, data, fh.dirtyPages.writerPattern.IsSequentialMode(), tsNs)
	if err != nil {
		glog.Errorf("AddPage error: %v", err)
		if buffered == 0 {
			return 0, writeErrorToFuseStatus(err)
		}
		data = data[:buffered]
	}
	fh.pageWrites.Add(1)

	if !appends {
		fh.nonAppendWrite = true
	}
	// Only an append past all locally owned bytes needs the stored EOF guard.
	if offset > int64(entry.Attributes.FileSize) && appends {
		if !fh.pendingAppend || uint64(offset) < fh.pendingAppendOffset {
			fh.pendingAppendOffset = uint64(offset)
		}
		fh.pendingAppend = true
	}
	oldFileSize := int64(entry.Attributes.FileSize)
	newFileSize := max(offset+int64(len(data)), oldFileSize)
	if appends && in.WriteFlags&fuse.WRITE_CACHE == 0 {
		fh.noteAppend(in.Offset, uint64(offset), uint64(len(data)), uint64(oldFileSize))
	} else {
		fh.stream = appendStream{}
	}
	entry.Attributes.FileSize = uint64(newFileSize)
	entry.ClearContentDigest()

	// POSIX: writes update mtime and ctime. Stamp the entry now so the
	// flush path persists the write time rather than overwriting any
	// user-set mtime (e.g., utimes/touch -m -d) at flush time.
	entry.Attributes.Mtime = writeNow.Unix()
	entry.Attributes.MtimeNs = int32(writeNow.Nanosecond())
	entry.Attributes.Ctime = writeNow.Unix()
	entry.Attributes.CtimeNs = int32(writeNow.Nanosecond())

	// Track uncommitted bytes for real-time quota enforcement.
	// Only count the new bytes being added beyond the current file size.
	if newFileSize > oldFileSize {
		wfs.AddUncommittedBytes(newFileSize - oldFileSize)
	}

	written = uint32(len(data))

	if offset == 0 {
		// detect mime type
		fh.contentType = http.DetectContentType(data)
	}

	fh.dirtyMetadata.Store(true)
	fh.dirtyContent = true
	fh.changedHere()

	// Invalidate the mtime cache so the next Open will not set FOPEN_KEEP_CACHE.
	wfs.invalidateOpenMtimeCache(in.NodeId)

	// POSIX: a write by a caller other than root clears the SUID and SGID
	// bits. For an unknown caller the kernel decides: it clears the bits
	// itself before a buffered write, and flags a direct I/O write by a
	// caller without CAP_FSETID.
	killSetId := in.Uid != 0
	if in.Uid == unknownCallerId {
		killSetId = in.WriteFlags&fuse.WRITE_KILL_SUIDGID != 0
	}
	if killSetId && entry.Attributes.FileMode&0o6000 != 0 {
		entry.Lock()
		entry.Attributes.FileMode &^= 0o6000
		entry.Unlock()
	}

	if IsDebugFileReadWrite {
		// print("+")
		fh.mirrorFile.WriteAt(data, offset)
	}

	if err != nil && in.WriteFlags&fuse.WRITE_CACHE != 0 {
		return 0, writeErrorToFuseStatus(err)
	}
	return written, fuse.OK
}
