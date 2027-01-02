package mount

import (
	"syscall"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// See https://man7.org/linux/man-pages/man2/fallocate.2.html
const FALLOC_FL_KEEP_SIZE uint32 = 0x01

// Fallocate allocates space for an open file. Volume space is assigned when a
// write is flushed, so nothing can be reserved up front; only a range past the
// end of the file has an effect, growing it the way a truncate would.
func (wfs *WFS) Fallocate(cancel <-chan struct{}, in *fuse.FallocateIn) (code fuse.Status) {

	// ENOSYS makes the kernel stop sending FUSE_FALLOCATE for every mode, so a
	// mode we cannot honor has to be refused on its own.
	if in.Mode&^FALLOC_FL_KEEP_SIZE != 0 {
		return fuse.ENOTSUP
	}

	fh := wfs.GetHandle(FileHandleId(in.Fh))
	if fh == nil {
		return fuse.EBADF
	}

	fhActiveLock := fh.wfs.fhLockTable.AcquireLock("Fallocate", fh.fh, util.ExclusiveLock)
	defer fh.wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	if wfs.shuttingDown.Load() {
		return fuse.EIO
	}

	entry := fh.GetEntry().GetEntry()
	if entry == nil {
		return fuse.ENOENT
	}

	newFileSize := in.Offset + in.Length
	if in.Mode&FALLOC_FL_KEEP_SIZE != 0 || newFileSize <= uint64(fh.servedSize()) {
		return fuse.OK
	}

	if wfs.isOverQuotaAfter(newFileSize - uint64(fh.servedSize())) {
		return fuse.Status(syscall.ENOSPC)
	}

	if code := wfs.refuseFallocate(fh, entry); code != fuse.OK {
		return code
	}

	if err := fh.cacheRemoteOnlyEntry(cancel); err != nil {
		glog.Errorf("fallocate %s: %v", fh.FullPath(), err)
		return fuse.EIO
	}
	entry = fh.GetEntry().GetEntry()
	if code := wfs.refuseFallocate(fh, entry); code != fuse.OK {
		return code
	}
	oldFileSize := uint64(fh.servedSize())
	if newFileSize <= oldFileSize {
		return fuse.OK
	}

	glog.V(4).Infof("Fallocate %s fh %d grow to %d", fh.FullPath(), fh.fh, newFileSize)

	// Content inside the entry reads no further than itself: it becomes a
	// write of the handle's, before the file grows past it.
	now := time.Now()
	if err := fh.bufferInlineContent(entry, now.UnixNano()); err != nil {
		glog.Errorf("%v", err)
		return writeErrorToFuseStatus(err)
	}
	entry.Attributes.FileSize = newFileSize
	fh.noteGrow(newFileSize)
	// The size it sets is not a record: the flush is the ordinary one.
	fh.nonAppendWrite = true
	// The writes that fill the range will not grow the file, so they charge
	// nothing; the growth is counted here or the quota never sees it.
	wfs.AddUncommittedBytes(int64(newFileSize - oldFileSize))

	entry.Attributes.Mtime = now.Unix()
	entry.Attributes.MtimeNs = int32(now.Nanosecond())
	entry.Attributes.Ctime = now.Unix()
	entry.Attributes.CtimeNs = int32(now.Nanosecond())
	fh.GetEntry().UpdateEntry(filer.ResetResizedDigest)

	fh.dirtyMetadata.Store(true)
	fh.changedHere()
	wfs.invalidateOpenMtimeCache(in.NodeId)

	return fuse.OK
}

func (wfs *WFS) refuseFallocate(fh *FileHandle, entry *filer_pb.Entry) fuse.Status {
	if wormEnforced, _ := wfs.wormEnforcedForEntry(fh.FullPath(), entry); wormEnforced {
		return fuse.EPERM
	}
	if wfs.option.SSES3CSIWrite || fh.sseStage != nil || fh.GetEntry().sseType() != filer_pb.SSEType_NONE {
		// Plain zeros after an S3 object's ciphertext corrupt it, and a
		// staged handle's size is its stage's, as in resizeEntry.
		return fuse.ENOTSUP
	}
	return fuse.OK
}
