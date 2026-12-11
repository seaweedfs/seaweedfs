package mount

import (
	"context"
	"fmt"
	"syscall"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// lockAppendHandleAttempts bounds how often lockAppendHandleForChange starts
// over when a write lands while it takes the lock.
const lockAppendHandleAttempts = 3

// lockAppendHandleForChange gives fh the -dlm handle lock before a change that
// is not an append (a truncate, a growing fallocate). Under -dlm an O_APPEND
// open on a filer that checks the append conditions holds no lock, and such a
// change publishes through the ordinary flush, which needs it. In order:
// the handle's appended bytes go out as records through the append path; the
// lock is taken as an open takes it; the stored entry is read and adopted,
// with nothing dirty to merge into it. The lock is then held to the close, as
// for any writer. The caller holds none of the handle's locks.
func (wfs *WFS) lockAppendHandleForChange(fh *FileHandle, uid, gid uint32) fuse.Status {
	if wfs.lockClient == nil || !wfs.fhMap.hasAppendOpen(fh) {
		return fuse.OK
	}
	for attempt := 0; attempt < lockAppendHandleAttempts; attempt++ {
		active := wfs.fhLockTable.AcquireLock("lockAppendHandleForChange", fh.fh, util.SharedLock)
		locked := fh.dlmLock != nil
		wfs.fhLockTable.ReleaseLock(fh.fh, active)
		if locked {
			return fuse.OK
		}
		if st := wfs.doFlush(context.Background(), fh, uid, gid, false, metadataFlushTimeout); st != fuse.OK {
			return st
		}
		path := fh.FullPath()
		lock := wfs.lockClient.NewBlockingLongLivedLock(string(path), fmt.Sprintf("mount-%d", wfs.signature), lock_manager.LiveLockTTL)
		if lock == nil {
			return fuse.Status(syscall.EAGAIN)
		}
		if st, done := wfs.adoptUnderNewLock(fh, path, lock); done {
			return st
		}
	}
	return fuse.Status(syscall.EAGAIN)
}

// adoptUnderNewLock installs lock on fh and adopts the stored entry, under the
// handle's lock. done is false, and lock released, when a write landed since
// the flush: the caller publishes it and starts over.
func (wfs *WFS) adoptUnderNewLock(fh *FileHandle, path util.FullPath, lock *cluster.LiveLock) (status fuse.Status, done bool) {
	active := wfs.fhLockTable.AcquireLock("lockAppendHandleForChange", fh.fh, util.ExclusiveLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, active)
	if fh.dlmLock != nil {
		lock.Stop()
		return fuse.OK, true
	}
	if fh.dirtyMetadata || fh.dirtyContent || fh.appendUnsettled {
		lock.Stop()
		return fuse.OK, false
	}
	fh.dlmLock = lock
	glog.V(1).Infof("DLM lock acquired for %s before a change that is not an append", path)
	stored, version, err := wfs.lookupFilerEntry(context.Background(), path)
	if err != nil {
		glog.Errorf("%s: read the entry after taking the lock: %v", path, err)
		return fuse.EIO, true
	}
	if replacedSince(fh.baseEntry.Load(), stored) {
		// Another file is at the name: the change would land on it.
		return fuse.EIO, true
	}
	wfs.adoptAppendedEntry(fh, path, stored, version)
	wfs.dropKernelFileCache(fh.inode)
	return fuse.OK, true
}
