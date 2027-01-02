package mount

import (
	"context"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
)

// asyncFlushItem holds the data needed for a background flush work item.
type asyncFlushItem struct {
	fh   *FileHandle
	done chan struct{}
}

// startAsyncFlushWorkers launches a fixed pool of goroutines that process
// background flush work items from asyncFlushCh. This bounds the number of
// concurrent flush operations to prevent resource exhaustion (connections,
// goroutines) when many files are closed rapidly (e.g., cp -r with writebackCache).
func (wfs *WFS) startAsyncFlushWorkers(numWorkers int) {
	wfs.asyncFlushCh = make(chan *asyncFlushItem, numWorkers*4)
	for i := 0; i < numWorkers; i++ {
		go wfs.asyncFlushWorker()
	}
}

func (wfs *WFS) asyncFlushWorker() {
	for item := range wfs.asyncFlushCh {
		wfs.processAsyncFlushItem(item)
	}
}

func (wfs *WFS) processAsyncFlushItem(item *asyncFlushItem) {
	defer wfs.asyncFlushWg.Done()
	defer func() {
		// Remove from fhMap first (so AcquireFileHandle creates a fresh handle).
		wfs.fhMap.RemoveFileHandle(item.fh.fh, item.fh.inode)
		// Then signal completion (unblocks waitForPendingAsyncFlush).
		close(item.done)
		wfs.pendingAsyncFlushMu.Lock()
		delete(wfs.pendingAsyncFlush, item.fh.inode)
		wfs.pendingAsyncFlushMu.Unlock()
		if item.fh.kernelInodeOld.Load() {
			go wfs.renewKernelInode(item.fh.inode, item.fh.lastKnownPath())
		}
	}()
	wfs.completeAsyncFlush(item.fh)
}

// completeAsyncFlush performs the deferred data upload and metadata flush
// that was skipped in doFlush() for writebackCache mode.
//
// This enables close() to return immediately for small file workloads (e.g., rsync),
// while the actual I/O happens concurrently in the background.
func (wfs *WFS) completeAsyncFlush(fh *FileHandle) {
	glog.V(4).Infof("completeAsyncFlush inode %d fh %d saved=%s dirtyMetadata=%v isRenamed=%v",
		fh.inode, fh.fh, fh.lastKnownPath(), fh.dirtyMetadata.Load(), fh.isRenamed.Load())

	// Phase 1: Flush dirty pages — seals writable chunks, uploads to volume servers, and waits.
	// Writeback uploads retry transient errors until they succeed, so a failure here
	// is a permanent one and the chunk data has been freed.
	if err := fh.dirtyPages.FlushData(); err != nil {
		glog.Errorf("completeAsyncFlush inode %d: data flush failed: %v", fh.inode, err)
		(&contentPublication{failure: fh.writebackContentError}).abandon()
		// Data is lost at this point. Proceed to cleanup to avoid resource leaks and unmount hangs.
	} else if fh.dirtyMetadata.Load() {
		// Phase 2: Flush metadata unless the file was explicitly unlinked.
		//
		// isDeleted is set by the Unlink handler when it finds a draining
		// handle.  In that case the filer entry is already gone and
		// flushing would recreate it.  The uploaded chunks become orphans
		// and are cleaned up by volume.fsck.
		//
		// A rename whose outcome is unknown is read under the publication
		// lock instead: a retry at the filer may still settle it.
		if wfs.handleDeleted(fh) {
			glog.V(3).Infof("completeAsyncFlush inode %d: file was unlinked, skipping metadata flush", fh.inode)
		} else if savedPath := fh.lastKnownPath(); !fh.unpublishedCreate() && !wfs.savedPathOwned(fh, savedPath) &&
			!wfs.refreshLinkedHandle(fh, fh.baseEntry.Load().GetHardLinkId()) && len(fh.baseEntry.Load().GetHardLinkId()) == 0 {
			// The saved path no longer maps to this inode — the file was
			// renamed (or deleted and recreated). Flushing metadata under
			// the old path would re-insert a stale entry into the meta
			// cache, breaking git's lock file protocol. An unpublished
			// create has no stored entry to go stale: its flush creates the
			// entry only if the name is free, or is refused and retained. A
			// file the kernel has forgotten had the name last: its flush is
			// refused as well when another file is there by now.
			// A hard-linked file goes on under a name its inode still has.
			// It can live on under one not known here as well: its flush is
			// then refused and retained, too.
			glog.V(3).Infof("completeAsyncFlush inode %d: saved path %s no longer maps to this inode, skipping metadata flush",
				fh.inode, savedPath)
		} else {
			// Resolve the current path for metadata flush.
			//
			// Try GetPath first — it reflects any rename that happened
			// after close().  If the inode mapping is gone (Forget
			// dropped it after the kernel's lookup count hit zero), fall
			// back to the last path saved on the handle. Rename keeps
			// that fallback current, so it is always the newest known path.
			//
			// Forget does NOT mean the file was deleted — it only means
			// the kernel evicted its cache entry.
			fileFullPath := fh.FullPath()
			dir, name := fileFullPath.DirAndName()

			if err := wfs.flushMetadataWithRetry(fh, dir, name, fileFullPath); err != nil {
				// close already returned. Do not discard the only pending
				// references until a private recovery record is durable.
				// Disk failures keep this drain pending; retry retention only,
				// never replay the refused publication against a new base.
				for {
					path, saveErr := wfs.retainFailedContent(fh, dir, name, err)
					if saveErr == nil {
						glog.Errorf("completeAsyncFlush %s: publication failed: %v; recovery request retained at %s (no automatic replay)", fileFullPath, err, path)
						break
					}
					glog.Errorf("completeAsyncFlush %s: retaining pending references in memory: %v; publication failure: %v", fileFullPath, saveErr, err)
					metadataFlushSleep(context.Background(), util.RetryWaitTime)
				}
			}
		}
	}

	wfs.dropUnstoredCreate(fh)

	glog.V(3).Infof("completeAsyncFlush done inode %d fh %d", fh.inode, fh.fh)

	// Phase 3: Destroy the upload pipeline and free resources.
	fh.ReleaseHandle()
}

// savedPathOwned reports whether a deferred flush may publish at the handle's
// saved path: the path maps to its inode, or to none as the kernel has
// forgotten the file, or the handle followed a rename there while its inode
// lost its name, as when another inode keeps the new name (see
// dropVacatedName), or its file has gone from there (see endHandle). So it may if
// the other inode at the path is the same file: one found at its new name before
// the event of a peer's rename gets a number that is not its own, and has its own
// there once the event came, or after the kernel forgot it. The publication's
// condition on the handle's base then tells the file there from another.
func (wfs *WFS) savedPathOwned(fh *FileHandle, savedPath util.FullPath) bool {
	inode, found := wfs.inodeToPath.GetInode(savedPath)
	if found && inode == fh.inode || !found && !wfs.inodeToPath.HasInode(fh.inode) {
		return true
	}
	if held, _, _ := fh.fileIdentity(); found && held != 0 && held == wfs.inodeToPath.StoredNumber(inode) {
		return true
	}
	fhActiveLock := wfs.fhLockTable.AcquireLock("savedPathOwned", fh.fh, util.SharedLock)
	followed := fh.followedRename.to
	wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	if followed != savedPath {
		return false
	}
	_, status := wfs.inodeToPath.GetPath(fh.inode)
	return status != fuse.OK
}

// isFilerUnreachable reports a filer call that failed without the filer
// answering it: the dial, the connection or the call deadline gave out. It
// reads only the gRPC status, because a refusal the filer sends in its
// response has none, and its message carries the file path.
func isFilerUnreachable(err error) bool {
	st, ok := util.ServerStatus(err)
	return ok && st.Code() == codes.Unavailable
}

// flushMetadataWithRetry persists the chunk references of a closed file. The
// chunk data is already on the volume servers and close() has returned, so
// nothing else holds these references: like the writeback chunk uploads, it
// keeps retrying for as long as the filer is unreachable.
func (wfs *WFS) flushMetadataWithRetry(fh *FileHandle, dir, name string, fileFullPath util.FullPath) error {
	publication := &contentPublication{failure: fh.writebackContentError, writes: fh.pageWrites.Load(), deferred: true}
	attempts := 0
	err := retryMetadataFlushUntil(context.Background(), func() error {
		attempts++
		return wfs.flushMetadataToFiler(context.Background(), fh, dir, name, fh.asyncFlushUid, fh.asyncFlushGid, nil, publication)
	}, nil, isFilerUnreachable, func(nextAttempt, totalAttempts int, backoff time.Duration, err error) {
		if totalAttempts == 0 {
			glog.Warningf("completeAsyncFlush %s: filer unreachable, retrying metadata flush (attempt %d) after %v: %v",
				fileFullPath, nextAttempt, backoff, err)
			return
		}
		glog.Warningf("completeAsyncFlush %s: retrying metadata flush (attempt %d/%d) after %v: %v",
			fileFullPath, nextAttempt, totalAttempts, backoff, err)
	})
	if err != nil {
		if fh.dirtyContent {
			publication.abandon()
		}
		glog.Errorf("completeAsyncFlush %s: metadata flush failed after %d attempts: %v - "+
			"chunks are uploaded but NOT referenced in filer metadata; "+
			"they will appear as orphans in volume.fsck",
			fileFullPath, attempts, err)
	}
	return err
}

// Stop admitting placeholder deletions before waiting. The interrupt
// hook can run while FUSE is still delivering final releases.
func (wfs *WFS) drainAsyncFlushes() {
	wfs.pendingAsyncFlushMu.Lock()
	wfs.sseRollbackClosed = true
	wfs.pendingAsyncFlushMu.Unlock()
	wfs.asyncFlushWg.Wait()
}

// WaitForAsyncFlush waits for all pending background flush work items to complete.
// Called before unmount cleanup to ensure no data is lost.
func (wfs *WFS) WaitForAsyncFlush() {
	wfs.drainAsyncFlushes()
	// Directory times waiting for their save go out before the mount does,
	// unless the filer does not take them in time.
	if wfs.dirTimes != nil {
		wfs.dirTimes.stop()
		ctx, cancel := context.WithTimeout(context.Background(), metadataFlushTimeout)
		if err := wfs.dirTimes.saveNow(ctx); err != nil {
			glog.Warningf("unmount: times of %d directories not saved: %v", wfs.dirTimes.unsaved(), err)
		}
		cancel()
	}
	// Shutdown reaches here from both the interrupt hook and the path that
	// resumes once serving stops, so closing has to survive a second caller.
	wfs.asyncFlushClose.Do(func() {
		if wfs.asyncFlushCh != nil {
			close(wfs.asyncFlushCh)
		}
		if wfs.streamMutate != nil {
			wfs.streamMutate.Close()
		}
	})
}
