package mount

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// metadataFlushTimeout bounds the metadata commit of a close()/fsync flush
// (CreateEntry and its retries) so an overwhelmed filer cannot wedge the
// calling process forever. It is deliberately generous: a healthy CreateEntry
// completes in well under a second, so this only fires on a genuinely stuck
// filer, never on a normal flush. It outlasts the loss of a filer's host: the
// other filers take over its share of the files some 30 seconds later. It is
// the flush's commitBudget, so it does not cover the uploads that come first. A
// variable so tests can shorten it.
var metadataFlushTimeout = 60 * time.Second

// commitBudget is the time one flush may spend in the filer calls of its
// metadata commit, added up over its attempts. Nothing else is charged to it:
// the data upload, the wait for the handle's locks, the merge of bloated
// chunks and the manifest upload can each outlast the whole budget. A deadline
// that also ran through that work was spent by it; CreateEntry then failed at
// once with "context deadline exceeded", and close() returned an error for
// data that was already stored. A nil budget sets no bound. The attempts run
// one after another, so it needs no lock.
type commitBudget struct {
	left time.Duration
}

// begin returns ctx limited to what is left of the budget, for one filer call.
// The returned func ends the call and charges the budget the time it took.
func (b *commitBudget) begin(ctx context.Context) (context.Context, func()) {
	if b == nil {
		return ctx, func() {}
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, b.left)
	return ctx, func() {
		cancel()
		b.left -= time.Since(start)
	}
}

// spent reports whether the budget has run out, so that another attempt could
// only fail.
func (b *commitBudget) spent() bool {
	return b != nil && b.left <= 0
}

/**
 * Flush method
 *
 * This is called on each close() of the opened file.
 *
 * Since file descriptors can be duplicated (dup, dup2, fork), for
 * one open call there may be many flush calls.
 *
 * Filesystems shouldn't assume that flush will always be called
 * after some writes, or that if will be called at all.
 *
 * fi->fh will contain the value set by the open method, or will
 * be undefined if the open method didn't set any value.
 *
 * NOTE: the name of the method is misleading, since (unlike
 * fsync) the filesystem is not forced to flush pending writes.
 * One reason to flush data is if the filesystem wants to return
 * write errors during close.  However, such use is non-portable
 * because POSIX does not require [close] to wait for delayed I/O to
 * complete.
 *
 * If the filesystem supports file locking operations (setlk,
 * getlk) it should remove all locks belonging to 'fi->owner'.
 *
 * If this request is answered with an error code of ENOSYS,
 * this is treated as success and future calls to flush() will
 * succeed automatically without being send to the filesystem
 * process.
 *
 * Valid replies:
 *   fuse_reply_err
 *
 * @param req request handle
 * @param ino the inode number
 * @param fi file information
 *
 * [close]: http://pubs.opengroup.org/onlinepubs/9699919799/functions/close.html
 */
func (wfs *WFS) Flush(cancel <-chan struct{}, in *fuse.FlushIn) fuse.Status {
	fh := wfs.GetHandle(FileHandleId(in.Fh))
	if fh == nil {
		// If handle is not found, it might have been already released
		// This is not an error condition for FLUSH
		if in.LockOwner != 0 && wfs.releasePosixOwner(in.NodeId, in.LockOwner, 0) {
			wfs.forgetLockOwner(in.NodeId, in.LockOwner)
		}
		return fuse.OK
	}

	// FlushIn.LockOwner is populated by some FUSE kernels even when the process
	// did not hold byte-range locks. Only force the synchronous close path when
	// this owner actually has POSIX locks to release; otherwise writebackCache
	// would silently degrade to a blocking flush for ordinary close().
	hasPosixLocks := wfs.hasPosixOwner(in.NodeId, in.LockOwner)
	allowAsync := !hasPosixLocks

	// Bound the metadata commit with a deadline instead of tying it to the FUSE
	// cancel channel. A FUSE interrupt is not a process kill: Go's async
	// preemption (SIGURG) makes a close() under load emit an interrupt on nearly
	// every flush (see go-fuse RawFileSystem docs), so cancelling the in-flight
	// metadata CreateEntry on that interrupt turned healthy concurrent close()s
	// into EIO. The deadline still keeps close() from hanging forever against an
	// overwhelmed filer without failing benign flushes. doFlush charges it only
	// for the commit's filer calls, so a slow upload cannot use it up.
	status := wfs.flushAndFollow(fh, FileHandleId(in.Fh), in.Uid, in.Gid, allowAsync)
	if in.LockOwner != 0 && wfs.releasePosixOwner(in.NodeId, in.LockOwner, 0) {
		wfs.forgetLockOwner(in.NodeId, in.LockOwner)
	}
	// The file is stored: the wait for its directory holds no lock.
	fh.awaitDirSaved()
	return status
}

/**
 * Synchronize file contents
 *
 * If the datasync parameter is non-zero, then only the user data
 * should be flushed, not the meta data.
 *
 * If this request is answered with an error code of ENOSYS,
 * this is treated as success and future calls to fsync() will
 * succeed automatically without being send to the filesystem
 * process.
 *
 * Valid replies:
 *   fuse_reply_err
 *
 * @param req request handle
 * @param ino the inode number
 * @param datasync flag indicating if only data should be flushed
 * @param fi file information
 */
func (wfs *WFS) Fsync(cancel <-chan struct{}, in *fuse.FsyncIn) (code fuse.Status) {

	fh := wfs.GetHandle(FileHandleId(in.Fh))
	if fh == nil {
		return fuse.ENOENT
	}

	// Fsync is an explicit sync request — always flush synchronously
	code = wfs.flushAndFollow(fh, FileHandleId(in.Fh), in.Uid, in.Gid, false)
	fh.awaitDirSaved()
	return code

}

// flushAndFollow is doFlush for a close or an fsync of open. After another client has
// renamed, removed or replaced the file, the filer refuses the flush until the
// event of that is here. From then on the handle publishes under the file's new
// name, or nowhere when the file is gone. So it waits for the event.
func (wfs *WFS) flushAndFollow(fh *FileHandle, open FileHandleId, uid, gid uint32, allowAsync bool) fuse.Status {
	givenUp := fh.givenUp.Load()
	ctx := withFlushStart(context.Background())
	for moves := 0; ; moves++ {
		name := fh.FullPath()
		code := wfs.doFlush(ctx, fh, uid, gid, allowAsync, metadataFlushTimeout)
		// Bytes given up since the first flush, by an append of unknown
		// outcome here or in a flush in parallel, leave the next one nothing
		// to store: its success would hide the error. Nor did anybody hear of
		// those that a periodic flush gave up.
		if wfs.fhMap.takeAppendLost(fh, open, givenUp) {
			return fuse.EIO
		}
		if code != fuse.EIO || moves == maxFlushMoves || !wfs.awaitTakenName(fh, name) {
			return code
		}
	}
}

type flushStartKey struct{}

// withFlushStart has all doFlush calls with ctx count -retryTimeLimit from the first
// commit among them.
func withFlushStart(ctx context.Context) context.Context {
	return context.WithValue(ctx, flushStartKey{}, new(time.Time))
}

func flushStartFrom(ctx context.Context) time.Time {
	start, _ := ctx.Value(flushStartKey{}).(*time.Time)
	if start == nil {
		return time.Now()
	}
	if start.IsZero() {
		*start = time.Now()
	}
	return *start
}

// awaitDirSaved waits for the save of the directory's times that the file's
// create started, if touchDirFor left it to the flush. It ran beside the
// writes, so it mostly ended before. A filer that does not answer holds the
// flush for as long as a commit may take. The file is stored by then, so the
// flush succeeds all the same.
func (fh *FileHandle) awaitDirSaved() {
	saved, _ := fh.dirSaved.Load().(<-chan struct{})
	if saved == nil {
		return
	}
	select {
	case <-saved:
	case <-time.After(metadataFlushTimeout):
		fh.dirSaved.CompareAndSwap(saved, (<-chan struct{})(nil)) // the next flush is not held again
	}
}

// doFlush uploads the handle's dirty data, then commits its metadata to the
// filer. metadataTimeout is the commitBudget of that commit: what its filer
// calls may take over all attempts, whatever the uploads before and between
// them took. 0 sets no overall bound, leaving only the per-call filer
// timeouts. ctx should carry no deadline of its own: it would run through the
// uploads as well.
func (wfs *WFS) doFlush(ctx context.Context, fh *FileHandle, uid, gid uint32, allowAsync bool, metadataTimeout time.Duration) (code fuse.Status) {
	if wfs.option.SSES3CSIWrite {
		if status := wfs.flushCSIEncryptedFile(ctx, fh); status != fuse.OK {
			return status
		}
		// Ordinary metadata-only changes still need the normal filer commit.
		lock := wfs.fhLockTable.AcquireLock("sseMetadata", fh.fh, util.SharedLock)
		dirty := fh.dirtyMetadata.Load()
		wfs.fhLockTable.ReleaseLock(fh.fh, lock)
		if !dirty {
			return fuse.OK
		}
	}

	// flush works at fh level
	fileFullPath := fh.FullPath()
	fh.RememberPath(fileFullPath)
	dir, name := fileFullPath.DirAndName()
	// send the data to the OS
	glog.V(4).Infof("doFlush %s fh %d", fileFullPath, fh.fh)

	// When writebackCache is enabled and this is a close()-triggered Flush (not fsync),
	// defer the expensive data upload + metadata flush to a background goroutine.
	// This allows the calling process (e.g., rsync) to proceed to the next file immediately.
	// POSIX does not require close() to wait for delayed I/O to complete.
	if allowAsync && wfs.option.WritebackCache && fh.dirtyMetadata.Load() {
		if wfs.IsOverQuotaWithUncommitted() {
			return fuse.Status(syscall.ENOSPC)
		}
		fh.asyncFlushPending.Store(true)
		fh.asyncFlushUid = uid
		fh.asyncFlushGid = gid
		glog.V(3).Infof("doFlush async deferred %s fh %d", fileFullPath, fh.fh)
		return fuse.OK
	}

	// Synchronous flush path (normal mode, fsync, or no dirty data). Once the
	// shutdown flush starts, a close's deferral stays, so the last release
	// waits for the drain instead of tearing down pages still uploading. A
	// close was told its flush would happen: if this one fails, the drain
	// still owes it.
	if !wfs.shuttingDown.Load() && fh.asyncFlushPending.Swap(false) {
		defer func() {
			if code != fuse.OK {
				fh.asyncFlushPending.Store(true)
			}
		}()
	}
	publication := &contentPublication{failure: fh.writebackContentError, writes: fh.pageWrites.Load()}

	// Check quota including uncommitted writes for real-time enforcement.
	// A cut made over quota has no pages to upload; whether it is still all
	// the flush stores is decided under the flush's locks.
	cut := overQuotaCutFrom(ctx)
	isOverQuota := cut == nil && wfs.IsOverQuotaWithUncommitted()
	if cut == nil && !isOverQuota {
		defer fh.growth.owe(publication)()
		if err := fh.dirtyPages.FlushData(); err != nil {
			glog.Errorf("%v doFlush: %v", fileFullPath, err)
			return writeErrorToFuseStatus(err)
		}
	}

	if !fh.dirtyMetadata.Load() {
		return fuse.OK
	}

	// Skip metadata flush if the file was unlinked while open.
	// The filer entry is already gone; flushing would recreate it. One kept
	// to a name fails under the flush's locks.
	if fh.isDeleted && flushNameFrom(ctx).path == "" {
		glog.V(3).Infof("doFlush %s fh %d: file was unlinked, skipping metadata flush", fileFullPath, fh.fh)
		return fuse.OK
	}

	if isOverQuota && !fh.isDeleted {
		return fuse.Status(syscall.ENOSPC)
	}

	start := flushStartFrom(ctx)
	// The attempts share one budget, charged only for their filer calls. It
	// has room for a call that is retried until -retryTimeLimit.
	var commit *commitBudget
	if metadataTimeout > 0 {
		commit = &commitBudget{left: metadataTimeout}
		if left := util.RetryTotalTime - time.Since(start); commit.left < left {
			commit.left = left
		}
	}

	retryable := func(err error) bool {
		refused := isAppendRefusedError(err) && !errors.Is(err, errAppendUnanswered)
		return !commit.spent() && !isPageUploadError(err) && !isAppendOutcomeError(err) && !refused && !errors.Is(err, errFlushOverQuota) && isRetryableFilerError(err)
	}
	// An append is not sent again until -retryTimeLimit by itself, as a create
	// is. Its attempts go on until then, and not for longer.
	inTime := func(wait time.Duration) bool { return time.Since(start)+wait < util.RetryTotalTime }

	if err := retryMetadataFlushUntil(ctx, func() error {
		return wfs.flushMetadataToFiler(ctx, fh, dir, name, uid, gid, commit, publication)
	}, func(err error) bool {
		return retryable(err) && (!errors.Is(err, errAppendUnanswered) || util.RetryTotalTime <= 0 || inTime(0))
	}, func(err error) bool {
		return retryable(err) && errors.Is(err, errAppendUnanswered) && inTime(util.RetryWaitTime)
	}, func(nextAttempt, _ int, backoff time.Duration, err error) {
		glog.Warningf("%v fh %d flush: retrying metadata flush (attempt %d) after %v: %v",
			fileFullPath, fh.fh, nextAttempt, backoff, err)
	}); err != nil {
		if errors.Is(err, errNameLost) {
			glog.V(1).Infof("%v fh %d flush: %v", fileFullPath, fh.fh, err)
			return nameLost
		}
		lock := wfs.fhLockTable.AcquireLock("doFlush", fh.fh, util.SharedLock)
		if fh.dirtyContent {
			publication.retire(err)
		}
		wfs.fhLockTable.ReleaseLock(fh.fh, lock)
		glog.Errorf("%v fh %d flush: %v", fileFullPath, fh.fh, err)
		return flushErrorToFuseStatus(err)
	}

	if IsDebugFileReadWrite {
		fh.mirrorFile.Sync()
	}

	return fuse.OK
}

// pageUploadError is a page upload failure a metadata flush found before it
// published anything. doFlush reports it as a write error, as it does when its
// own FlushData fails, instead of retrying it as a filer error.
type pageUploadError struct{ err error }

func (e *pageUploadError) Error() string { return e.err.Error() }
func (e *pageUploadError) Unwrap() error { return e.err }

func isPageUploadError(err error) bool {
	var upload *pageUploadError
	return errors.As(err, &upload)
}

// overQuotaCut is a truncate made through a handle while over quota, which
// had no other unstored change: storing it frees space, so its flush runs
// over quota as long as no write came after it and nothing grew the file.
// writes is the handle's pageWrites when the cut was made, and size the size
// it cut to.
type overQuotaCut struct {
	writes uint64
	size   uint64
}

type overQuotaCutKey struct{}

func withOverQuotaCut(ctx context.Context, cut *overQuotaCut) context.Context {
	if cut == nil {
		return ctx
	}
	return context.WithValue(ctx, overQuotaCutKey{}, cut)
}

func overQuotaCutFrom(ctx context.Context) *overQuotaCut {
	cut, _ := ctx.Value(overQuotaCutKey{}).(*overQuotaCut)
	return cut
}

// pending reports whether no write reached fh since the cut and no fallocate
// grew it.
func (c *overQuotaCut) pending(fh *FileHandle) bool {
	if c == nil || fh.pageWrites.Load() != c.writes {
		return false
	}
	fh.entry.RLock()
	size := filer.FileSize(fh.entry.Entry)
	fh.entry.RUnlock()
	return size <= c.size && !fh.dirtyPages.HasPendingUploads()
}

var errFlushOverQuota = errors.New("a truncate made over quota: more than the cut to store")

// flushErrorToFuseStatus maps a failed metadata flush to a FUSE status.
func flushErrorToFuseStatus(err error) fuse.Status {
	if errors.Is(err, errFlushOverQuota) {
		return fuse.Status(syscall.ENOSPC)
	}
	var upload *pageUploadError
	if errors.As(err, &upload) {
		return writeErrorToFuseStatus(upload.err)
	}
	if isAppendOutcomeError(err) || isAppendRefusedError(err) || errors.Is(err, filer_pb.ErrPreconditionFailed) {
		return fuse.EIO
	}
	return grpcErrorToFuseStatus(err)
}

// flushMetadataToFiler sends the file's chunk references and attributes to the filer.
// This is shared between the synchronous doFlush path and the async flush completion.
//
// When -dlm is enabled, the distributed lock is already held by the FileHandle
// from open-for-write through close, so no additional distributed lock is
// needed here. The local fhLockTable lock below serializes within this mount.
//
// commit bounds the filer calls made here, over all attempts of one flush; nil
// leaves them to the per-call filer timeouts.
func (wfs *WFS) flushMetadataToFiler(ctx context.Context, fh *FileHandle, dir, name string, uid, gid uint32, commit *commitBudget, publications ...*contentPublication) error {
	err := wfs.flushMetadataThrough(ctx, fh, dir, name, uid, gid, commit, nil, publications...)
	// The handle has moved to another name of its file, which the next
	// attempt resolves; each one gives up a name this mount knew. Or its
	// create goes on as an open of the file that was in its way. Or others
	// have changed the file whose bytes the handle's are compared with. With
	// the budget spent, a later flush publishes.
	var again *flushAgainError
	for moves, races := 0, 0; moves < maxFlushMoves && races < maxContentFlushMerges && errors.As(err, &again) && !commit.spent(); {
		if again.raced {
			races++
		} else {
			moves++
		}
		err = wfs.flushMetadataThrough(ctx, fh, dir, name, uid, gid, commit, again.refused, publications...)
	}
	return err
}

// flushAgainError ends one attempt of a flush that was refused, where the next
// one may be stored. Another client removed the name while the hard-linked file
// lives on, and the handle has moved to another name of that. Or it had made a file
// at the name of a create not published yet: see joinCreatedFile. Or, raced, it has
// stored more since the handle's bytes were laid over the same ones of others: see
// overlayAppends. refused is the refusal. It stands when no attempt stores the
// entry: the flush that ends here returns it wrapped, and an attempt that finds the
// handle unlinked returns it as it is.
type flushAgainError struct {
	refused error
	raced   bool
}

func (e *flushAgainError) Error() string {
	return "another client changed what the name of the flush leads to: " + e.refused.Error()
}
func (e *flushAgainError) Unwrap() error { return e.refused }

// followRemovedLink moves the handle off path, the name its flush was refused
// at, when the filer no longer holds the handle's hard-linked file there but
// has it at another name, which this mount knows (followSurvivingLink) or the
// filer does (followRecordedLink). Another client removed the name, and the
// flush ran before the delete's event arrived. The write went through a name
// that may still exist, so it is not failed over the one that is gone. With no
// such other name the refusal stands. The caller holds the handle's lock.
func (wfs *WFS) followRemovedLink(ctx context.Context, fh *FileHandle, path util.FullPath, commit *commitBudget) bool {
	hardLinkId := fh.baseEntry.Load().GetHardLinkId()
	if len(hardLinkId) == 0 {
		return false
	}
	// Charged while the budget lasts; once it is spent the handle still moves,
	// for a later flush to publish through the surviving name.
	if !commit.spent() {
		var end func()
		ctx, end = commit.begin(ctx)
		defer end()
	}
	ctx, cancel := context.WithTimeout(ctx, wfs.filerRPCWait())
	defer cancel()
	stored, _, _, err := filer_pb.GetEntry(ctx, wfs, path)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return false
	}
	if stored != nil && bytes.Equal(stored.GetHardLinkId(), hardLinkId) {
		// still a name of the file: refused over something else
		return false
	}
	if wfs.linkedElsewhere(ctx, fh.inode, path, hardLinkId) {
		if !wfs.followSurvivingLink(fh, fh.inode, path) {
			return false
		}
		// The next attempt reads the survivor's stored entry before it publishes.
		fh.linkRefresh = hardLinkId
	} else if !wfs.followRecordedLink(ctx, fh, path, hardLinkId) {
		return false
	}
	wfs.invalidateKernelEntrySoon(path)
	return true
}

// linkedElsewhere reports whether the filer that checks a name's writes has the
// hard-linked file at a name of inode other than path, or cannot say. Another
// client may have taken those names too. The handle then keeps path: if the
// file was renamed from there, the event moves the handle along, and the flush
// that waits for it succeeds.
func (wfs *WFS) linkedElsewhere(ctx context.Context, inode uint64, path util.FullPath, hardLinkId []byte) bool {
	for _, other := range wfs.inodeToPath.GetAllPaths(inode) {
		if other == path {
			continue
		}
		stored, _, err := wfs.lookupOwnerEntry(ctx, other)
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) || bytes.Equal(stored.GetHardLinkId(), hardLinkId) {
			return true
		}
	}
	return false
}

// followRecordedLink moves the handle off left to a name of its hard-linked file
// that this mount does not know, or knows as another file's: one another client
// linked, which nothing here has looked up. Only the handle gets the name: the
// event of its removal may have come by now, and nothing would take it off the
// inode then. The next flush reads the entry stored there first. It reports false
// if the filer names none, and the write is then refused. The caller holds the
// handle's lock.
func (wfs *WFS) followRecordedLink(ctx context.Context, fh *FileHandle, left util.FullPath, hardLinkId []byte) bool {
	name := wfs.recordedLink(ctx, hardLinkId)
	if name == "" {
		return false
	}
	wfs.inodeToPath.RemovePathOf(fh.inode, left)
	fh.RememberPath(name)
	wfs.readAuth.TrackHandle(name, fh)
	fh.linkRefresh = hardLinkId
	return true
}

// recordedLink returns a name within this mount that the filer has the hard-linked
// file at, or "". The names recorded with the link count may be stale, or lack one:
// see filer.LinkPathsKey.
func (wfs *WFS) recordedLink(ctx context.Context, hardLinkId []byte) util.FullPath {
	var paths []string
	err := wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, err := client.KvGet(ctx, &filer_pb.KvGetRequest{Key: filer.LinkPathsKey(hardLinkId)})
		if err == nil && resp.Error != "" {
			err = errors.New(resp.Error)
		}
		paths = filer.DecodeLinkPaths(resp.GetValue())
		return err
	})
	if err != nil {
		glog.V(0).Infof("read the names of hard link %x: %v", hardLinkId, err)
	}
	for _, path := range paths {
		name := util.FullPath(path)
		if !name.IsUnder(util.FullPath(wfs.option.FilerMountRootPath)) {
			continue
		}
		stored, _, err := wfs.lookupOwnerEntry(ctx, name)
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			// The filer may take as long over each of the others.
			glog.V(0).Infof("look up %s, on record as a name of hard link %x: %v", name, hardLinkId, err)
			return ""
		}
		if bytes.Equal(stored.GetHardLinkId(), hardLinkId) {
			return name
		}
	}
	return ""
}

// flushMetadataThrough is one attempt of flushMetadataToFiler, through the
// name the handle has when it holds its locks. refused is the refusal of the
// attempt before, at a name the handle then left; nil for the first attempt.
func (wfs *WFS) flushMetadataThrough(ctx context.Context, fh *FileHandle, dir, name string, uid, gid uint32, commit *commitBudget, refused error, publications ...*contentPublication) (err error) {
	publication := &contentPublication{writes: fh.pageWrites.Load()}
	if len(publications) > 0 {
		publication = publications[0]
	}
	fileFullPath, dir, name, release, err := wfs.lockFlushTarget(fh, "doFlush", dir, name)
	if err != nil {
		return err
	}
	defer release()

	glog.V(4).Infof("flushMetadataToFiler %s/%s inode %d fh %d", dir, name, fh.inode, fh.fh)

	only := flushNameFrom(ctx)
	if only.path != "" {
		defer func() {
			if errors.Is(err, errNameLost) {
				fh.undoTruncate(only.cut)
			}
		}()
		if fh.isDeleted || fh.nameless() || fileFullPath != only.path {
			if publication.mayStore {
				// an attempt before may have stored the cut at the name
				return fmt.Errorf("fh flush %s: the file left %s after a send whose answer was lost: %w", fileFullPath, only.path, filer_pb.ErrPreconditionFailed)
			}
			return errNameLost
		}
	}
	// Re-check under the lock: Unlink sets the flag under it, so a flush that
	// was already past the earlier check cannot write the entry back after
	// the delete removed it.
	if fh.isDeleted {
		if refused != nil {
			// The file lost its last name known here between the refusal at
			// the removed one and this attempt. Nothing was stored, so the
			// flush that was refused is not acknowledged.
			glog.V(0).Infof("flushMetadataToFiler %s fh %d: unlinked after its flush was refused, not stored", fileFullPath, fh.fh)
			return refused
		}
		glog.V(3).Infof("flushMetadataToFiler %s fh %d: file was unlinked, skipping", fileFullPath, fh.fh)
		return nil
	}
	// The callers look at the flag before they wait for these locks, so a
	// flush queued behind another one finds its changes already published.
	// Sending the entry again would rewrite the stored copy for nothing, and
	// a rename moving the file at that moment fails on that write.
	if !fh.dirtyMetadata.Load() {
		return nil
	}
	// A cut stored over quota stores no write that came after it: that is
	// refused, and no merged or manifest chunks are uploaded for it.
	cut := overQuotaCutFrom(ctx)
	cutOnly := cut.pending(fh)
	if cut != nil && !cutOnly {
		return errFlushOverQuota
	}
	// Rename marks under these locks too, so a deferred flush that waited
	// for a rename reads how it ended. With the outcome unknown neither name
	// is safe to publish under, so the close's changes go to recovery.
	if publication.deferred && fh.isRenamed.Load() {
		return fmt.Errorf("%s: a rename's outcome is unknown, not published", fileFullPath)
	}
	if fh.linkRefresh != nil {
		defer fh.lookAgain()
		linkCtx, end := commit.begin(ctx)
		err := wfs.adoptStoredLink(linkCtx, fh, util.NewFullPath(dir, name), fh.linkRefresh)
		nameless := err == nil && fh.nameless()
		if nameless {
			err = wfs.lastLinkGone(linkCtx, fh.linkRefresh)
			if errors.Is(err, filer_pb.ErrPreconditionFailed) && wfs.followRecordedLink(linkCtx, fh, "", fh.linkRefresh) {
				glog.V(0).Infof("flush %s fh %d: the name is gone, publishing through %s", fileFullPath, fh.fh, fh.FullPath())
				err = &flushAgainError{refused: err}
			}
		}
		end()
		if err != nil {
			return err
		}
		if nameless {
			fh.isDeleted = true
			fh.deleteEpoch++
			return refused
		}
	}
	if handled, err := wfs.flushAppendToFiler(ctx, fh, dir, name, commit, publication); handled {
		return err
	}

	if err := fh.storeInlineContent(); err != nil {
		return &pageUploadError{err: err}
	}

	entry := fh.GetEntry()
	entry.Name = name // this flush may be just after a rename operation

	if entry.Attributes != nil {
		entry.Attributes.Mime = fh.contentType
		entry.Lock()
		// With an owner set, group 0 is the file's own: see inheritGroup.
		if entry.Attributes.Uid == 0 && entry.Attributes.Gid == 0 && gid != unknownCallerId && !publication.overlaid {
			entry.Attributes.Gid = gid
		}
		if entry.Attributes.Uid == 0 && uid != unknownCallerId && !publication.overlaid {
			entry.Attributes.Uid = uid
		}
		entry.Unlock()
		// Do not stamp mtime/ctime here. Write/SetAttr already maintain
		// them on the entry; overwriting at flush time clobbered user-set
		// mtime (utimes/touch -m -d) once the deferred flush ran.
	}

	glog.V(4).Infof("%s set chunks: %v", fileFullPath, len(entry.GetChunks()))

	snapshot := entry.GetChunks()
	manifestChunks, nonManifestChunks := filer.SeparateManifestChunks(snapshot)

	chunks, covered, err := filer.CompactFileChunks(context.Background(), wfs.LookupFn(), nonManifestChunks)
	if err != nil {
		return fmt.Errorf("compact chunks of %s: %w", fileFullPath, err)
	}

	deferMerge := false
	if _, _, bloated := shouldMergeChunks(chunks, manifestChunks); bloated {
		// The merge replaces every chunk it reads. Uploads attach their chunks
		// without the handle lock, and writes that landed after doFlush drained
		// the pages may still be uploading. A writeback upload retries until
		// storage recovers, so leave the merge to a later flush rather than
		// wait for it under these locks. With none pending, the lock holds
		// writes off and nothing attaches during the merge: take the chunks
		// again. A failed upload fails the flush as a write error, before
		// anything claims the bytes it did not store. Merged chunks cannot go
		// over what others append meanwhile either.
		if publication.overlaid || fh.dirtyPages.HasPendingUploads() {
			deferMerge = true
		} else {
			if err := fh.dirtyPages.FlushData(); err != nil {
				return &pageUploadError{err: err}
			}
			snapshot = entry.GetChunks()
			manifestChunks, nonManifestChunks = filer.SeparateManifestChunks(snapshot)
			if chunks, covered, err = filer.CompactFileChunks(context.Background(), wfs.LookupFn(), nonManifestChunks); err != nil {
				return fmt.Errorf("compact chunks of %s: %w", fileFullPath, err)
			}
		}
	}

	rewrote := false
	if cutOnly {
		glog.V(3).Infof("%s: a cut over quota, leaving the chunk merge to a later flush", fileFullPath)
	} else if deferMerge {
		glog.V(3).Infof("%s: uploads pending or others appending, leaving the chunk merge to a later flush", fileFullPath)
	} else if mergedChunks, mergeErr := wfs.maybeMergeChunks(fileFullPath, chunks, manifestChunks); mergeErr != nil {
		glog.V(0).Infof("maybeMergeChunks %s: %v", fileFullPath, mergeErr)
	} else if mergedChunks != nil {
		chunks = mergedChunks
		manifestChunks = nil
		fh.noteRewrite()
		rewrote = true
	}

	// no chunk deleter here: a failed fold reports the blobs it saved
	unfolded := chunks
	var manifestErr error
	if !cutOnly {
		chunks, manifestErr = wfs.maybeManifestize(fileFullPath, chunks)
	}
	if manifestErr != nil {
		// not good, but should be ok
		glog.V(0).Infof("MaybeManifestize: %v", manifestErr)
	}
	fold := newChunkFold(unfolded, chunks)
	if rewrote {
		fh.installRewrittenChunks(snapshot, append(chunks, manifestChunks...))
	} else {
		fh.UpdateEntry(func(e *filer_pb.Entry) {
			e.Chunks = withChunksAttachedSince(snapshot, append(chunks, manifestChunks...), e.Chunks)
		})
	}

	// Clone the proto entry for the filer request so that mapPbIdFromLocalToFiler
	// does not mutate the file handle's live entry. Without the clone, a concurrent
	// Lookup can observe filer-side uid/gid on the file handle entry and return it
	// to the kernel, which caches it and then rejects opens by the local user.
	// Uploads attach chunks without the handle lock, so clone under the entry lock.
	//
	// A write that landed after the pages were flushed goes out with the next
	// flush. The chunks that were there before it are what this one is for.
	unstored := fh.unstoredRanges()
	var requestEntry *filer_pb.Entry
	fh.UpdateEntry(func(e *filer_pb.Entry) { requestEntry = proto.Clone(e).(*filer_pb.Entry) })
	// A write since then went over bytes that read as they were, also where
	// the file grew before it.
	from := max(int64(filer.TotalSize(snapshot)), publication.grown.Load())
	endEntryAt(requestEntry, fh.storedEnd(unstored, requestEntry.Chunks, from))
	request := &filer_pb.CreateEntryRequest{
		Directory:                string(dir),
		Entry:                    requestEntry,
		Signatures:               []int32{wfs.signature},
		SkipCheckParentDirectory: true,
	}

	// Snapshot with local ids before the request mapping mutates the clone:
	// on ack this becomes the handle's base, judged against future events.
	baseSnapshot := proto.Clone(requestEntry).(*filer_pb.Entry)
	requestEntry.Chunks = append(requestEntry.Chunks, slices.Concat(fh.unpublishedChunks(covered, requestEntry.Chunks), fh.hideUnused(requestEntry.Chunks))...)
	wfs.mapPbIdFromLocalToFiler(request.Entry)
	wfs.checkDirectoryOn(ctx, request)

	// The chunk merge and the manifest above read and upload chunks, which can
	// take longer than the whole commit budget. It is charged only from here.
	// Writes that landed before the lock may still be uploading, so a merge onto a
	// moved entry must keep room for them.
	buffered := fh.dirtyPages.HasPendingUploads()
	commitCtx, end := commit.begin(ctx)
	resp, merged, err := wfs.createContentEntry(commitCtx, fh, request, baseSnapshot, buffered, publication, fold)
	end()
	if err != nil {
		fold.revert(fh)
		refusal := &contentPublicationError{cause: fmt.Errorf("fh flush create %s: %w", fileFullPath, err), request: proto.Clone(request).(*filer_pb.CreateEntryRequest)}
		if only.path != "" && !publication.mayStore && errors.Is(err, filer_pb.ErrPreconditionFailed) && wfs.lostNameOnFiler(ctx, fh, only.path, commit) {
			return errNameLost
		}
		if publication.overlaid && errors.Is(err, filer_pb.ErrPreconditionFailed) {
			return &flushAgainError{refused: refusal, raced: true}
		}
		if only.path == "" && errors.Is(err, filer_pb.ErrPreconditionFailed) && wfs.followRemovedLink(ctx, fh, util.NewFullPath(dir, name), commit) {
			glog.V(0).Infof("fh flush create %s: the name is gone from the filer, publishing through %s", fileFullPath, fh.FullPath())
			// The refusal was over the removed name, not over the file's content.
			publication.refused = false
			return &flushAgainError{refused: refusal}
		}
		if only.path == "" && errors.Is(err, filer_pb.ErrPreconditionFailed) {
			if handled, err := wfs.joinCreatedFile(ctx, fh, dir, name, commit, publication, refusal); handled {
				return err
			}
		}
		glog.Errorf("fh flush create %s: %v", fileFullPath, err)
		return refusal
	}
	if merged != nil {
		// Install what the filer stored, which becomes the base: it may have
		// folded the merged chunks the request sent unfolded.
		merged = wfs.ackedBase(resp, merged)
		if fh.baseEntry.Load() == nil {
			// An unpublished create goes on with another client's file: the
			// kernel has it empty.
			defer wfs.dropKernelFileCache(fh.inode)
		}
		fh.rebaseEntry(merged, requestEntry)
		baseSnapshot = merged
	} else {
		acked := wfs.ackedBase(resp, baseSnapshot)
		fh.installStoredChunks(acked, baseSnapshot)
		fh.adoptIdentity(acked)
		fh.unusedChunks = nil
	}

	event := resp.GetMetadataEvent()
	if event == nil {
		event = metadataUpdateEvent(string(dir), request.Entry)
		if event != nil {
			event.TsNs = ackVersionTsNs(resp)
		}
	}
	// The filer acknowledged this state at the event's log position (or, for
	// a no-op create, at the response's log position); older queued
	// subscription events must not roll the handle back.
	fh.setAuthoritativeBase(wfs.ackedBase(resp, baseSnapshot))
	fh.advanceEntryVersion(ackVersionTsNs(resp), resp.GetLogSignature())
	if applyErr := wfs.applyLocalMetadataEvent(context.Background(), event); applyErr != nil {
		glog.Warningf("flush %s: best-effort metadata apply failed: %v", fileFullPath, applyErr)
		wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(dir))
	}

	if err == nil && fh.pageWrites.Load() == publication.writes {
		fh.pendingAppend = false
		fh.pendingAttrs = 0
		fh.dirtyMetadata.Store(false)
		fh.dirtyContent = false
	}

	return err
}

// lockFlushTarget takes the publication lock of the name a flush of fh
// publishes through, then the handle's lock, and returns that name once both
// are held: an unlink or a rename can land while the flush waits for them.
// Attribute acknowledgement, local retention and a rename's filer call hold
// the publication lock, so it comes before the handle's active lock.
func (wfs *WFS) lockFlushTarget(fh *FileHandle, intention, dir, name string) (util.FullPath, string, string, func(), error) {
	fileFullPath, dir, name := wfs.flushTarget(fh, dir, name)
	for attempt := 0; ; attempt++ {
		unlock := wfs.lockMetadataPublication(fileFullPath)
		fhActiveLock := wfs.fhLockTable.AcquireLock(intention, fh.fh, util.ExclusiveLock)
		wfs.followDirectory(fh)
		nowPath, nowDir, nowName := wfs.flushTarget(fh, dir, name)
		if nowPath == fileFullPath && nowDir == dir && nowName == name {
			return fileFullPath, dir, name, func() {
				wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
				unlock()
			}, nil
		}
		wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
		unlock()
		if attempt == 3 {
			return "", "", "", nil, fmt.Errorf("flush %s: name changed while waiting for its locks, now %s", fileFullPath, nowPath)
		}
		fileFullPath, dir, name = nowPath, nowDir, nowName
	}
}

// flushTarget returns the lock path and the name a flush of fh publishes
// through: the caller's name while it still names the file, else the name the
// file has now.
func (wfs *WFS) flushTarget(fh *FileHandle, dir, name string) (util.FullPath, string, string) {
	fileFullPath := fh.FullPath()
	if resolved := util.FullPath(dir).Child(name); fileFullPath != "" && fileFullPath != resolved {
		if inode, found := wfs.inodeToPath.GetInode(resolved); !found || inode != fh.inode {
			dir, name = fileFullPath.DirAndName()
		}
	}
	return fileFullPath, dir, name
}

// createContentEntry publishes a handle's whole entry only over the filer
// state the handle observed. Deferred creates expect no entry; existing
// handles compare the full base, including inode identity. The unary call
// keeps a refused condition apart from an I/O failure; the mutation stream
// reduces it to EIO.
//
// When the stored entry moved on, the handle's own changes since its base are
// replayed onto it and published against it, so a peer's acknowledged chunks
// survive. merged is that entry in local ids; nil when the request went as is.
// With writes still buffered, the merge must keep room for them.
func (wfs *WFS) createContentEntry(ctx context.Context, fh *FileHandle, request *filer_pb.CreateEntryRequest, local *filer_pb.Entry, buffered bool, publication *contentPublication, fold *chunkFold) (resp *filer_pb.CreateEntryResponse, merged *filer_pb.Entry, err error) {
	defer wfs.lookupAnswers.change(util.NewFullPath(request.Directory, request.Entry.Name))()
	opened := fh.openedToWrite.Load()
	defer func() {
		if err == nil {
			fh.openedToWrite.CompareAndSwap(opened, 0)
		}
	}()
	base := fh.baseEntry.Load()
	guard := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}
	var expected *filer_pb.Entry
	if base != nil {
		expected = proto.Clone(base).(*filer_pb.Entry)
		wfs.mapPbIdFromLocalToFiler(expected)
		guard = &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: expected}
	}
	sent := request.Entry
	number, crtime := sent.GetAttributes().GetInode(), sent.GetAttributes().GetCrtime()
	// A failed flush the filer may have stored keeps what it sent, to tell it
	// from a peer's chunks. Only the flush's own request carries its fold (a
	// merge sends another entry): unless the filer refused its only send, the
	// filer may hold its manifests.
	foldSends, foldRefused, mayStore := 0, false, false
	placed := false // the filer has the append that the handle kept
	defer func() {
		if err == nil || !mayStore {
			return
		}
		publication.mayStore = true
		kept := fold
		if foldSends == 1 && foldRefused {
			kept = nil
		}
		fh.noteFailedFlush(kept, fold.unfoldChunks(sent.Chunks), sent)
	}()
	for attempt := 0; ; attempt++ {
		if guardErr := wfs.checkContentPublication(fh, guard.ExpectedEntry); guardErr != nil {
			return nil, nil, guardErr
		}
		request.Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{guard}}
		sends := 0
		err = wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
			sends++
			var callErr error
			resp, callErr = filer_pb.CreateEntryWithResponse(ctx, client, request)
			wfs.noteAnswer(resp)
			if errors.Is(callErr, filer_pb.ErrPreconditionFailed) {
				publication.refused = true
			}
			if request.Entry == sent {
				foldSends++
				foldRefused = filer_pb.IsFilerVerdict(callErr)
			}
			return callErr
		})
		// A send's answer is lost when it brought no verdict, or when the
		// attempt's deadline dropped it: the walk then sends again, or ends
		// without the verdict.
		mayStore = mayStore || sends > 1 || sends == 1 && err != nil && !filer_pb.IsFilerVerdict(err)
		if err == nil && filer.FileSize(request.Entry) > 0 {
			fh.interruptedCopy = nil // the filer copies into an empty file only
		}
		if err == nil && request.Entry != sent {
			merged = proto.Clone(request.Entry).(*filer_pb.Entry)
			wfs.mapPbIdFromFilerToLocal(merged)
			if placed {
				fh.appendKept = nil
			}
		}
		if err == nil || attempt >= maxContentFlushMerges || !errors.Is(err, filer_pb.ErrPreconditionFailed) {
			return resp, merged, err
		}
		if publication.overlaid && !buffered {
			return resp, nil, err // the flush looks at what others have stored, and compares it
		}
		if base == nil {
			// An unpublished create expects no entry at its name. One that a
			// send of this create stored, its answer lost, is the create
			// done: publish the handle's entry over it.
			if stored := wfs.ownLostCreate(ctx, fh, request, sent, local, fold, mayStore); stored != nil {
				glog.V(0).Infof("content flush %s/%s: a send of this create whose answer was lost stored it; publishing over it", request.Directory, request.Entry.Name)
				guard = &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: stored}
			} else if again := wfs.createAgain(ctx, fh, request, mayStore); again != nil {
				guard = again
			} else if stored, answer := wfs.openStored(ctx, fh, request); stored != nil {
				request.Entry, merged = stored, proto.Clone(stored).(*filer_pb.Entry)
				wfs.mapPbIdFromFilerToLocal(merged)
				return answer, merged, nil
			} else {
				return resp, merged, err
			}
			// The refusal was over the create's own entry, or one that it
			// replaces or that is gone.
			publication.refused = false
			// The filer keeps the number and the creation time of an entry that
			// is replaced. Sent with them, the new one is known for the create's
			// own if the answer to this send is lost.
			if a := sent.GetAttributes(); a != nil {
				a.Inode, a.Crtime = number, crtime
				if replaced := guard.GetExpectedEntry(); replaced.GetAttributes() != nil {
					// An old filer stores no number: the others have one for it.
					a.Inode, a.Crtime = filer.FromPbEntry(request.Directory, replaced).ShownInode(), replaced.Attributes.Crtime
				}
			}
			continue
		}
		stored, _, _ := wfs.lookupRefusedEntry(ctx, request.Directory, request.Entry.Name)
		if stored == nil {
			return resp, nil, err
		}
		if fh.storedInterruptedCopy(expected, stored) {
			// The program was told that nothing is copied, and what it did then
			// is in the handle: no peer's change, publish over it.
			glog.V(0).Infof("content flush %s/%s: the filer stored a copy that a signal had ended; publishing over it", request.Directory, request.Entry.Name)
			publication.refused = false
			guard = &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: stored}
			continue
		}
		mark := fh.markSince(base)
		// The flush's own fold is no change of content: merge the chunks. A
		// retried request may have stored it already.
		unfoldedLocal := fold.unfold(local)
		if publication.overlaid && peerChangedChunks(mark.unfoldOwn(fold.unfold(stored), unfoldedLocal), base, unfoldedLocal) {
			return resp, nil, err // so does the periodic one: the handle's would hide what they have
		}
		if publication.appends && unpublishedBelow(unfoldedLocal, base, fold.unfold(stored)) {
			return resp, nil, errFilerAppends
		}
		if mark.rewrote && mark.storedRewrite(fold.unfold(stored), fold.unfold(sent)) {
			// Not a peer's change, which the rewrite must not go over, but the
			// rewrite itself, its answer lost: the refusal was over it.
			mark.rewrote, publication.refused = false, false
		}
		own, ownSent := unfoldedLocal, fold.unfold(sent)
		if placed = wfs.option.ConcurrentWriteMerge && fh.appendKept != nil && withoutPlacedOwnChunks(fold.unfold(stored), base, unfoldedLocal, &own); placed {
			// The kept append is in the file, where the filer has put it.
			withoutPlacedOwnChunks(fold.unfold(stored), base, ownSent, &ownSent)
			mark.sent = mark.sent.without(unfoldedLocal.GetChunks())
			if mark.grew {
				own.Attributes.FileSize = filer.FileSize(unfoldedLocal)
			}
		}
		next, ok := wfs.mergeOwnContent(fold.unfold(stored), base, own, ownSent, mark)
		if !ok && sameContentFile(stored, base) {
			path := util.FullPath(request.Directory).Child(request.Entry.Name)
			var expanded *filer_pb.Entry
			if mark.rewrote {
				// The rewrite may sit in a manifest the handle cannot name. It
				// is compared whole: unfoldOwn drops a peer's cut of a chunk
				// the handle sent.
				if all := wfs.expandStoredManifests(ctx, path, mark.unfold(fold.unfold(stored)), base, unfoldedLocal); all != nil && mark.storedRewrite(all, fold.unfold(sent)) {
					mark.rewrote, publication.refused, expanded = false, false, all
				}
			}
			if expanded == nil {
				expanded = wfs.expandStoredManifests(ctx, path, mark.unfoldOwn(fold.unfold(stored), own), base, own)
			}
			if expanded != nil {
				next, ok = wfs.mergeOwnContent(expanded, base, own, ownSent, mark)
			}
		}
		if !ok || buffered && !mergeKeepsBuffered(next, unfoldedLocal) {
			return resp, nil, err
		}
		glog.V(1).Infof("content flush %s/%s: entry changed since the handle's base, merging", request.Directory, request.Entry.Name)
		request.Entry = next
		guard = &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: stored}
	}
}

// createAgain returns the condition under which to send an unpublished create
// again that was refused over a file another client has made since, or nil not
// to. An open with O_TRUNC wants the file empty whether it is there or not. Had
// the other client's been there, the open would have emptied it and this content
// gone into it, so it goes over that file now. By now the name may be free as
// well, for any create but one with O_EXCL: the other client renamed its file
// away.
//
// Any other create would have opened that file with what it holds, see
// openStored. One with a send whose answer was lost is refused: what is there may
// be that send, with another client's change since (see ownLostCreate). So is one
// over a file with something that the open would have kept and this create would
// replace: another owner, mode or lifetime, or extended attributes.
func (wfs *WFS) createAgain(ctx context.Context, fh *FileHandle, request *filer_pb.CreateEntryRequest, mayStore bool) *filer_pb.WriteCondition_Clause {
	if fh.createFlags&syscall.O_EXCL != 0 || mayStore || len(fh.markSince(nil).sends) > 0 {
		return nil
	}
	stored, _, free := wfs.lookupRefusedEntry(ctx, request.Directory, request.Entry.Name)
	if free {
		glog.V(1).Infof("content flush %s/%s: the file made here since the open is gone again; creating this one", request.Directory, request.Entry.Name)
		return &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}
	}
	if fh.truncatedBy == nil || stored == nil || !wfs.mayTruncate(*fh.truncatedBy, stored) || !sameButContent(stored, request.Entry) {
		return nil
	}
	if filer.FileSize(request.Entry) == 0 && filer.FileSize(stored) > 0 {
		return nil // nothing was written here: only the other client's content would go
	}
	glog.V(0).Infof("content flush %s/%s: another client made a file here since the open with O_TRUNC; publishing over it", request.Directory, request.Entry.Name)
	return &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: stored}
}

// openStored returns the file that refused an unpublished create in which nothing
// was written, as by touch, for the create to go on with, and the answer that goes
// with it: nothing is sent to the filer. Had that file been there, the open would
// have got it, and left it as it is. nil refuses the create.
//
// An open with O_TRUNC would have emptied it, and gets it only if that is done next,
// see withEmptying.
//
// The handle may have more opens than the one that made it. They were admitted by the
// owner and the mode of the file made here, so the other one must have the same, and no
// access ACL. If any of them is O_APPEND, it must be empty as well: the kernel has that one
// write at the end that it knows, which is that of the file made here. See joinCreatedFile
// for the others.
func (wfs *WFS) openStored(ctx context.Context, fh *FileHandle, request *filer_pb.CreateEntryRequest) (*filer_pb.Entry, *filer_pb.CreateEntryResponse) {
	emptying, _ := ctx.Value(emptyingKey{}).(bool)
	if fh.createFlags&syscall.O_EXCL != 0 || fh.createFlags&syscall.O_TRUNC != 0 && !emptying || wfs.option.WritebackCache {
		return nil, nil
	}
	if fh.dirtyContent || fh.servedSize() > 0 || fh.pendingAttrs != 0 {
		return nil, nil
	}
	path := util.NewFullPath(request.Directory, request.Entry.Name)
	stored, version, err := wfs.lookupOwnerEntry(ctx, path)
	if err != nil || stored.IsDirectory || len(stored.HardLinkId) > 0 || stored.RemoteEntry != nil || stored.WormEnforcedAtTsNs != 0 || stored.SSEType() != filer_pb.SSEType_NONE {
		return nil, nil
	}
	if a, b := stored.GetAttributes(), request.Entry.GetAttributes(); a == nil || a.Uid != b.GetUid() || a.Gid != b.GetGid() || a.FileMode != b.GetFileMode() || stored.Extended[accessACLKey] != nil {
		return nil, nil
	}
	if filer.FileSize(stored) > 0 && wfs.fhMap.hasAppendOpen(fh) {
		return nil, nil
	}
	glog.V(0).Infof("content flush %s: another client made a file here since the open, which wrote nothing; going on with that one", path)
	return stored, &filer_pb.CreateEntryResponse{LogTsNs: version.tsNs, LogSignature: version.signature}
}

type emptyingKey struct{}

// withEmptying marks the flush before a truncate to nothing.
func withEmptying(ctx context.Context) context.Context {
	return context.WithValue(ctx, emptyingKey{}, true)
}

// mayTruncate reports whether an open with O_TRUNC by opener would empty
// stored, and nothing else: it is a regular file which opener may write, with
// no other name and no object elsewhere.
func (wfs *WFS) mayTruncate(opener fuse.Owner, stored *filer_pb.Entry) bool {
	if stored.IsDirectory || stored.GetAttributes() == nil || len(stored.HardLinkId) > 0 || stored.RemoteEntry != nil {
		return false
	}
	held := proto.Clone(stored).(*filer_pb.Entry)
	wfs.mapPbIdFromFilerToLocal(held)
	a := held.Attributes
	return os.FileMode(a.FileMode).IsRegular() && hasAccess(opener.Uid, opener.Gid, a.Uid, a.Gid, a.FileMode, fuse.W_OK)
}

// sameButContent reports whether stored loses nothing but its content when sent
// is stored over it. The filer keeps the number and the creation time. A file
// that a WORM rule has sealed would lose the seal as well.
func sameButContent(stored, sent *filer_pb.Entry) bool {
	was, is := stored.GetAttributes(), sent.GetAttributes()
	return was.GetUid() == is.GetUid() && was.GetGid() == is.GetGid() && was.GetFileMode() == is.GetFileMode() && was.GetTtlSec() == is.GetTtlSec() &&
		was.GetUserName() == is.GetUserName() && slices.Equal(was.GetGroupName(), is.GetGroupName()) &&
		len(stored.Extended) == 0 && stored.WormEnforcedAtTsNs == 0
}

// lookupRefusedEntry reads the entry a refused create ran into, with its log
// position, within one filer call: a read that stalls must not hold or replay
// the refusal. gone reports the filer's answer that nothing is there.
func (wfs *WFS) lookupRefusedEntry(ctx context.Context, dir, name string) (stored *filer_pb.Entry, tsNs int64, gone bool) {
	ctx, cancel := context.WithTimeout(ctx, wfs.filerRPCWait())
	defer cancel()
	_ = wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		found, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if err == nil {
			stored, tsNs = found.Entry, found.LogTsNs
		}
		gone = errors.Is(err, filer_pb.ErrNotFound)
		return err
	})
	return stored, tsNs, gone
}

// ownLostCreate returns the entry that refused an unpublished create when a
// send of the create itself stored it and lost its answer: the filer commits
// a create before it answers, so such a send fails, or is sent again and
// refused over its own entry. The candidates are this flush's request when a
// send of it may have been stored (mayStore), and the requests of earlier
// flushes of the handle that failed that way, which its mark keeps. nil when
// there is none, when no filer answers the lookup, or when the entry is not
// what one of them stored (see storedBySend). The lookup runs as askAfresh
// asks: the filer that lost the answer may still not answer.
func (wfs *WFS) ownLostCreate(ctx context.Context, fh *FileHandle, request *filer_pb.CreateEntryRequest, sent, local *filer_pb.Entry, fold *chunkFold, mayStore bool) *filer_pb.Entry {
	mark := fh.markSince(nil)
	sends := mark.sends
	if mayStore {
		sends = append(sends[:len(sends):len(sends)], sent)
	}
	if len(sends) == 0 {
		return nil
	}
	stored := wfs.lookupAfresh(ctx, request.Directory, request.Entry.Name)
	if stored == nil {
		return nil
	}
	// The manifests of the handle's own folds are no content of another's.
	unfold := func(e *filer_pb.Entry) *filer_pb.Entry {
		e = fold.unfold(e)
		for _, f := range mark.folds {
			e = f.unfold(e)
		}
		return e
	}
	bareBy := func(e *filer_pb.Entry, withChunks bool) bool {
		if len(mark.bareSends) == 0 {
			return false
		}
		var visible [sha256.Size]byte
		if withChunks {
			visible = visibleChunks(e.GetChunks())
		}
		return slices.ContainsFunc(mark.bareSends, func(s bareSend) bool {
			return storedAttributesBySend(e, s.entry, s.entry) && (!withChunks || s.visible == visible)
		})
	}
	sentBy := func(e *filer_pb.Entry) bool {
		for _, s := range sends {
			if storedBySend(e, s, unfold(s)) {
				return true
			}
		}
		// A send kept without its chunks: a read takes the chunks it took, and
		// the others are among those the handle sent.
		return bareBy(e, true) && mark.sent.holdsAll(e.GetChunks())
	}
	unfolded := unfold(stored)
	if sentBy(unfolded) {
		return stored
	}
	if !slices.ContainsFunc(sends, func(s *filer_pb.Entry) bool { return storedAttributesBySend(unfolded, s, unfold(s)) }) && !bareBy(unfolded, false) {
		return nil
	}
	// The filer may have folded the chunks into a manifest of its own.
	if expanded := wfs.expandStoredManifests(ctx, util.FullPath(request.Directory).Child(request.Entry.Name), unfolded, nil, local); expanded != nil && sentBy(expanded) {
		return stored
	}
	return nil
}

// storedBySend reports whether stored is what a create that sent leaves on
// the filer, and nothing since: the same file or directory, of the type sent,
// with the inode and creation time the create stamped; the mode, owner,
// modification time, size, mime, extended attributes and inline content it
// sent; and the chunks it sent, less only those later chunks hide (the filer
// drops them). A change by anyone since, a chmod, a truncate, a write, an xattr
// or an S3 tag, makes it another entry, which the create must not be published
// over. unfolded is sent with the handle's own manifests expanded, as stored
// comes.
//
// Another file has the same inode and creation time only if an earlier filer or
// mount created it at the same path in the same second (see
// AllocateInode). A create stamps its modification time to the nanosecond
// (createStampNs), so another create's entry differs from it there; one made
// without the stamp holds the same attributes and content only if it is empty
// and made by the same user: the state a create without O_EXCL leaves anyway.
// An exclusive create takes only an entry with its stamp for its own
// (ownExclusiveCreate).
func storedBySend(stored, sent, unfolded *filer_pb.Entry) bool {
	if !storedAttributesBySend(stored, sent, unfolded) {
		return false
	}
	// A chunk's time decides which of two overlapping chunks a read takes.
	sentChunks := make(map[string]int64, len(unfolded.GetChunks()))
	for _, c := range unfolded.GetChunks() {
		sentChunks[contentChunkKey(c)] = c.ModifiedTsNs
	}
	for _, c := range stored.GetChunks() {
		key := contentChunkKey(c)
		if ts, ok := sentChunks[key]; !ok || ts != c.ModifiedTsNs {
			return false
		}
		delete(sentChunks, key)
	}
	if len(sentChunks) == 0 {
		return true
	}
	// The filer drops only the plain chunks of the request that newer ones
	// hide; a manifest's members hide none.
	_, plain := filer.SeparateManifestChunks(sent.GetChunks())
	_, covered, err := filer.CompactFileChunks(context.Background(), nil, plain)
	if err != nil {
		return false
	}
	for _, c := range covered {
		delete(sentChunks, contentChunkKey(c))
	}
	return len(sentChunks) == 0
}

// visibleChunks digests the chunks a read of chunks takes: the manifests, and
// the plain chunks newer plain ones do not hide all of. The filer may drop the
// others.
func visibleChunks(chunks []*filer_pb.FileChunk) [sha256.Size]byte {
	manifests, plain := filer.SeparateManifestChunks(chunks)
	if compacted, _, err := filer.CompactFileChunks(context.Background(), nil, plain); err == nil {
		plain = compacted
	}
	keys := make([]string, 0, len(manifests)+len(plain))
	for _, c := range slices.Concat(manifests, plain) {
		keys = append(keys, fmt.Sprintf("%s#%d", contentChunkKey(c), c.ModifiedTsNs))
	}
	slices.Sort(keys)
	return sha256.Sum256([]byte(strings.Join(keys, "\n")))
}

// storedAttributesBySend reports whether stored holds what storedBySend
// compares besides the chunks, none of which a manifest changes.
func storedAttributesBySend(stored, sent, unfolded *filer_pb.Entry) bool {
	if stored == nil || sent == nil || unfolded == nil || stored.IsDirectory != sent.IsDirectory || len(stored.HardLinkId) > 0 || stored.RemoteEntry != nil {
		return false
	}
	a, b := sent.GetAttributes(), stored.GetAttributes()
	if a.GetInode() == 0 || b.GetInode() != a.GetInode() || b.GetCrtime() != a.GetCrtime() ||
		b.GetFileMode() != a.GetFileMode() || b.GetUid() != a.GetUid() || b.GetGid() != a.GetGid() ||
		b.GetMtime() != a.GetMtime() || b.GetMtimeNs() != a.GetMtimeNs() || b.GetSymlinkTarget() != a.GetSymlinkTarget() ||
		b.GetUserName() != a.GetUserName() || !slices.Equal(b.GetGroupName(), a.GetGroupName()) ||
		filer.FileSize(stored) != filer.FileSize(unfolded) {
		return false
	}
	// A chmod or chown to the same values changes only the ctime.
	sentSec, sentNsec := filer.CtimeOf(a)
	if sec, nsec := filer.CtimeOf(b); sec != sentSec || nsec != sentNsec {
		return false
	}
	if !bytes.Equal(stored.Content, sent.Content) || !maps.EqualFunc(stored.Extended, sent.Extended, bytes.Equal) {
		return false
	}
	// The filer stores a file's application/octet-stream as no mime.
	mime := a.GetMime()
	return b.GetMime() == mime || b.GetMime() == "" && mime == "application/octet-stream"
}

// expandStoredManifests returns stored with each manifest base and local lack
// replaced by the chunks it holds, or nil when it has none or one cannot be
// read. A fold changes no content, and the handle cannot name every fold of
// its own chunks: one the filer made, or one past maxFailedFolds.
func (wfs *WFS) expandStoredManifests(ctx context.Context, path util.FullPath, stored, base, local *filer_pb.Entry) *filer_pb.Entry {
	known := make(map[string]bool, len(base.GetChunks())+len(local.GetChunks()))
	for _, e := range []*filer_pb.Entry{base, local} {
		for _, c := range e.GetChunks() {
			known[contentChunkKey(c)] = true
		}
	}
	var unknown []*filer_pb.FileChunk
	for _, c := range stored.GetChunks() {
		if c.IsChunkManifest && !known[contentChunkKey(c)] {
			unknown = append(unknown, c)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	wfs.readAuth.Track(path, unknown)
	ctx, cancel := context.WithTimeout(ctx, wfs.filerRPCWait())
	defer cancel()
	resolve := func(manifest *filer_pb.FileChunk) ([]*filer_pb.FileChunk, error) {
		return truncateManifestResolver(ctx, wfs, manifest)
	}
	chunks := make([]*filer_pb.FileChunk, 0, len(stored.Chunks))
	for _, c := range stored.Chunks {
		if !c.IsChunkManifest || known[contentChunkKey(c)] {
			chunks = append(chunks, c)
			continue
		}
		held, err := filer.ExpandManifestAt(c, -1, resolve)
		if err != nil {
			glog.V(1).Infof("content flush %s: %v", path, err)
			return nil
		}
		chunks = append(chunks, held...)
	}
	expanded := proto.Clone(stored).(*filer_pb.Entry)
	expanded.Chunks = chunks
	return expanded
}

// mergeOwnContent merges as mergeContentEntry does, onto stored without the
// handle's own cut writes. Without ConcurrentWriteMerge a stored chunk change
// that is neither base's nor the handle's is not merged: only attributes, and
// the handle's own commits, are. The result has the access ACL that goes with
// its permission bits.
func (wfs *WFS) mergeOwnContent(stored, base, local, sent *filer_pb.Entry, mark baseMark) (*filer_pb.Entry, bool) {
	// The filer uncached the object the handle's chunks were laid over.
	if stored.IsInRemoteOnly() && !base.IsInRemoteOnly() {
		return nil, false
	}
	stored = mark.unfoldOwn(stored, local)
	if !wfs.option.ConcurrentWriteMerge && peerChangedChunks(stored, base, local) {
		return nil, false
	}
	stored, ok := orderedAsBaseCopy(stored, base, local)
	if !ok {
		return nil, false
	}
	merged, ok := mergeContentEntry(stored, base, local, sent, mark.truncatedTo, mark.rewrote)
	if ok {
		was, mode := base.GetAttributes().GetFileMode(), local.GetAttributes().GetFileMode()
		if mark.chmod {
			merged.Attributes.FileMode = mode
		} else if clearsSetID(was, mode) {
			merged.Attributes.FileMode = stored.GetAttributes().GetFileMode() &^ (was &^ mode) // a peer's chmod stays
		}
		mergeAccessACL(merged, stored, base, local, mark)
	}
	return merged, ok
}

// orderedAsBaseCopy orders under the handle's writes a stored entry that
// holds only a new copy of the remote object base held cached: the filer
// evicted base's copy, and a read cached the object again. The filer stamps
// a copy with the time it fetched it, and a write since base orders after
// base's chunks only. When the copy's stamp is gone, its chunks cannot be
// told from a peer's, and stored is not merged if one of them would hide a
// write of the handle's.
func orderedAsBaseCopy(stored, base, local *filer_pb.Entry) (*filer_pb.Entry, bool) {
	replaced, fresh := replacedBaseCopy(stored, base)
	if !replaced {
		return stored, true
	}
	if !fresh {
		return stored, !hidesNewWrite(stored, base, local)
	}
	floor := filer.LatestModifiedTsNs(base.Chunks)
	if floor <= 0 || filer.LatestModifiedTsNs(stored.Chunks) <= floor {
		return stored, true
	}
	ordered := proto.Clone(stored).(*filer_pb.Entry)
	for _, c := range ordered.Chunks {
		c.ModifiedTsNs = min(c.ModifiedTsNs, floor)
	}
	return ordered, true
}

// replacedBaseCopy reports whether stored holds none of the chunks of base,
// a synced copy of the remote object stored still names, as after the filer
// evicted it: only a synced copy is evicted. fresh reports that stored's own
// sync stamp shows it holds only a new copy: a content write since the fetch
// clears the stamp.
func replacedBaseCopy(stored, base *filer_pb.Entry) (replaced, fresh bool) {
	s, b := stored.GetRemoteEntry(), base.GetRemoteEntry()
	if b.GetLastLocalSyncTsNs() <= 0 || len(base.Chunks) == 0 || !filer.SameRemoteObject(s, b) {
		return false, false
	}
	baseFiles := make(map[string]bool, len(base.Chunks))
	for _, c := range base.Chunks {
		baseFiles[contentFileIdKey(c)] = true
	}
	for _, c := range stored.Chunks {
		if baseFiles[contentFileIdKey(c)] {
			return false, false
		}
	}
	return true, s.LastLocalSyncTsNs > 0 && s.LastLocalSyncTsNs != b.LastLocalSyncTsNs
}

// hidesNewWrite reports whether a chunk of stored that local does not hold
// is newer than a chunk local added since base over the same bytes.
func hidesNewWrite(stored, base, local *filer_pb.Entry) bool {
	inBase := make(map[string]bool, len(base.Chunks))
	for _, c := range base.Chunks {
		inBase[contentChunkKey(c)] = true
	}
	inLocal := make(map[string]bool, len(local.Chunks))
	var added []*filer_pb.FileChunk
	for _, c := range local.Chunks {
		key := contentChunkKey(c)
		inLocal[key] = true
		if !inBase[key] {
			added = append(added, c)
		}
	}
	for _, s := range stored.Chunks {
		if inLocal[contentChunkKey(s)] {
			continue
		}
		for _, c := range added {
			if s.ModifiedTsNs > c.ModifiedTsNs && s.Offset < c.Offset+int64(c.Size) && c.Offset < s.Offset+int64(s.Size) {
				return true
			}
		}
	}
	return false
}

// peerChangedChunks reports a chunk change in stored that is neither base's
// nor local's: a chunk added beside them, or a base chunk local still holds
// but stored dropped.
func peerChangedChunks(stored, base, local *filer_pb.Entry) bool {
	held := make(map[string]bool, len(base.GetChunks())+len(local.GetChunks()))
	for _, c := range local.GetChunks() {
		held[contentChunkKey(c)] = true
	}
	inStored := make(map[string]bool, len(stored.GetChunks()))
	for _, c := range stored.GetChunks() {
		inStored[contentChunkKey(c)] = true
	}
	for _, c := range base.GetChunks() {
		key := contentChunkKey(c)
		if held[key] && !inStored[key] {
			return true
		}
		held[key] = true
	}
	for _, c := range stored.GetChunks() {
		if !held[contentChunkKey(c)] {
			return true
		}
	}
	return false
}

// maxContentFlushMerges bounds how often one flush rebases onto a moving entry.
// The flush's commitBudget bounds the time.
const maxContentFlushMerges = 30

// maxFlushMoves bounds how often one flush follows its file to another name.
const maxFlushMoves = 3

// mergeContentEntry replays what local changed since base onto stored: the
// chunks it added or dropped, and the attributes, extended keys and inline
// content it changed, taking those values from sent (local in stored's id
// space). Everything else keeps the stored value. A local truncation keeps
// the handle's size and clips stored chunks at the lowest size truncated to
// (truncatedTo, or -1); otherwise the stored size stands unless the handle
// changed its size or wrote past it. A time both sides moved keeps the later.
// A chunk both hold keeps the earlier time: the handle may have ordered a
// cached copy under its writes (orderedAsBaseCopy).
// A different file at the path, inline content changed on both sides,
// inline content next to chunks (reads stop at the inline bytes), a manifest
// across the truncate (its members keep their sizes), a local truncate across
// a chunk a peer wrote since base, or a local whole-file rewrite (rewrote)
// over a peer's chunk change cannot be merged: the truncate and the rewrite
// carry the handle's stale view.
func mergeContentEntry(stored, base, local, sent *filer_pb.Entry, truncatedTo int64, rewrote bool) (*filer_pb.Entry, bool) {
	if !sameContentFile(stored, base) {
		return nil, false
	}
	merged := proto.Clone(stored).(*filer_pb.Entry)
	merged.Name = sent.Name
	if !bytes.Equal(local.Content, base.Content) {
		if !bytes.Equal(stored.Content, base.Content) {
			return nil, false
		}
		merged.Content = sent.Content
	}

	inBase := make(map[string]bool, len(base.Chunks))
	baseFiles := make(map[string]bool, len(base.Chunks))
	for _, c := range base.Chunks {
		inBase[contentChunkKey(c)] = true
		baseFiles[contentFileIdKey(c)] = true
	}
	inLocal := make(map[string]*filer_pb.FileChunk, len(local.Chunks))
	for _, c := range local.Chunks {
		inLocal[contentChunkKey(c)] = c
	}
	localSize := filer.FileSize(local)
	if truncatedTo < 0 && localSize < filer.FileSize(base) {
		truncatedTo = int64(localSize)
	}
	peerChanged := len(stored.Chunks) != len(base.Chunks)
	merged.Chunks = merged.Chunks[:0]
	for _, c := range stored.Chunks {
		key := contentChunkKey(c)
		peerChanged = peerChanged || !inBase[key]
		held := inLocal[key]
		if truncatedTo >= 0 && c.Offset+int64(c.Size) > truncatedTo && !baseFiles[contentFileIdKey(c)] && held == nil {
			return nil, false
		}
		if inBase[key] != (held != nil) || truncatedTo >= 0 && c.Offset >= truncatedTo {
			continue
		}
		c = proto.Clone(c).(*filer_pb.FileChunk)
		if held != nil {
			c.ModifiedTsNs = min(c.ModifiedTsNs, held.ModifiedTsNs)
		}
		if truncatedTo >= 0 && c.Offset+int64(c.Size) > truncatedTo {
			if c.IsChunkManifest {
				return nil, false
			}
			c.Size = uint64(truncatedTo - c.Offset)
		}
		merged.Chunks = append(merged.Chunks, c)
	}
	if rewrote && peerChanged {
		return nil, false
	}
	size := int64(filer.FileSize(stored))
	if localSize != filer.FileSize(base) {
		size = max(size, int64(localSize))
	}
	for _, c := range local.Chunks {
		if !inBase[contentChunkKey(c)] {
			merged.Chunks = append(merged.Chunks, proto.Clone(c).(*filer_pb.FileChunk))
			size = max(size, c.Offset+int64(c.Size))
		}
	}
	if len(merged.Content) > 0 && len(merged.Chunks) > 0 {
		return nil, false
	}

	if merged.Attributes == nil {
		merged.Attributes = &filer_pb.FuseAttributes{}
	}
	baseAttrs, localAttrs := base.GetAttributes(), local.GetAttributes()
	if baseAttrs == nil {
		baseAttrs = &filer_pb.FuseAttributes{}
	}
	if localAttrs == nil {
		localAttrs = &filer_pb.FuseAttributes{}
	}
	m, b, l := merged.Attributes.ProtoReflect(), baseAttrs.ProtoReflect(), localAttrs.ProtoReflect()
	s := proto.Clone(sent.GetAttributes()).(*filer_pb.FuseAttributes).ProtoReflect()
	fields := m.Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		switch fd.Name() {
		case "file_size", "mtime", "mtime_ns", "ctime", "ctime_ns":
			continue
		}
		if l.Get(fd).Equal(b.Get(fd)) {
			continue
		}
		if s.Has(fd) {
			m.Set(fd, s.Get(fd))
		} else {
			m.Clear(fd)
		}
	}

	sa, sn := stored.GetAttributes(), sent.GetAttributes()
	if takesHandleTime(fuseTime(sa.GetMtime(), sa.GetMtimeNs()), fuseTime(baseAttrs.Mtime, baseAttrs.MtimeNs), fuseTime(localAttrs.Mtime, localAttrs.MtimeNs), fuseTime(sn.GetMtime(), sn.GetMtimeNs())) {
		merged.Attributes.Mtime, merged.Attributes.MtimeNs = sn.GetMtime(), sn.GetMtimeNs()
	}
	if takesHandleTime(fuseTime(sa.GetCtime(), sa.GetCtimeNs()), fuseTime(baseAttrs.Ctime, baseAttrs.CtimeNs), fuseTime(localAttrs.Ctime, localAttrs.CtimeNs), fuseTime(sn.GetCtime(), sn.GetCtimeNs())) {
		merged.Attributes.Ctime, merged.Attributes.CtimeNs = sn.GetCtime(), sn.GetCtimeNs()
	}

	for k, v := range local.Extended {
		if old, found := base.Extended[k]; !found || !bytes.Equal(old, v) {
			if merged.Extended == nil {
				merged.Extended = make(map[string][]byte)
			}
			merged.Extended[k] = sent.Extended[k]
		}
	}
	for k := range base.Extended {
		if _, found := local.Extended[k]; !found {
			delete(merged.Extended, k)
		}
	}
	if truncatedTo >= 0 {
		size = int64(localSize)
	}
	merged.Attributes.FileSize = uint64(size)
	// A peer truncate must not turn local pending data into a successful hole.
	if filer.FileSize(stored) < filer.FileSize(base) && contentGapAfter(merged, filer.FileSize(stored)) {
		return nil, false
	}
	// A digest names the bytes of the side it came from; content that is
	// neither side's gets an ETag of its own.
	switch {
	case sameEntryContent(merged, stored):
		copyContentDigest(merged, stored)
	case sameEntryContent(merged, local):
		copyContentDigest(merged, sent)
	default:
		filer.ResetResizedDigest(merged)
	}
	return merged, true
}

func copyContentDigest(dst, src *filer_pb.Entry) {
	dst.ClearContentDigest()
	dst.Attributes.Md5 = bytes.Clone(src.GetAttributes().GetMd5())
	for _, k := range filer_pb.S3ContentDigestKeys {
		if v, found := src.Extended[k]; found {
			if dst.Extended == nil {
				dst.Extended = make(map[string][]byte)
			}
			dst.Extended[k] = v
		}
	}
}

// takesHandleTime reports whether a merge takes the time the handle sends:
// the handle moved it since base, and no peer moved it later. A delayed flush
// must not move a peer's time back.
func takesHandleTime(stored, base, local, sent time.Time) bool {
	return !local.Equal(base) && (stored.Equal(base) || !stored.After(sent))
}

func fuseTime(sec int64, nsec int32) time.Time {
	return time.Unix(sec, int64(nsec))
}

// sameContentFile reports whether stored is still the regular file base was:
// the same inode, or for an entry without one, the same creation time. A
// synthesized base with neither cannot tell. A file gets a link id with its
// first hard link and keeps that one.
func sameContentFile(stored, base *filer_pb.Entry) bool {
	if stored == nil || base == nil || stored.IsDirectory || len(base.HardLinkId) > 0 && !bytes.Equal(stored.HardLinkId, base.HardLinkId) {
		return false
	}
	if inode := base.GetAttributes().GetInode(); inode != 0 {
		return stored.GetAttributes().GetInode() == inode
	}
	crtime := base.GetAttributes().GetCrtime()
	return crtime == 0 || stored.GetAttributes().GetCrtime() == crtime
}

// contentChunkKey identifies a chunk reference: truncation shrinks a chunk in
// place, so the same file id at another size is a different reference. Both
// file id encodings give one key, and the chunk is left as is.
func contentChunkKey(c *filer_pb.FileChunk) string {
	return fmt.Sprintf("%s@%d+%d", contentFileIdKey(c), c.Offset, c.Size)
}

func contentFileIdKey(c *filer_pb.FileChunk) string {
	fid := c.Fid
	if fid == nil {
		if parsed, err := filer_pb.ToFileIdObject(c.FileId); err == nil {
			fid = parsed
		} else {
			return c.FileId
		}
	}
	return fmt.Sprintf("%d,%x,%x", fid.VolumeId, fid.FileKey, fid.Cookie)
}

// unpublishedChunks returns the chunks of dropped that the handle's base does
// not name and that chunks still covers. A commit deletes what it leaves out
// of the stored entry and what its own chunk list covers, so a covered chunk no
// stored entry ever named is only deleted if the request carries it. The filer
// compacts only plain chunks, so each one is sent only if newer plain chunks of
// the request hide all of it.
func (fh *FileHandle) unpublishedChunks(dropped, chunks []*filer_pb.FileChunk) (unpublished []*filer_pb.FileChunk) {
	inBase := make(map[string]bool)
	for _, c := range fh.baseEntry.Load().GetChunks() {
		inBase[contentFileIdKey(c)] = true
	}
	var visibles []*filer.Interval[*filer.VisibleInterval]
	resolved := false
	for _, c := range dropped {
		if inBase[contentFileIdKey(c)] {
			continue
		}
		if !resolved {
			resolved = true
			_, plain := filer.SeparateManifestChunks(chunks)
			list, err := filer.NonOverlappingVisibleIntervals(context.Background(), nil, plain, 0, math.MaxInt64)
			if err != nil {
				return nil
			}
			for x := list.Front(); x != nil; x = x.Next {
				visibles = append(visibles, x)
			}
		}
		start, stop := c.Offset, c.Offset+int64(c.Size)
		i := sort.Search(len(visibles), func(i int) bool { return visibles[i].StopOffset > start })
		for ; i < len(visibles) && start < stop; i++ {
			if visibles[i].StartOffset > start || visibles[i].TsNs <= c.ModifiedTsNs {
				break
			}
			start = visibles[i].StopOffset
		}
		if start >= stop {
			unpublished = append(unpublished, c)
		}
	}
	return unpublished
}

// ackedBase is the base an acknowledged create leaves: the entry the filer
// stored, in local ids. The filer stamps commit_ts_ns, crtime, inode and atime
// and may rewrite chunks, so the requested entry would never match it again.
// A filer that sends no event leaves the requested entry.
func (wfs *WFS) ackedBase(resp *filer_pb.CreateEntryResponse, requested *filer_pb.Entry) *filer_pb.Entry {
	stored := resp.GetMetadataEvent().GetEventNotification().GetNewEntry()
	if stored == nil {
		return requested
	}
	base := proto.Clone(stored).(*filer_pb.Entry)
	filer_pb.AfterEntryDeserialization(base.Chunks)
	wfs.mapPbIdFromFilerToLocal(base)
	return base
}

// shouldMergeChunks reports whether the non-manifest chunks are bloated
// enough to justify re-reading and re-uploading the file. The condition
// is: sum of compacted chunk sizes > 2 * logical file size.
func shouldMergeChunks(compactedChunks []*filer_pb.FileChunk, manifestChunks []*filer_pb.FileChunk) (totalChunkSize, fileSize uint64, merge bool) {
	for _, chunk := range compactedChunks {
		totalChunkSize += chunk.Size
	}
	// Count manifest coverage toward stored total. Each manifest holds
	// sub-chunks on volume servers that cover approximately Size bytes.
	// Without this, overlapping manifests accumulate undetected because
	// the merge condition only saw the (small) non-manifest chunk total.
	for _, chunk := range manifestChunks {
		totalChunkSize += chunk.Size
	}
	allChunks := make([]*filer_pb.FileChunk, 0, len(compactedChunks)+len(manifestChunks))
	allChunks = append(allChunks, compactedChunks...)
	allChunks = append(allChunks, manifestChunks...)
	fileSize = filer.TotalSize(allChunks)
	merge = fileSize > 0 && totalChunkSize > 2*fileSize
	return
}

// oldestVisibleTsNs is the stamp of the oldest data in [start, stop), or 0 if
// part of it is a hole. A merged chunk stamped so still yields to any write
// newer than some byte it holds.
func oldestVisibleTsNs(visibles []*filer.Interval[*filer.VisibleInterval], start, stop int64) int64 {
	tsNs := int64(math.MaxInt64)
	i := sort.Search(len(visibles), func(i int) bool { return visibles[i].StopOffset > start })
	for ; i < len(visibles) && start < stop; i++ {
		if visibles[i].StartOffset > start {
			return 0
		}
		tsNs = min(tsNs, visibles[i].TsNs)
		start = visibles[i].StopOffset
	}
	if start < stop {
		return 0
	}
	return tsNs
}

// maybeMergeChunks re-reads and re-uploads file data as properly sized chunks
// when the total stored chunk data significantly exceeds the logical file size,
// which happens after many random writes create partially-overlapping small chunks.
func (wfs *WFS) maybeMergeChunks(fileFullPath util.FullPath, compactedChunks []*filer_pb.FileChunk, manifestChunks []*filer_pb.FileChunk) ([]*filer_pb.FileChunk, error) {
	totalChunkSize, fileSize, merge := shouldMergeChunks(compactedChunks, manifestChunks)
	if !merge {
		return nil, nil
	}

	glog.V(0).Infof("%.1fx chunk bloat detected on %s (%d chunks, %d stored vs %d content), merging",
		float64(totalChunkSize)/float64(fileSize), fileFullPath, len(compactedChunks), totalChunkSize, fileSize)

	ctx := context.Background()
	allChunks := make([]*filer_pb.FileChunk, 0, len(compactedChunks)+len(manifestChunks))
	allChunks = append(allChunks, compactedChunks...)
	allChunks = append(allChunks, manifestChunks...)
	reader := filer.NewChunkStreamReaderFromLookup(ctx, wfs.LookupFn(), allChunks)
	defer reader.Close()

	list, err := filer.NonOverlappingVisibleIntervals(ctx, wfs.LookupFn(), allChunks, 0, int64(fileSize))
	if err != nil {
		return nil, err
	}
	var visibles []*filer.Interval[*filer.VisibleInterval]
	for x := list.Front(); x != nil; x = x.Next {
		visibles = append(visibles, x)
	}

	saveFunc := wfs.saveDataAsChunk(fileFullPath)
	chunkSize := wfs.option.ChunkSizeLimit
	if int64(fileSize) < chunkSize {
		chunkSize = int64(fileSize)
	}

	// The reader ends at a hole, so read each run of data on its own and
	// leave the holes between runs unwritten.
	var newChunks []*filer_pb.FileChunk
	buf := make([]byte, chunkSize)
	for i := 0; i < len(visibles); {
		start, stop := visibles[i].StartOffset, visibles[i].StopOffset
		for i++; i < len(visibles) && visibles[i].StartOffset == stop; i++ {
			stop = visibles[i].StopOffset
		}
		for offset := start; offset < stop; {
			n := int(min(int64(len(buf)), stop-offset))
			if _, readErr := reader.ReadAt(buf[:n], offset); readErr != nil {
				return nil, fmt.Errorf("read [%d,%d): %w", offset, offset+int64(n), readErr)
			}
			chunk, uploadErr := saveFunc(bytes.NewReader(buf[:n]), "", offset, oldestVisibleTsNs(visibles, offset, offset+int64(n)), uint64(n))
			if uploadErr != nil {
				return nil, uploadErr
			}
			newChunks = append(newChunks, chunk)
			offset += int64(n)
		}
	}

	glog.V(0).Infof("merged %s: %d chunks -> %d chunks", fileFullPath, len(compactedChunks)+len(manifestChunks), len(newChunks))

	return newChunks, nil
}
