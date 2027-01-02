package mount

import (
	"container/list"
	"context"
	"encoding/binary"
	"hash/maphash"
	"math"
	"runtime"
	"syscall"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

/**
	 * Open a file
	 *
	 * Open flags are available in fi->flags. The following rules
	 * apply.
	 *
	 *  - Creation (O_CREAT, O_EXCL, O_NOCTTY) flags will be
	 *    filtered out / handled by the kernel.
	 *
	 *  - Access modes (O_RDONLY, O_WRONLY, O_RDWR) should be used
	 *    by the filesystem to check if the operation is
	 *    permitted.  If the ``-o default_permissions`` mount
	 *    option is given, this check is already done by the
	 *    kernel before calling open() and may thus be omitted by
	 *    the filesystem.
	 *
	 *  - When writeback caching is enabled, the kernel may send
	 *    read requests even for files opened with O_WRONLY. The
	 *    filesystem should be prepared to handle this.
	 *
	 *  - When writeback caching is disabled, the filesystem is
	 *    expected to properly handle the O_APPEND flag and ensure
	 *    that each write is appending to the end of the file.
	 *
         *  - When writeback caching is enabled, the kernel will
	 *    handle O_APPEND. However, unless all changes to the file
	 *    come through the kernel this will not work reliably. The
	 *    filesystem should thus either ignore the O_APPEND flag
	 *    (and let the kernel handle it), or return an error
	 *    (indicating that reliably O_APPEND is not available).
	 *
	 * Filesystem may store an arbitrary file handle (pointer,
	 * index, etc) in fi->fh, and use this in other all other file
	 * operations (read, write, flush, release, fsync).
	 *
	 * Filesystem may also implement stateless file I/O and not store
	 * anything in fi->fh.
	 *
	 * There are also some flags (direct_io, keep_cache) which the
	 * filesystem may set in fi, to change the way the file is opened.
	 * See fuse_file_info structure in <fuse_common.h> for more details.
	 *
	 * If this request is answered with an error code of ENOSYS
	 * and FUSE_CAP_NO_OPEN_SUPPORT is set in
	 * `fuse_conn_info.capable`, this is treated as success and
	 * future calls to open and release will also succeed without being
	 * sent to the filesystem process.
	 *
	 * Valid replies:
	 *   fuse_reply_open
	 *   fuse_reply_err
	 *
	 * @param req request handle
	 * @param ino the inode number
	 * @param fi file information
*/

func (wfs *WFS) Open(cancel <-chan struct{}, in *fuse.OpenIn, out *fuse.OpenOut) (status fuse.Status) {
	var fileHandle *FileHandle
	var openFh FileHandleId
	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	since := time.Now()
	writes := in.Flags&fuse.O_ANYWRITE != 0
	if writes {
		wfs.awaitMove(cancel, in.NodeId)
		ctx = withFound(ctx)
	}
	fileHandle, openFh, status = wfs.AcquireHandle(ctx, in.NodeId, in.Flags, in.Uid, in.Gid)
	if status == fuse.Status(syscall.ESTALE) {
		// The kernel looks the path up again only once: an event that takes the
		// name from the inode it finds then would fail the open.
		wfs.awaitMove(cancel, in.NodeId)
	}
	var name util.FullPath
	if status == fuse.OK {
		name = fileHandle.FullPath()
	}
	// An open told so by AcquireHandle has the thread told as well.
	if (status == fuse.OK || status == fuse.Status(syscall.ESTALE)) && writes && wfs.resolvedLostName(&in.InHeader) {
		if status == fuse.OK {
			wfs.ReleaseHandle(openFh)
		}
		return fuse.Status(syscall.ESTALE)
	}
	if status == fuse.OK {
		if writes && wfs.noteOpenToWrite(ctx, fileHandle, name) {
			wfs.ReleaseHandle(openFh)
			return wfs.awaitLostName(&in.InHeader, name, since)
		}
		openFlags, sseStatus := wfs.encryptedOpenFlags(fileHandle, in.Flags)
		if sseStatus != fuse.OK {
			wfs.ReleaseHandle(openFh)
			return sseStatus
		}
		if wfs.option.SSES3CSIWrite && in.Flags&syscall.O_TRUNC != 0 && in.Flags&fuse.O_ANYWRITE != 0 {
			if status := wfs.resizeCSIEncryptedFile(ctx, fileHandle, 0); status != fuse.OK {
				wfs.ReleaseHandle(openFh)
				return status
			}
		}
		// Else the kernel would drop the reply when it asks for the size next.
		fileHandle.formerEnd.await(cancel)
		out.Fh = uint64(openFh)
		openFlags |= wfs.appendDirectIOFlag(in.Flags)
		out.OpenFlags = openFlags
		wfs.reportOpen(in.Flags, in.NodeId, fileHandle.GetEntry().GetEntry())

		// For read-only opens, set FOPEN_KEEP_CACHE when the file's mtime
		// has not changed since the last open.  This tells the kernel to
		// preserve its existing page cache, avoiding redundant reads.
		// An encrypted file bypasses the page cache (encryptedOpenFlags).
		if openFlags == 0 && in.Flags&fuse.O_ANYWRITE == 0 {
			if entry := fileHandle.GetEntry(); entry != nil && entry.Attributes != nil {
				wfs.applyKeepCacheFlag(in.NodeId, entry, contentHash(fileHandle.baseEntry.Load()), out)
			}
		}
		// OPEN carries no attributes: the kernel reads this entry under the
		// size it has cached for the node id, another file's once a peer
		// replaced it, and a program that seeks to the end to write there gets
		// that size too. With writeback caching the kernel keeps its own size.
		if wfs.fuseServer != nil && !wfs.option.WritebackCache && openMayNotifyKernel(runtime.GOOS) &&
			!fileHandle.formerEnd.holdsBack() { // else it asks once the page is gone
			wfs.refreshKernelAttr(in.NodeId, wfs.openKernelAttr(fileHandle))
		}
	}
	return status
}

/**
 * Release an open file
 *
 * Release is called when there are no more references to an open
 * file: all file descriptors are closed and all memory mappings
 * are unmapped.
 *
 * For every open call there will be exactly one release call (unless
 * the filesystem is force-unmounted).
 *
 * The filesystem may reply with an error, but error values are
 * not returned to close() or munmap() which triggered the
 * release.
 *
 * fi->fh will contain the value set by the open method, or will
 * be undefined if the open method didn't set any value.
 * fi->flags will contain the same flags as for open.
 *
 * Valid replies:
 *   fuse_reply_err
 *
 * @param req request handle
 * @param ino the inode number
 * @param fi file information
 */

// openMtimeCacheMaxSize bounds openMtimeCache to some 56 MB, which the map
// keeps once grown. The kernel drops the pages of a file opened again that has
// no record, so there should be one for every file whose pages it still holds.
const openMtimeCacheMaxSize = 1 << 20

// applyKeepCacheFlag compares the entry's mtime and the hash of its content
// against the last-seen ones and sets FOPEN_KEEP_CACHE when unchanged.
func (wfs *WFS) applyKeepCacheFlag(inode uint64, entry *LockedEntry, content int64, out *fuse.OpenOut) {
	current := [2]int64{entry.Attributes.Mtime*int64(time.Second) + int64(entry.Attributes.MtimeNs), content}
	wfs.openMtimeMu.Lock()
	prev, loaded := wfs.openMtimeCache[inode]
	if loaded && prev == current {
		out.OpenFlags |= fuse.FOPEN_KEEP_CACHE
	} else {
		if len(wfs.openMtimeCache) >= openMtimeCacheMaxSize {
			for k := range wfs.openMtimeCache {
				delete(wfs.openMtimeCache, k)
				break
			}
		}
		wfs.openMtimeCache[inode] = current
	}
	wfs.openMtimeMu.Unlock()
}

var contentHashSeed = maphash.MakeSeed()

// contentHash tells the content of an entry from another one: a file can be
// written over and get its old mtime back, as cp -p does. An open takes it of
// the handle's base, which is not changed in place as the entry is by writes.
func contentHash(entry *filer_pb.Entry) int64 {
	var hash maphash.Hash
	hash.SetSeed(contentHashSeed)
	hash.Write(entry.GetContent())
	var extent [16]byte
	for _, chunk := range entry.GetChunks() {
		hash.WriteString(chunk.GetFileIdString())
		binary.LittleEndian.PutUint64(extent[:8], uint64(chunk.Offset))
		binary.LittleEndian.PutUint64(extent[8:], chunk.Size)
		hash.Write(extent[:])
	}
	return int64(hash.Sum64())
}

// invalidateOpenMtimeCache removes an inode's cached mtime so the next Open
// does not set FOPEN_KEEP_CACHE with stale kernel page cache data. What the
// record of its attribute replies says goes too: it is left as unknown.
func (wfs *WFS) invalidateOpenMtimeCache(inode uint64) {
	wfs.openMtimeMu.Lock()
	delete(wfs.openMtimeCache, inode)
	if record := wfs.kernelAttrRecordOf(inode); record != nil {
		record.unknown, record.failed = true, false
	}
	wfs.openMtimeMu.Unlock()
}

// distrustKernelAttr marks the record of a node id unknown: the kernel may
// hold other attributes than the replies recorded for it carried.
func (wfs *WFS) distrustKernelAttr(inode uint64) {
	wfs.openMtimeMu.Lock()
	if record := wfs.kernelAttrRecordOf(inode); record != nil {
		record.unknown = true
	}
	wfs.openMtimeMu.Unlock()
}

// distrustKernelReply is distrustKernelAttr for a request that began then,
// recorded its reply, and has failed or still can.
func (wfs *WFS) distrustKernelReply(inode uint64, began time.Time) {
	wfs.openMtimeMu.Lock()
	if record := wfs.kernelAttrRecordOf(inode); record != nil {
		record.unknown = true
		record.failed = record.failed || !record.at.Before(began)
	}
	wfs.openMtimeMu.Unlock()
	if fh, found := wfs.fhMap.FindFileHandle(inode); found {
		// Without another size since, the kernel goes by the one it had.
		if since, ok := fh.kernelSizeSince.Load().(time.Time); ok && !since.Before(began) {
			fh.kernelSize.Store(kernelSizeUnsure)
		}
	}
}

// takeKernelSize has a handle that is being made start with the size of the last
// attribute reply, unless this mount changed the file since. A reply that fails
// after that finds the handle.
func (wfs *WFS) takeKernelSize(fh *FileHandle) {
	wfs.openMtimeMu.Lock()
	defer wfs.openMtimeMu.Unlock()
	record := wfs.kernelAttrRecordOf(fh.inode)
	if record == nil {
		return
	}
	fh.kernelSizeReply = record.reply
	if record.unknown && !record.failed {
		return
	}
	size := int64(record.size) + 1
	if record.mixed || record.failed {
		size = kernelSizeUnsure
	}
	fh.kernelSizeSince.Store(record.at)
	fh.kernelSize.Store(size)
}

// openMayNotifyKernel reports whether an open handler may send the kernel a
// notify before its reply. Only on Linux, where that was tested: FreeBSD holds
// the file's vnode across an open, and takes it for any inode notify.
func openMayNotifyKernel(goos string) bool {
	return goos == "linux"
}

// kernelTakesLateAttrReply reports whether a kernel that speaks FUSE 7.minor
// may apply, and trust, an attribute reply after a notify when it had asked for
// it before. Linux drops such a reply since 5.8 (5ddd9ced9aef), which did not
// come with a protocol version of its own: 5.2 to 5.9 all speak 7.31.
func kernelTakesLateAttrReply(minor uint32) bool {
	return minor < 32
}

const kernelAttrsMaxSize = 8192

// kernelAttrMargin is added to attrValidSec for the time a reply takes to
// reach the kernel, which counts attrValidSec from there. Too long, it only
// costs a notify for attributes the kernel has stopped trusting by itself.
const kernelAttrMargin = time.Second

// kernelAttr is the size and mtime of an attribute reply for a regular file.
type kernelAttr struct {
	size      uint64
	mtime     uint64
	mtimensec uint32
}

// kernelAttrRecord is what the attribute replies for a node id carried, the
// last of them sent at at. It counts for as long as the kernel may trust one
// of them (kernelAttrTrusted), and as absent after that.
type kernelAttrRecord struct {
	kernelAttr
	// inode is the key in kernelAttrs, for a record reached from the order.
	inode uint64
	at    time.Time
	// reply numbers the last of them (kernelAttrReplies): a notify retires the
	// record it was sent for, and not one a later reply renewed.
	reply uint64
	// mixed: two replies differed. The kernel keeps the one it applies first
	// and drops one it asked for before that, so it may hold either. Also set
	// when a notify found the kernel without the inode (lateAt with
	// lateAttrReplies): a reply on its way creates it, and no later reply
	// tells which of them the kernel keeps.
	mixed bool
	// unknown: this mount changed the file since, or a notify for it is on
	// its way (not with lateAttrReplies). The kernel may hold its attributes
	// all the same, so an open refreshes; a reply starts over.
	unknown bool
	// failed: the last reply did, so the kernel may go by the one before.
	failed bool
	// lateAt is when the last reply was sent that a notify was meant to retire
	// and need not have (lateAttrReplies). While the kernel may trust it, an
	// open sends the notify again, whatever was replied since.
	lateAt time.Time
}

// kernelAttrOf is the size and mtime setAttrByPbEntry reports for a regular
// file.
func kernelAttrOf(entry *filer_pb.Entry) kernelAttr {
	attributes := entry.GetAttributes()
	return kernelAttr{size: filer.FileSize(entry), mtime: uint64(attributes.GetMtime()), mtimensec: uint32(attributes.GetMtimeNs())}
}

// handleKernelAttr is kernelAttrOf the entry a handle serves, read under the
// locks GetAttr reads it under.
func (wfs *WFS) handleKernelAttr(fh *FileHandle) kernelAttr {
	fhActiveLock := wfs.fhLockTable.AcquireLock("handleKernelAttr", fh.fh, util.SharedLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	return fh.kernelAttrLocked()
}

// openKernelAttr is handleKernelAttr for an open. That does not wait for a
// flush of the file that another program has under way: it returns what no
// reply carried then, and the kernel asks when it needs to know.
func (wfs *WFS) openKernelAttr(fh *FileHandle) kernelAttr {
	fhActiveLock, free := wfs.fhLockTable.TryAcquireLock("Open", fh.fh, util.SharedLock)
	if !free {
		return kernelAttr{size: math.MaxUint64}
	}
	defer wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	return fh.kernelAttrLocked()
}

// kernelAttrLocked needs the handle's lock held.
func (fh *FileHandle) kernelAttrLocked() kernelAttr {
	fh.entry.RLock()
	defer fh.entry.RUnlock()
	attr := kernelAttrOf(fh.entry.Entry)
	if size, staged := fh.stagedSizeLocked(); staged {
		attr.size = size
	}
	return attr
}

// kernelAttrClock is the time the records are stamped and aged by.
func (wfs *WFS) kernelAttrClock() time.Time {
	if wfs.kernelAttrNow != nil {
		return wfs.kernelAttrNow()
	}
	return time.Now()
}

func (wfs *WFS) kernelAttrLifetime() time.Duration {
	return time.Duration(wfs.attrValidSec)*time.Second + kernelAttrMargin
}

// kernelAttrTrusted reports whether the kernel may still trust attributes
// sent to it at sentAt.
func (wfs *WFS) kernelAttrTrusted(sentAt, now time.Time) bool {
	return !sentAt.IsZero() && now.Sub(sentAt) <= wfs.kernelAttrLifetime()
}

// noteKernelAttr records the size and mtime of an attribute reply for a
// regular file, and when it was sent.
func (wfs *WFS) noteKernelAttr(inode uint64, out *fuse.Attr) {
	if out.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return
	}
	if fh, found := wfs.fhMap.FindFileHandle(inode); found {
		// Held until the reply is recorded: once the page is gone, the kernel
		// is told to ask again if the record is of the former size.
		fh.formerEnd.mu.Lock()
		defer fh.formerEnd.mu.Unlock()
		out.Size = fh.formerEnd.told(out.Size)
	}
	// After the record is written and unlocked: a handle that is being made takes
	// the size from there, or is found.
	var reply uint64
	defer func() { wfs.noteKernelSize(inode, out.Size, reply) }()
	sent := kernelAttr{size: out.Size, mtime: out.Mtime, mtimensec: out.Mtimensec}
	wfs.openMtimeMu.Lock()
	defer wfs.openMtimeMu.Unlock()
	// The clock is read under the lock: kernelAttrOrder is in the order of the
	// times the records carry.
	now := wfs.kernelAttrClock()
	wfs.kernelAttrReplies++
	reply = wfs.kernelAttrReplies
	if element, found := wfs.kernelAttrs[inode]; found {
		// A reply the kernel stopped trusting, or one before a change through
		// this mount, does not make the record of a differing one mixed.
		record := element.Value.(*kernelAttrRecord)
		mixed := !record.unknown && wfs.kernelAttrTrusted(record.at, now) && (record.mixed || record.kernelAttr != sent)
		*record = kernelAttrRecord{kernelAttr: sent, inode: inode, at: now, reply: reply, mixed: mixed, lateAt: record.lateAt}
		wfs.kernelAttrOrder.MoveToBack(element)
		return
	}
	wfs.makeKernelAttrRoom(now)
	wfs.kernelAttrs[inode] = wfs.kernelAttrOrder.PushBack(&kernelAttrRecord{kernelAttr: sent, inode: inode, at: now, reply: reply})
}

// noteKernelSize has the open handle of a file go by the size of an attribute
// reply, unless it has taken that reply or a later one into account.
func (wfs *WFS) noteKernelSize(inode, size, reply uint64) {
	if fh, found := wfs.fhMap.FindFileHandle(inode); found {
		wfs.openMtimeMu.Lock()
		defer wfs.openMtimeMu.Unlock()
		if fh.kernelSizeReply >= reply {
			return
		}
		fh.kernelSizeReply = reply
		if told := int64(size) + 1; fh.kernelSize.Load() != told {
			fh.kernelSizeSince.Store(time.Now()) // first: who sees the size goes by it
			fh.kernelSize.Store(told)
		}
	}
}

// makeKernelAttrRoom frees a slot of a full kernelAttrs, under openMtimeMu:
// the expired records', else the oldest one's, which the kernel may still
// trust and so is remembered (kernelAttrsEvictedAt).
func (wfs *WFS) makeKernelAttrRoom(now time.Time) {
	if wfs.kernelAttrs == nil {
		wfs.kernelAttrs = make(map[uint64]*list.Element)
	}
	if len(wfs.kernelAttrs) < kernelAttrsMaxSize {
		return
	}
	// What expired is at the front of the order, and each record is dropped
	// once: no pass over the records the kernel still trusts.
	for front := wfs.kernelAttrOrder.Front(); front != nil; front = wfs.kernelAttrOrder.Front() {
		oldest := front.Value.(*kernelAttrRecord)
		trusted := wfs.kernelAttrTrusted(oldest.at, now)
		if trusted && len(wfs.kernelAttrs) < kernelAttrsMaxSize {
			return
		}
		wfs.dropKernelAttr(oldest.inode)
		if trusted {
			wfs.kernelAttrsEvictedAt = now
			return
		}
	}
}

// kernelAttrRecordOf is the record of a node id, nil when it has none, under
// openMtimeMu.
func (wfs *WFS) kernelAttrRecordOf(inode uint64) *kernelAttrRecord {
	if element, found := wfs.kernelAttrs[inode]; found {
		return element.Value.(*kernelAttrRecord)
	}
	return nil
}

// dropKernelAttr removes the record of a node id from kernelAttrs and from
// kernelAttrOrder, under openMtimeMu.
func (wfs *WFS) dropKernelAttr(inode uint64) {
	if element, found := wfs.kernelAttrs[inode]; found {
		wfs.kernelAttrOrder.Remove(element)
		delete(wfs.kernelAttrs, inode)
	}
}

// forgetKernelAttr drops the records of a node id the kernel forgot, and with
// it the attributes and the pages they are about.
func (wfs *WFS) forgetKernelAttr(inode uint64) {
	wfs.openMtimeMu.Lock()
	wfs.dropKernelAttr(inode)
	delete(wfs.openMtimeCache, inode)
	wfs.openMtimeMu.Unlock()
}

// refreshKernelAttr has the kernel ask for inode's attributes again, unless
// every reply it may still trust carried current, the size and mtime the mount
// serves now. Attributes only (offset -1): no page or inode lock is taken.
func (wfs *WFS) refreshKernelAttr(inode uint64, current kernelAttr) {
	server := wfs.fuseServer
	if server == nil {
		return
	}
	now := wfs.kernelAttrClock()
	wfs.openMtimeMu.Lock()
	record := wfs.kernelAttrRecordOf(inode)
	trusted := record != nil && wfs.kernelAttrTrusted(record.at, now)
	// With no reply it trusts the kernel asks by itself, unless the record of
	// one it does trust had to be evicted.
	stale := wfs.kernelAttrTrusted(wfs.kernelAttrsEvictedAt, now)
	covered, coveredAt := uint64(0), time.Time{}
	if trusted {
		// After a change through this mount the kernel drops the replies from
		// before it by itself: such a record is unknown and not late.
		differs := record.mixed || !record.unknown && record.kernelAttr != current
		if differs && wfs.lateAttrReplies {
			record.lateAt = record.at
		}
		// An evicted record may have been of such a reply for this inode too.
		stale = differs || record.unknown || wfs.kernelAttrTrusted(record.lateAt, now) || stale && wfs.lateAttrReplies
		// Kept, as unknown, until the kernel has the notify: an open that
		// comes before that sends one too, where no record would send none.
		// With lateAttrReplies it finds this one's reason in the record, and
		// unknown would tell it that the reply does not count any more. Of
		// the replies that carried something else than current only lateAt
		// counts: one that carries current, during the notify, is no mix.
		if covered, coveredAt = record.reply, record.at; !wfs.lateAttrReplies {
			record.unknown = stale
		} else {
			record.kernelAttr, record.mixed = current, false
		}
	} else {
		wfs.dropKernelAttr(inode)
	}
	wfs.openMtimeMu.Unlock()
	if !stale {
		return
	}
	status := kernelInodeNotify(server, inode, -1, 0)
	if status != fuse.OK && status != fuse.ENOENT && status != fuse.ENOSYS {
		glog.V(4).Infof("invalidate kernel attributes of inode %d: %v", inode, status)
		return // the record stays: the next open tries again
	}
	wfs.openMtimeMu.Lock()
	defer wfs.openMtimeMu.Unlock()
	record = wfs.kernelAttrRecordOf(inode)
	if record == nil {
		return
	}
	if status == fuse.ENOENT {
		// A recorded reply on its way may still create the inode. Mixed, not
		// unknown, which a later reply clears: the kernel may keep this one.
		// With lateAttrReplies that reply is late, and one since is compared
		// with current.
		if !wfs.lateAttrReplies {
			record.mixed = true
		} else if coveredAt.After(record.lateAt) {
			record.lateAt = coveredAt
		}
		record.unknown = false
		return
	}
	// The kernel trusts no reply from before the notify. A reply recorded
	// since may reach it after the notify, so the record it renewed stays.
	if record.reply != covered {
		return
	}
	if !wfs.lateAttrReplies {
		wfs.dropKernelAttr(inode)
		return
	}
	// This kernel may still apply one from before it: the record stays, for a
	// later change to be compared with.
	record.unknown = false
}

func (wfs *WFS) Release(cancel <-chan struct{}, in *fuse.ReleaseIn) {
	// Drop the file description's locks first: close() frees them regardless
	// of how writeback fares, and a flush stuck on an unreachable filer must
	// not pin a dead holder's lock in the table. The kernel only reports a
	// lock_owner for flock holders, so OFD and leftover POSIX locks are
	// drained through the owners recorded for this open's fh value.
	// With -dlm.locks a write lock waits for the file: the kernel writes the pages of
	// a shared mapping after the last Flush, and the next holder is to find them.
	if in.ReleaseFlags&fuse.FUSE_RELEASE_FLOCK_UNLOCK != 0 {
		holder := lockHolder{inode: in.NodeId, owner: in.LockOwner, flock: true}
		wfs.storeLockedFile(&in.InHeader, holder, holder.everyLock(wfs.posixSid))
		wfs.releaseFlockOwner(in.NodeId, in.LockOwner, in.Fh)
	}
	for owner := range wfs.fhLocks.pop(in.Fh) {
		holder := lockHolder{inode: in.NodeId, owner: owner}
		wfs.storeLockedFile(&in.InHeader, holder, holder.everyLock(wfs.posixSid))
		wfs.releasePosixOwner(in.NodeId, owner, in.Fh)
	}
	// Flush is usually sent before Release, but the FUSE protocol does not
	// guarantee it. Route every Release through doFlush so a dirty handle
	// (e.g. a deferred create with no intervening Flush) is not dropped.
	// doFlush itself inspects dirtyMetadata / asyncFlushPending and fast-paths
	// the clean case, so the duplicate call after a normal Flush is cheap.
	if fh := wfs.GetHandle(FileHandleId(in.Fh)); fh != nil {
		allowAsync := in.ReleaseFlags&fuse.FUSE_RELEASE_FLOCK_UNLOCK == 0
		// Release is the last chance to persist the handle, so it must finish
		// even if the triggering syscall was interrupted: non-cancellable context
		// and no commit deadline.
		if status := wfs.doFlush(context.Background(), fh, in.Uid, in.Gid, allowAsync, 0); status != fuse.OK {
			glog.Warningf("release fh %d inode %d: fallback flush failed: %v", in.Fh, in.NodeId, status)
		}
	}
	wfs.ReleaseHandle(FileHandleId(in.Fh))
}

// dropUnstoredCreate takes a file out of the metadata cache whose create no
// filer has stored, when the last close could not store it either. A cached
// directory would go on answering with that entry, and every later open took
// it for the filer's: its flush, a change of an entry the filer does not have,
// was refused, however well the filer was by then. From here on the name is
// free, and an open with O_CREAT creates the file.
func (wfs *WFS) dropUnstoredCreate(fh *FileHandle) {
	fhActiveLock := wfs.fhLockTable.AcquireLock("dropUnstoredCreate", fh.fh, util.SharedLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	if !fh.unpublishedCreate() || fh.isDeleted {
		return
	}
	path := fh.FullPath()
	if wfs.metaCache.DropUnstored(context.Background(), path, fh.inode) {
		glog.V(0).Infof("%s was never stored, no longer listing it", path)
	}
	dir, _ := path.DirAndName()
	if len(fh.markSince(nil).sends) > 0 {
		// The filer may have stored the file, and sends this mount no event of
		// its own create: the listing is read again.
		wfs.metaCache.DropListing(util.FullPath(dir))
	}
	// The kernel's listing can name the file as well. Not waited for, as in
	// invalidateKernelEntrySoon.
	go wfs.invalidateKernelDirListing(util.FullPath(dir))
}

// encryptedOpenFlags decides an open of an S3-encrypted file. Reading needs
// the gateway (-sseS3Read, SSE-S3 only). Any open bypasses the page cache:
// the gateway authorizes each read, including on a reopened inode, and each
// write must reach Write, which refuses it, rather than the page cache, where
// -writebackCache would report it written.
func (wfs *WFS) encryptedOpenFlags(fh *FileHandle, flags uint32) (uint32, fuse.Status) {
	sse := fh.GetEntry().sseType()
	if wfs.option.SSES3CSIWrite {
		if sse != filer_pb.SSEType_NONE && sse != filer_pb.SSEType_SSE_S3 {
			return 0, fuse.ENOTSUP
		}
		return fuse.FOPEN_DIRECT_IO, fuse.OK
	}
	if sse == filer_pb.SSEType_NONE {
		return 0, fuse.OK
	}
	if openFlagsToAccessMask(flags)&fuse.R_OK != 0 && (sse != filer_pb.SSEType_SSE_S3 || wfs.option.SSES3Reader == nil) {
		return 0, fuse.ENOTSUP
	}
	return fuse.FOPEN_DIRECT_IO, fuse.OK
}
