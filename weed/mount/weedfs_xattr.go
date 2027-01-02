//go:build !freebsd

package mount

import (
	"runtime"
	"strings"
	"syscall"
	"unicode/utf8"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	// https://man7.org/linux/man-pages/man7/xattr.7.html#:~:text=The%20VFS%20imposes%20limitations%20that,in%20listxattr(2)).
	MAX_XATTR_NAME_SIZE  = 255
	MAX_XATTR_VALUE_SIZE = 65536
	XATTR_PREFIX         = "xattr-" // same as filer
)

// GetXAttr reads an extended attribute, and should return the
// number of bytes. If the buffer is too small, return ERANGE,
// with the required buffer size.
func (wfs *WFS) GetXAttr(cancel <-chan struct{}, header *fuse.InHeader, attr string, dest []byte) (size uint32, code fuse.Status) {

	if wfs.option.DisableXAttr {
		return 0, fuse.Status(syscall.ENOTSUP)
	}

	//validate attr name
	if len(attr) > MAX_XATTR_NAME_SIZE {
		if runtime.GOOS == "darwin" {
			return 0, fuse.EPERM
		} else {
			return 0, fuse.ERANGE
		}
	}
	if len(attr) == 0 {
		return 0, fuse.EINVAL
	}

	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	_, fh, entry, status := wfs.readNode(ctx, header.NodeId)
	if status != fuse.OK {
		return 0, status
	}
	if entry == nil {
		return 0, fuse.ENOENT
	}
	// An open handle's Extended map is shared with the writers of its
	// entry, so the value is copied out while the entry lock is held.
	unlock, entry := lockExtendedForRead(fh, entry)
	defer unlock()
	if entry.Extended == nil {
		return 0, fuse.ENOATTR
	}
	data, found := entry.Extended[XATTR_PREFIX+attr]
	if !found {
		return 0, fuse.ENOATTR
	}
	if len(dest) < len(data) {
		return uint32(len(data)), fuse.ERANGE
	}
	copy(dest, data)

	return uint32(len(data)), fuse.OK
}

// lockExtendedForRead returns the entry whose Extended map the caller may
// read until it calls unlock. An open handle's entry is changed in place by
// setxattr, removexattr, truncate to zero and the metadata merges, all under
// the LockedEntry lock, and SetEntry can swap the entry since maybeReadEntry
// returned it, so the read takes that lock and the handle's current entry.
// Any other entry is a private copy.
func lockExtendedForRead(fh *FileHandle, entry *filer_pb.Entry) (unlock func(), current *filer_pb.Entry) {
	if fh == nil {
		return func() {}, entry
	}
	fh.entry.RLock()
	return fh.entry.RUnlock, fh.entry.Entry
}

// SetXAttr writes an extended attribute.
// https://man7.org/linux/man-pages/man2/setxattr.2.html
//
//	 By default (i.e., flags is zero), the extended attribute will be
//	created if it does not exist, or the value will be replaced if
//	the attribute already exists.  To modify these semantics, one of
//	the following values can be specified in flags:
//
//	XATTR_CREATE
//	       Perform a pure create, which fails if the named attribute
//	       exists already.
//
//	XATTR_REPLACE
//	       Perform a pure replace operation, which fails if the named
//	       attribute does not already exist.
func (wfs *WFS) SetXAttr(cancel <-chan struct{}, input *fuse.SetXAttrIn, attr string, data []byte) fuse.Status {

	if wfs.option.DisableXAttr {
		return fuse.Status(syscall.ENOTSUP)
	}
	if wfs.madeUpNode(input.NodeId) {
		return fuse.EACCES
	}

	if wfs.IsOverQuotaWithUncommitted() {
		return fuse.Status(syscall.ENOSPC)
	}

	//validate attr name
	if len(attr) > MAX_XATTR_NAME_SIZE {
		if runtime.GOOS == "darwin" {
			return fuse.EPERM
		} else {
			return fuse.ERANGE
		}
	}
	if len(attr) == 0 {
		return fuse.EINVAL
	}
	// Like checkName: no request can carry such a name, so the file it is set
	// on could not be saved any more.
	if !utf8.ValidString(attr) {
		return fuse.Status(syscall.EILSEQ)
	}
	//validate attr value
	if len(data) > MAX_XATTR_VALUE_SIZE {
		if runtime.GOOS == "darwin" {
			return fuse.Status(syscall.E2BIG)
		} else {
			return fuse.ERANGE
		}
	}

	change := func(path util.FullPath, entry *filer_pb.Entry) fuse.Status {
		wfs.keepDirMtime(input.NodeId, entry)
		return applyXAttr(entry, input.Flags, attr, data)
	}
	retain := func(live, acked *filer_pb.Entry) {
		retainXAttr(live, acked, XATTR_PREFIX+attr)
		retainCtime(live, acked)
	}
	isACL, pending := attr == accessACL && runtime.GOOS == "linux", pendingXattr
	if isACL {
		if wfs.noACLs {
			// The kernel has not checked who asks. Programs that get this
			// answer set the permission bits themselves.
			return fuse.Status(syscall.ENOTSUP)
		}
		change = func(path util.FullPath, entry *filer_pb.Entry) fuse.Status {
			return wfs.applyAccessACL(path, input.NodeId, data, entry)
		}
		retain = func(live, acked *filer_pb.Entry) {
			retainSetAttr(aclChmod(input.NodeId), live, acked)
		}
		pending |= fuse.FATTR_MODE
	}

	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	if status := wfs.flushOpenCSIHandle(ctx, input.NodeId); status != fuse.OK {
		return status
	}
	wfs.awaitMove(cancel, input.NodeId)
	defer wfs.lockNode(input.NodeId)()
	path, fh, entry, status := wfs.maybeReadEntry(ctx, input.NodeId)
	if status != fuse.OK {
		return status
	}
	if entry == nil {
		return fuse.ENOENT
	}
	if path != "" {
		var unlock func()
		if path, fh, entry, unlock, status = wfs.lockNodePublication(ctx, input.NodeId, path, fh, entry); status != fuse.OK {
			return status
		}
		defer unlock()
		if entry == nil {
			return fuse.ENOENT
		}
	}
	if snapshot, ok := wfs.attributeEntrySnapshot(fh, entry); ok && path != "" {
		_, code := wfs.saveEntryAttributes(ctx, path, snapshot, 0, func(next *filer_pb.Entry) fuse.Status {
			return change(path, next)
		}, retain)
		if code == fuse.OK && isACL && input.NodeId == 1 {
			wfs.keepRootACL(data)
		}
		return code
	}
	if fh != nil {
		active := wfs.fhLockTable.AcquireLock("xattr", fh.fh, util.ExclusiveLock)
		defer wfs.fhLockTable.ReleaseLock(fh.fh, active)
		if wfs.shuttingDown.Load() {
			return fuse.EIO
		}
		fh.entryLock.Lock()
		defer fh.entryLock.Unlock()
		// Readers take only the LockedEntry lock. Re-read the entry under
		// it in case SetEntry swapped the pointer since maybeReadEntry.
		fh.entry.Lock()
		defer fh.entry.Unlock()
		entry = fh.entry.Entry
	}

	if code := change(path, entry); code != fuse.OK {
		return code
	}

	if fh != nil {
		if isACL {
			fh.markBase(func(m *baseMark) { m.aclSet = true })
		}
		fh.pendingAttrs |= pending
		fh.attrChanges++
		fh.dirtyMetadata.Store(true)
		return fuse.OK
	}
	// A directory removed while open: an entry with a name and no handle was
	// saved above. The remembered entry is all there is to update.
	wfs.updateRemovedDir(input.NodeId, entry)
	return fuse.OK

}

// ListXAttr lists extended attributes as '\0' delimited byte
// slice, and return the number of bytes. If the buffer is too
// small, return ERANGE, with the required buffer size.
func (wfs *WFS) ListXAttr(cancel <-chan struct{}, header *fuse.InHeader, dest []byte) (n uint32, code fuse.Status) {

	if wfs.option.DisableXAttr {
		return 0, fuse.Status(syscall.ENOTSUP)
	}

	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	_, fh, entry, status := wfs.readNode(ctx, header.NodeId)
	if status != fuse.OK {
		return 0, status
	}
	if entry == nil {
		return 0, fuse.ENOENT
	}
	var data []byte
	func() {
		unlock, live := lockExtendedForRead(fh, entry)
		defer unlock()
		for k := range live.Extended {
			if strings.HasPrefix(k, XATTR_PREFIX) {
				data = append(data, k[len(XATTR_PREFIX):]...)
				data = append(data, 0)
			}
		}
	}()
	if len(dest) < len(data) {
		return uint32(len(data)), fuse.ERANGE
	}

	copy(dest, data)

	return uint32(len(data)), fuse.OK
}

// RemoveXAttr removes an extended attribute.
func (wfs *WFS) RemoveXAttr(cancel <-chan struct{}, header *fuse.InHeader, attr string) (code fuse.Status) {

	if wfs.option.DisableXAttr {
		return fuse.Status(syscall.ENOTSUP)
	}
	if wfs.madeUpNode(header.NodeId) {
		return fuse.EACCES
	}

	if len(attr) == 0 {
		return fuse.EINVAL
	}
	if attr == accessACL || attr == defaultACL {
		// A file system with ACLs takes the removal of one that is not there,
		// and one that names nobody was not kept.
		defer func() {
			if code == fuse.ENOATTR {
				code = fuse.OK
			}
			if code == fuse.OK && attr == accessACL && header.NodeId == 1 {
				wfs.rootACL.Store(nil)
			}
		}()
	}
	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	if status := wfs.flushOpenCSIHandle(ctx, header.NodeId); status != fuse.OK {
		return status
	}
	wfs.awaitMove(cancel, header.NodeId)
	defer wfs.lockNode(header.NodeId)()
	path, fh, entry, status := wfs.maybeReadEntry(ctx, header.NodeId)
	if status != fuse.OK {
		return status
	}
	if entry == nil {
		return fuse.OK
	}
	if path != "" {
		var unlock func()
		if path, fh, entry, unlock, status = wfs.lockNodePublication(ctx, header.NodeId, path, fh, entry); status != fuse.OK {
			return status
		}
		defer unlock()
		if entry == nil {
			return fuse.OK
		}
	}
	if snapshot, ok := wfs.attributeEntrySnapshot(fh, entry); ok && path != "" {
		_, code := wfs.saveEntryAttributes(ctx, path, snapshot, 0, func(next *filer_pb.Entry) fuse.Status {
			wfs.keepDirMtime(header.NodeId, next)
			return removeXAttr(next, attr)
		}, func(live, acked *filer_pb.Entry) {
			delete(live.Extended, XATTR_PREFIX+attr)
			retainCtime(live, acked)
		})
		return code
	}
	if fh != nil {
		active := wfs.fhLockTable.AcquireLock("xattr", fh.fh, util.ExclusiveLock)
		defer wfs.fhLockTable.ReleaseLock(fh.fh, active)
		if wfs.shuttingDown.Load() {
			return fuse.EIO
		}
		fh.entryLock.Lock()
		defer fh.entryLock.Unlock()
		// Readers take only the LockedEntry lock. Re-read the entry under
		// it in case SetEntry swapped the pointer since maybeReadEntry.
		fh.entry.Lock()
		defer fh.entry.Unlock()
		entry = fh.entry.Entry
	}

	wfs.keepDirMtime(header.NodeId, entry)
	if code := removeXAttr(entry, attr); code != fuse.OK {
		return code
	}

	if fh != nil {
		if attr == accessACL {
			fh.markBase(func(m *baseMark) { m.aclRemoved = true })
		}
		fh.pendingAttrs |= pendingXattr
		fh.attrChanges++
		fh.dirtyMetadata.Store(true)
		return fuse.OK
	}
	// A directory removed while open: an entry with a name and no handle was
	// saved above. The remembered entry is all there is to update.
	wfs.updateRemovedDir(header.NodeId, entry)
	return fuse.OK
}

func removeXAttr(entry *filer_pb.Entry, attr string) fuse.Status {
	if _, found := entry.Extended[XATTR_PREFIX+attr]; !found {
		return fuse.ENOATTR
	}
	delete(entry.Extended, XATTR_PREFIX+attr)
	stampCtime(entry)
	return fuse.OK
}

func applyXAttr(entry *filer_pb.Entry, flags uint32, attr string, data []byte) fuse.Status {
	if entry.Extended == nil {
		entry.Extended = make(map[string][]byte)
	}
	_, exists := entry.Extended[XATTR_PREFIX+attr]
	switch flags {
	case xattr_CREATE:
		if exists {
			return fuse.Status(syscall.EEXIST)
		}
	case xattr_REPLACE:
		if !exists {
			return fuse.ENODATA
		}
	}

	// data aliases the FUSE request's pooled input buffer, which is
	// recycled once this handler returns. Copy before storing so a
	// later request reusing the buffer cannot corrupt the value.
	entry.Extended[XATTR_PREFIX+attr] = append([]byte(nil), data...)
	stampCtime(entry)

	return fuse.OK
}
