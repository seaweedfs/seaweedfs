package mount

import (
	"bytes"
	"context"
	"errors"
	"syscall"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// A clean open handle must not become a dirty whole-entry write merely from
// chmod or setxattr. Pending content writes and deferred creates still use the
// handle's existing flush path, which owns their unsaved data.
func (wfs *WFS) attributeEntrySnapshot(fh *FileHandle, entry *filer_pb.Entry) (*filer_pb.Entry, bool) {
	if fh == nil {
		return entry, true
	}
	// Match Read: the handle's active lock precedes entryLock.
	lock := wfs.fhLockTable.AcquireLock("attributeEntrySnapshot", fh.fh, util.SharedLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	fh.entryLock.Lock()
	defer fh.entryLock.Unlock()
	if fh.dirtyMetadata.Load() {
		return nil, false
	}
	fh.entry.RLock()
	defer fh.entry.RUnlock()
	return proto.Clone(fh.entry.Entry).(*filer_pb.Entry), true
}

// maxAttributeUpdates bounds how often an attribute change is sent while other
// clients keep changing the file. A client that syncs the file after each write
// can get in first several times in a row.
const maxAttributeUpdates = 30

// saveEntryAttributes retries only an entry comparison miss, always replaying
// the syscall's attribute change on the new entry. In particular, the cached
// chunks, size, inline content and unrelated attributes never win a conflict.
func (wfs *WFS) saveEntryAttributes(ctx context.Context, path util.FullPath, base *filer_pb.Entry, idFields uint32, change func(*filer_pb.Entry) fuse.Status, retain func(live, acked *filer_pb.Entry)) (*filer_pb.Entry, fuse.Status) {
	// Like the other metadata mutations, ignore a FUSE interrupt: the owner
	// may already have applied the update the caller would be told failed.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), metadataFlushTimeout)
	defer cancel()
	defer wfs.lookupAnswers.change(path)()
	dir, name := path.DirAndName()
	base.Name = name // an open file's entry may have another of its names
	inode, linkId := base.GetAttributes().GetInode(), base.HardLinkId
	node, _ := wfs.inodeToPath.GetInode(path)
	localUid, localGid := base.GetAttributes().GetUid(), base.GetAttributes().GetGid()
	// The snapshot has local ids only. Where the id mapping is not one-to-one
	// the filer ids derived from them can miss; the re-read supplies the real ones.
	filerUid, filerGid := wfs.option.UidGidMapper.LocalToFiler(localUid, localGid)
	// After a send whose answer was lost, the file that left the path may
	// hold the change.
	mayStore := false
	leftPath := func(code fuse.Status) fuse.Status {
		if mayStore {
			return fuse.EIO
		}
		return code
	}
	for attempt := 0; attempt < maxAttributeUpdates; attempt++ {
		if attempt > 0 {
			// Bypass the mount cache: it supplied the snapshot just refused.
			entry, _, err := wfs.lookupOwnerEntry(ctx, path)
			if errors.Is(err, filer_pb.ErrNotFound) {
				return nil, leftPath(fuse.ENOENT)
			}
			if err != nil {
				return nil, grpcErrorToFuseStatus(err)
			}
			base = entry
			filerUid, filerGid = base.GetAttributes().GetUid(), base.GetAttributes().GetGid()
			wfs.mapPbIdFromFilerToLocal(base)
			// A file without an inode number is told by its link id, if it has
			// one. A peer's event that moved another file onto the path gave the
			// path another node.
			now, _ := wfs.inodeToPath.GetInode(path)
			if inode != 0 && base.GetAttributes().GetInode() != inode || len(linkId) > 0 && !bytes.Equal(base.HardLinkId, linkId) || node != 0 && now != node {
				return nil, leftPath(fuse.Status(syscall.ESTALE))
			}
		}
		next := proto.Clone(base).(*filer_pb.Entry)
		if code := change(next); code != fuse.OK {
			return nil, code
		}
		// Whole-entry clones are as large as the chunk list; switch ids in place.
		// Only fields absent from the syscall keep the filer's raw ids.
		// Equal local values still express an explicit chown/chgrp intent.
		toFiler := func(uid, gid uint32) (uint32, uint32) {
			mappedUid, mappedGid := wfs.option.UidGidMapper.LocalToFiler(uid, gid)
			if idFields&fuse.FATTR_UID == 0 {
				mappedUid = filerUid
			}
			if idFields&fuse.FATTR_GID == 0 {
				mappedGid = filerGid
			}
			return mappedUid, mappedGid
		}
		restoreBase := mapIdsToFiler(base, func(_, _ uint32) (uint32, uint32) { return filerUid, filerGid })
		restoreNext := mapIdsToFiler(next, toFiler)
		req := &filer_pb.UpdateEntryRequest{Directory: dir, Entry: next, Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: base}}}, Signatures: []int32{wfs.signature}}
		var resp *filer_pb.UpdateEntryResponse
		// A comparison miss must stay distinguishable from an I/O failure. The
		// unary RPC carries it as FailedPrecondition in the status itself; over
		// the stream the code would have to be recovered from the error text.
		err := wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
			var err error
			resp, err = client.UpdateEntry(ctx, req)
			// A refusal or a missing entry stored nothing.
			if code := status.Code(err); err != nil && code != codes.FailedPrecondition && code != codes.NotFound {
				mayStore = true
			}
			return err
		})
		restoreBase()
		if status.Code(err) == codes.FailedPrecondition {
			continue
		}
		if status.Code(err) == codes.NotFound {
			return nil, leftPath(fuse.ENOENT)
		}
		if err != nil {
			return nil, grpcErrorToFuseStatus(err)
		}
		wfs.applySavedEntry(path, node, next, resp)
		restoreNext()
		committed := next.CommitTsNs
		if stored := resp.GetMetadataEvent().GetEventNotification().GetNewEntry(); stored != nil {
			committed = stored.CommitTsNs
		}
		wfs.retainAcknowledgedAttributes(node, next, committed, retain)
		return next, fuse.OK
	}
	return nil, fuse.Status(syscall.EAGAIN)
}

// mapIdsToFiler maps entry's uid/gid to the filer's and returns a func that
// puts the local ids back exactly; mapping back can differ when the ids collide.
func mapIdsToFiler(entry *filer_pb.Entry, toFiler func(uid, gid uint32) (uint32, uint32)) (restore func()) {
	attr := entry.GetAttributes()
	if attr == nil {
		return func() {}
	}
	uid, gid := attr.Uid, attr.Gid
	attr.Uid, attr.Gid = toFiler(uid, gid)
	return func() { attr.Uid, attr.Gid = uid, gid }
}

// A background WRITE may dirty the handle while the attribute RPC is in
// flight. installAckedEntry intentionally leaves its content alone. Retain
// only the acknowledged attribute delta there, so the next content flush
// cannot undo a successful syscall. Do not recheck CREATE/REPLACE or WORM:
// those preconditions were already validated by the acknowledged mutation.
// inode is the node the change was made for: a peer's rename may have given its
// path to another open file meanwhile.
// committed is the revision the filer stored, which acked does not carry.
func (wfs *WFS) retainAcknowledgedAttributes(inode uint64, acked *filer_pb.Entry, committed int64, retain func(live, acked *filer_pb.Entry)) {
	fh, found := wfs.fhMap.FindFileHandle(inode)
	if !found {
		return
	}
	// Match Read: the handle's active lock precedes entryLock.
	lock := wfs.fhLockTable.AcquireLock("retainAcknowledgedAttributes", fh.fh, util.ExclusiveLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	fh.entryLock.Lock()
	defer fh.entryLock.Unlock()
	if (!fh.dirtyMetadata.Load() && fh.sseStage == nil) || fh.isDeleted {
		return
	}
	fh.entry.Lock()
	defer fh.entry.Unlock()
	live := fh.entry.Entry
	if acked.GetAttributes().GetInode() != 0 && live.GetAttributes().GetInode() != acked.GetAttributes().GetInode() {
		return
	}
	stage := fh.sseStage
	// A write staged on the acknowledged revision or a later one followed
	// the commit, so its times win.
	writeFollowed := stage != nil && committed != 0 && stage.writeRevision >= committed
	if stage != nil && committed != 0 && stage.base.CommitTsNs > committed {
		// A newer metadata event already supplied its mtime. Only
		// retain a local timestamp if that revision still carries it.
		if newer := stage.base.GetAttributes(); !writeFollowed && newer.GetMtime() == acked.GetAttributes().GetMtime() && newer.GetMtimeNs() == acked.GetAttributes().GetMtimeNs() {
			probe := &filer_pb.Entry{Attributes: proto.Clone(live.Attributes).(*filer_pb.FuseAttributes)}
			retain(probe, acked)
			live.Attributes.Mtime, live.Attributes.MtimeNs = probe.Attributes.Mtime, probe.Attributes.MtimeNs
			stage.keepAcknowledgedMtime(live, acked)
		}
		return
	}
	a := live.GetAttributes()
	mtime, mtimeNs, ctime, ctimeNs := a.GetMtime(), a.GetMtimeNs(), a.GetCtime(), a.GetCtimeNs()
	retain(live, acked)
	if writeFollowed {
		a = live.Attributes
		a.Mtime, a.MtimeNs, a.Ctime, a.CtimeNs = mtime, mtimeNs, ctime, ctimeNs
	}
	if stage != nil && sameEntryContent(acked, stage.base) && sameContentFile(acked, stage.base) && committed > stage.base.CommitTsNs {
		stage.base = proto.Clone(acked).(*filer_pb.Entry)
		stage.base.CommitTsNs = committed
	}
	fh.sseStage.keepAcknowledgedMtime(live, acked)
}

// A path lock covers the owner RPC through local installation/retention, and
// whole-entry metadata publication. WRITE and chunk upload remain independent.
// Keying by path also covers a handle opened while the RPC is in flight.
func (wfs *WFS) metadataPublicationTable() *util.LockTable[util.FullPath] {
	wfs.metadataPublicationOnce.Do(func() { wfs.metadataPublicationLocks = util.NewLockTable[util.FullPath]() })
	return wfs.metadataPublicationLocks
}
func (wfs *WFS) lockMetadataPublication(path util.FullPath) func() {
	table := wfs.metadataPublicationTable()
	lock := table.AcquireLock("metadata publication", path, util.ExclusiveLock)
	return func() { table.ReleaseLock(path, lock) }
}

// lockNodePublication takes the publication lock of the node's entry, which
// maybeReadEntry found at path. A rename holds the locks of both its names
// until it has moved the node here, so an attribute change that waited for
// one finds the node under its new name, or under none when the rename
// replaced it: it reads the node again and locks the name it has now instead
// of writing the old one. A node renamed again each of four times it waited
// gets EAGAIN rather than a write to a name it no longer has.
func (wfs *WFS) lockNodePublication(ctx context.Context, nodeId uint64, path util.FullPath, fh *FileHandle, entry *filer_pb.Entry) (util.FullPath, *FileHandle, *filer_pb.Entry, func(), fuse.Status) {
	for attempt := 0; ; attempt++ {
		unlock := wfs.lockMetadataPublication(path)
		if now, st := wfs.inodeToPath.GetPath(nodeId); st == fuse.OK && now == path {
			return path, fh, entry, unlock, fuse.OK
		}
		unlock()
		if attempt == 3 {
			return path, fh, entry, func() {}, fuse.Status(syscall.EAGAIN)
		}
		var st fuse.Status
		if path, fh, entry, st = wfs.maybeReadEntry(ctx, nodeId); st != fuse.OK || entry == nil || path == "" {
			return path, fh, entry, func() {}, st
		}
	}
}
