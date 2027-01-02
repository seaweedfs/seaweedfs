package mount

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"sort"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// An O_APPEND handle's flush publishes its new bytes through the filer's
// AppendToEntry: the filer places them at the entry's end as it is then, under
// its cluster and path locks, so two mounts appending to one file each land
// their record whole and once, where the entry-equal commit of an ordinary
// flush refused the second (EIO, its record lost) or, with the merge option,
// placed it at the offset its kernel chose, over the other's.
//
// A record is what one flush (a close or an fsync) publishes, not one write.
//
// Only the flag makes an append (the write's own flags, else the open's): a
// sequential writer without it keeps the ordinary flush. The handle falls
// back to that flush as well when it is not a pure append over the entry the
// filer acknowledged (a rewrite, a truncate, a manifest), under the writeback
// cache, under a -dlm handle lock (AppendToEntry takes a lock of the same
// name), for an unpublished create (one that is refused goes on as an append,
// see joinCreatedFile), inline content, a hard link or an encrypted object, and
// with a filer that has no AppendToEntry or does not advertise the append
// conditions.
//
// The append names the file it extends (must_exist, and the inode the handle
// read): a file deleted, or deleted and created again, while open for append
// is not written to; the flush is EIO and the handle keeps its bytes. The
// inode is not a full identity: earlier filers gave a file created without one,
// as earlier mounts gave theirs, hash(path) + 37 x the creation second
// (util.FullPath.AsInode), so a file created again that way at the name within
// the same second as the first gets the same inode and takes the record.
//
// The bytes that others have stored as well, where the program has these, are the
// exception: see appendUnlessThere.
//
// The condition this rests on: one filer. AppendToEntry's own store write is
// not conditional, so across filers a lapse of its cluster lock still goes
// unnoticed.

// appendOutcomeError fails a flush whose append went out: the filer answered
// with an error or the reply did not come back, or the entry could not be read
// after it. It reaches the application as EIO whatever it wraps (an
// Unavailable maps to EAGAIN elsewhere, and a writer that retries on EAGAIN
// would take the next, empty, flush for its record's). The record may or may
// not be in the file, and it is not sent again (AppendToEntry has no request
// id: only a filer that checks resend_chunks places it once, see
// append_resend.go, and it was refused or not checked): the handle gives
// its appended bytes up and takes the stored entry. A reader that must tell a
// record placed twice by a writer's own retry dedupes by the record's own id.
// No chunk is freed here: a placed record's chunks freed would read as an
// error for everyone.
type appendOutcomeError struct{ err error }

func (e *appendOutcomeError) Error() string {
	return "append through the filer, outcome unknown: " + e.err.Error()
}
func (e *appendOutcomeError) Unwrap() error { return e.err }

func isAppendOutcomeError(err error) bool {
	var a *appendOutcomeError
	return errors.As(err, &a)
}

// appendRefusedError fails a flush whose append the filer refused before
// storing anything: the file was deleted, or deleted and created again, since
// the handle read it. The record is not in the file and the handle keeps its
// bytes; every later flush is refused the same way. It reaches the
// application as EIO and is not retried, unless it is that no filer answered
// (errAppendUnanswered).
type appendRefusedError struct{ err error }

func (e *appendRefusedError) Error() string {
	return "append through the filer refused, nothing placed: " + e.err.Error()
}
func (e *appendRefusedError) Unwrap() error { return e.err }

func isAppendRefusedError(err error) bool {
	var a *appendRefusedError
	return errors.As(err, &a)
}

// appendedChunks are the chunks an append-only handle's entry holds past its
// base, laid end to end from 0 in the order they were written: the bytes to
// append. empty is true when entry holds base and nothing more; err says why
// the chunks cannot be an append.
//
// A chunk of entry that is not in base can only be the handle's own: a peer's
// event changes the entry and the base together, under the handle's lock
// (invalidateOpenFileHandle), so a peer's chunk is in both. Their offsets are
// the kernel's, written at the end it knew at the time; a peer's event moves
// the base past that end (the kernel keeps the size it cached), so an offset
// says nothing about the file and carries one fact, the order of the writes.
// That order holds while the kernel's end only grew: own chunks that overlap,
// or whose offsets and write times disagree, say it went back (a peer's
// truncate), and are refused.
func appendedChunks(base, entry *filer_pb.Entry) (tail []*filer_pb.FileChunk, empty bool, err error) {
	inBase := make(map[string]bool, len(base.GetChunks()))
	for _, c := range base.GetChunks() {
		inBase[contentFileIdKey(c)] = true
	}
	held := 0
	end := int64(0)
	var added []*filer_pb.FileChunk
	for _, c := range entry.GetChunks() {
		end = max(end, c.Offset+int64(c.Size))
		if inBase[contentFileIdKey(c)] {
			held++
			continue
		}
		if c.GetIsChunkManifest() {
			return nil, false, errors.New("a manifest chunk among the handle's own")
		}
		if c.Size == 0 {
			return nil, false, errors.New("an empty chunk among the handle's own")
		}
		added = append(added, c)
	}
	if held != len(base.GetChunks()) {
		return nil, false, errors.New("a chunk of the base left the handle's entry")
	}
	if len(added) == 0 {
		return nil, true, nil
	}
	if entry.GetAttributes().GetFileSize() != uint64(end) {
		return nil, false, fmt.Errorf("the handle's size %d is not its chunks' end %d", entry.GetAttributes().GetFileSize(), end)
	}
	sort.SliceStable(added, func(i, j int) bool { return added[i].Offset < added[j].Offset })
	at := int64(0)
	for i, c := range added {
		if i > 0 {
			prev := added[i-1]
			if c.Offset < prev.Offset+int64(prev.Size) {
				return nil, false, fmt.Errorf("the handle's own chunks at %d and %d overlap", prev.Offset, c.Offset)
			}
			if c.ModifiedTsNs < prev.ModifiedTsNs {
				return nil, false, fmt.Errorf("the handle's chunk at %d was written before the one at %d", c.Offset, prev.Offset)
			}
		}
		r := proto.Clone(c).(*filer_pb.FileChunk)
		r.Offset = at
		at += int64(c.Size)
		tail = append(tail, r)
	}
	return tail, false, nil
}

// appendFlushBase is the acknowledged entry fh's flush appends to, when the
// flush is an append through the filer. The caller holds the handle's lock.
func (wfs *WFS) appendFlushBase(fh *FileHandle) (*filer_pb.Entry, bool) {
	base := fh.baseEntry.Load()
	return base, wfs.appendsTo(fh, base)
}

// appendsTo reports whether what fh has not published yet can go out as an append
// through the filer to base: its own base, or the file that joinCreatedFile found.
func (wfs *WFS) appendsTo(fh *FileHandle, base *filer_pb.Entry) bool {
	if wfs.option.WritebackCache || fh.dlmLock.Load() != nil || fh.nonAppendWrite || !wfs.fhMap.hasAppendOpen(fh) {
		return false
	}
	// The filer appends to chunks only: not to inline content nor to a file
	// whose content is only in remote storage.
	if base == nil || len(base.GetContent()) > 0 || base.IsInRemoteOnly() || len(base.GetHardLinkId()) > 0 {
		return false
	}
	// A base sized past its chunks holds bytes the handle published the size
	// of but not yet the chunk: the filer would append after that size and
	// leave them a hole. The ordinary flush stores them where they were written.
	if base.GetAttributes().GetFileSize() > filer.TotalSize(base.GetChunks()) {
		return false
	}
	if fh.GetEntry().sseType() != filer_pb.SSEType_NONE {
		return false
	}
	// A truncate or a rewrite over the base is not a record: it publishes
	// through the ordinary flush, as before. Once that flush is acknowledged
	// the handle has a new base with nothing marked, and appends again (a
	// logger whose file was truncated in place keeps the append path).
	m := fh.markSince(fh.baseEntry.Load())
	return m.truncatedTo < 0 && !m.grew && !m.rewrote
}

// unpublishedBelow reports whether a chunk of entry that base does not list, nor stored
// at the same offset, starts before the end of stored, the file it is to be appended to. The kernel put it at
// the end that it knew, before another client's records or that client's file
// (joinCreatedFile). Published as the handle has it, it would replace them.
func unpublishedBelow(entry, base, stored *filer_pb.Entry) bool {
	inBase := filer_pb.ListedFileIds(base.GetChunks())
	inStored := make(map[string]int64, len(stored.GetChunks()))
	for _, c := range stored.GetChunks() {
		inStored[filer_pb.FileIdOf(c)] = c.Offset
	}
	end := filer.FileSize(stored)
	for _, c := range entry.GetChunks() {
		id := filer_pb.FileIdOf(c)
		_, acked := inBase[id]
		at, placed := inStored[id]
		if !acked && !(placed && at == c.Offset) && uint64(c.Offset) < end {
			return true
		}
	}
	return false
}

// joinCreatedFile has fh, a create that was refused over a file which another
// client has made at the name since the open, go on as an open of that file, and
// appends what was written to it. handled is false where the refusal stands.
//
// Programs on several machines that open one new log with O_CREAT|O_APPEND all
// find none, and the first to flush creates it. The others would have opened it:
// their records go after what it has by now, and it keeps its attributes, but for
// those that a program has set through the handle (pendingAttrs).
//
// Any other create counts on the file being its own and stays refused, as with O_EXCL.
// So does one whose opens, chmod, chown or utimes would have failed on that file, and one with
// a send whose answer was lost: what is there may be that send, with another client's
// change since. The caller holds the handle's and the publication's locks.
func (wfs *WFS) joinCreatedFile(ctx context.Context, fh *FileHandle, dir, name string, commit *commitBudget, publication *contentPublication, refusal error) (handled bool, err error) {
	if !fh.unpublishedCreate() || fh.createFlags&syscall.O_EXCL != 0 || fh.nameTaken || fh.truncatedBy != nil || len(fh.markSince(nil).sends) > 0 {
		return false, nil
	}
	path := util.NewFullPath(dir, name)
	var stored *filer_pb.Entry
	var version entryVersion
	lookupCtx, end := commit.begin(ctx)
	// On a filer without the conditions, the handle's later flushes would store its
	// records at the offsets that the kernel gives them, over the other client's.
	if has, capErr := wfs.filerHasCapability(lookupCtx, filer_pb.CapabilityAppendConditions); capErr == nil && has {
		stored, version, err = wfs.lookupOwnerEntry(lookupCtx, path)
	}
	end()
	if errors.Is(err, filer_pb.ErrNotFound) {
		// The other file is gone again: the next attempt creates this one.
		publication.refused = false
		return true, &flushAgainError{refused: refusal}
	}
	var own *filer_pb.Entry
	fh.UpdateEntry(func(e *filer_pb.Entry) { own = proto.Clone(e).(*filer_pb.Entry) })
	opener := fuse.Owner{Uid: own.Attributes.Uid, Gid: fh.createGid}
	if stored == nil || !wfs.mayTruncate(opener, stored) || stored.WormEnforcedAtTsNs != 0 ||
		stored.SSEType() != filer_pb.SSEType_NONE || !wfs.appendsTo(fh, stored) {
		return false, nil
	}
	// Whom an access ACL admits is not looked at below: neither file may have been given one.
	if stored.Extended[accessACLKey] != nil || fh.markSince(nil).aclSet {
		return false, nil
	}
	filer_pb.AfterEntryDeserialization(stored.Chunks)
	wfs.mapPbIdFromFilerToLocal(stored)
	const owners = fuse.FATTR_MODE | fuse.FATTR_UID | fuse.FATTR_GID
	pending, mark := fh.pendingAttrs, baseMark{chmod: fh.markSince(nil).chmod}
	if pending&(owners|pendingMtimeSet) != 0 && opener.Uid != 0 && opener.Uid != stored.Attributes.Uid {
		return false, nil
	}
	is, made := stored.Attributes, own.Attributes
	if fh.createFlags&o_ACCMODE != syscall.O_WRONLY && !hasAccess(opener.Uid, opener.Gid, is.Uid, is.Gid, is.FileMode, fuse.R_OK) {
		return false, nil
	}
	// The owner and the mode of the file made here admitted the other opens: that
	// file must admit them all as well. An open that comes after the look for them
	// waits until it is settled which file the handle has (AcquireHandle).
	// With default_permissions the kernel admits opens, by an owner and a mode that it may
	// have read before or during this: those of both files must be the same.
	if wfs.option.DefaultPermissions && (is.Uid != made.Uid || is.Gid != made.Gid || (is.FileMode^made.FileMode)&0o777 != 0) {
		return false, nil
	}
	fh.joining.Add(1)
	defer fh.joining.Add(1)
	if wfs.fhMap.hasOtherOpen(fh) && (pending&owners != 0 || is.Uid != made.Uid || is.Gid != made.Gid || made.FileMode&^is.FileMode&0o777 != 0) {
		return false, nil
	}
	glog.V(1).Infof("content flush %s: another client has made this file since the open, appending to it", path)

	if filer.FileSize(own) == 0 {
		// Nothing was written: there is only an open file to go on with.
		fh.ResetDirtyPages()
		wfs.dropKernelFileCache(fh.inode)
		wfs.adoptAppendedEntry(fh, path, stored, version)
		if pending == 0 {
			return true, nil
		}
		reapplyPendingAttrs(fh, &filer_pb.Entry{}, own, pending, mark)
		return true, &flushAgainError{refused: refusal}
	}

	if err := uploadWritten(ctx, fh, commit, publication); err != nil {
		return true, err
	}
	fh.UpdateEntry(func(e *filer_pb.Entry) { own = proto.Clone(e).(*filer_pb.Entry) })
	since, elsewhere := fh.sinceBase.Load(), fh.stream.elsewhere
	// The handle may keep them, and its periodic flush publishes its entry as it is: they
	// are not to lie over what the other client has stored.
	behind := filer.FileSize(stored)
	joined := proto.Clone(stored).(*filer_pb.Entry)
	joined.Chunks = append(joined.Chunks, chunksFrom(own.Chunks, int64(behind))...)
	joined.Attributes.FileSize = behind + filer.FileSize(own)
	fh.stream.elsewhere = elsewhere || behind > 0
	fh.rebaseEntry(joined, own)
	fh.setAuthoritativeBase(stored)
	fh.advanceEntryVersion(version.tsNs, version.signature)
	if pending != 0 {
		reapplyPendingAttrs(fh, &filer_pb.Entry{}, own, pending, mark)
	}
	handled, err = wfs.flushAppendToFiler(ctx, fh, dir, name, commit, publication)
	if publication.overlaid {
		// The file has them already, and the handle goes on from it.
		publication.refused = false
		return true, &flushAgainError{refused: refusal}
	}
	if fh.baseEntry.Load() == stored && !fh.appendUnsettled && fh.appendKept == nil {
		// The filer has none of the records. The handle is a create again, and the next
		// flush begins anew: with that file as its base, one that is no append would
		// store them where the kernel put them, over the other client's.
		fh.rebaseEntry(own, joined)
		fh.stream.elsewhere = elsewhere
		fh.setAuthoritativeBase(nil)
		fh.sinceBase.Store(since)
		return handled, err
	}
	if handled {
		return true, err
	}
	return true, &flushAgainError{refused: refusal} // the records are stored, the attributes are not
}

// flushAppendToFiler publishes fh's appended bytes through AppendToEntry and
// adopts the entry the filer then holds. handled is false when the flush is
// not an append through the filer, and the caller flushes as before, or
// publishes what publication.overlaid says. The caller holds the handle's and
// the publication's locks.
func (wfs *WFS) flushAppendToFiler(ctx context.Context, fh *FileHandle, dir, name string, commit *commitBudget, publication *contentPublication) (handled bool, err error) {
	path := util.NewFullPath(dir, name)
	raced := publication.overlaid && publication.refused
	if publication.overlaid = false; raced {
		publication.refused = false // over what others have stored since
	}
	if fh.appendUnsettled {
		return wfs.settleAppend(ctx, fh, path, commit)
	}
	base, ok := wfs.appendFlushBase(fh)
	if !ok {
		return false, nil
	}
	opened := fh.openedToWrite.Load()
	capCtx, end := commit.begin(ctx)
	hasConditions, capErr := wfs.filerHasCapability(capCtx, filer_pb.CapabilityAppendConditions)
	end()
	if status.Code(capErr) == codes.Unimplemented {
		// A filer without the call has no capabilities to advertise.
		hasConditions, capErr = false, nil
	}
	if capErr != nil {
		// Whether the filer checks the conditions is not known: neither path
		// is safe, so the flush fails with the handle keeping its bytes.
		return true, &appendRefusedError{err: fmt.Errorf("%w about the filer's capabilities: %w", errAppendUnanswered, capErr)}
	}
	if !hasConditions {
		// A filer that does not check must_exist would create a deleted file
		// again: flush as before.
		return false, nil
	}
	// From here the handle is on the append path, and no exit takes the
	// ordinary flush: it stores the handle's chunks at the kernel's offsets,
	// over another mount's records, with fsync ok. A flush that cannot append
	// fails, the handle keeping its bytes.
	if err := uploadWritten(ctx, fh, commit, publication); err != nil {
		return true, err
	}
	var entry *filer_pb.Entry
	fh.UpdateEntry(func(e *filer_pb.Entry) { entry = proto.Clone(e).(*filer_pb.Entry) })
	pending, mark := fh.pendingAttrs, fh.markSince(base)
	tail, empty, err := appendedChunks(base, entry)
	if empty && !raced {
		// Nothing past the base: no bytes to place, only attributes, which
		// the ordinary flush publishes against the base.
		publication.overlaid = len(fh.unusedChunks) > 0
		return false, nil
	}
	if err != nil {
		glog.Errorf("append %s fh %d cannot be placed: %v", path, fh.fh, err)
		return true, &appendRefusedError{err: err}
	}
	// The append names the file it extends: it must exist, and with the inode
	// the handle read (a delete and create at the name gets a new one). An
	// entry without an inode is checked for existence only.
	request := &filer_pb.AppendToEntryRequest{Directory: dir, EntryName: name, Chunks: tail,
		MustExist: true, ExpectedInode: base.GetAttributes().GetInode(),
		Signatures: []int32{wfs.signature}}
	resp, kept, there, err := wfs.appendUnlessThere(ctx, fh, path, base, entry, request, raced, commit)
	if there {
		publication.overlaid = true
		return false, nil
	}
	if kept {
		glog.Errorf("append %s fh %d through the filer, kept for the next flush: %v", path, fh.fh, err)
		return true, &appendRefusedError{err: err}
	}
	if filer_pb.IsNotWriteOwner(err) {
		// Refused before anything was stored, while the filers' rings
		// disagree on the entry's owner: the bytes stay for a retry.
		return true, err
	}
	switch status.Code(err) {
	case codes.Unimplemented:
		// A filer without the call placed nothing: flush as before.
		return false, nil
	case codes.NotFound, codes.FailedPrecondition:
		// With conditions set the filer gives these codes for a refused
		// condition only, before anything is stored.
		if flushNameFrom(ctx).path != "" {
			return true, errNameLost
		}
		glog.Errorf("append %s fh %d through the filer refused: %v", path, fh.fh, err)
		return true, &appendRefusedError{err: err}
	}
	if err == nil && !resp.GetConditionsChecked() {
		// A filer that advertised the check and did not make it (downgraded or
		// swapped since) may have created the file: the outcome is unknown.
		err = errors.New("the filer did not check the append's conditions")
	}

	// From here the record may be in the file. Apart from the refusals
	// above, AppendToEntryResponse carries no error code, so a refusal
	// (WORM, scope, a lost lock) cannot be told from a lost reply, and every
	// other error is an unknown outcome. The bytes
	// are given up whatever happens below, or a later flush would publish
	// them again. The chunks of a record that was never placed are orphans.
	if err != nil {
		glog.Errorf("append %s fh %d through the filer, outcome unknown: %v", path, fh.fh, err)
		wfs.fhMap.giveUpAppend(fh)
	} else if request.ExpectedInode != 0 {
		fh.openedToWrite.CompareAndSwap(opened, 0) // the filer had the file at the name
	}
	fh.ResetDirtyPages()
	wfs.dropKernelFileCache(fh.inode)
	stored, version, lookupErr := wfs.appendedEntry(ctx, path, base, resp, err == nil, commit)
	if err == nil && lookupErr == nil {
		fh.stream.published(tail, stored, resp.GetEntry() != nil)
	} else {
		fh.stream = appendStream{}
	}
	if lookupErr != nil {
		if err == nil && pending == 0 && errors.Is(lookupErr, errAppendedFileReplaced) {
			// The record is placed, in the file the handle opened, which
			// another file has replaced at the name since. The handle reads
			// it at its base's end, where the filer put it unless a peer's
			// append the handle has not seen came first (the reply carries no
			// offset; that append's event brings the stored entry), and takes
			// that as its base: its next append still names the old inode and
			// is refused.
			placed := proto.Clone(entry).(*filer_pb.Entry)
			placed.Chunks = proto.Clone(base).(*filer_pb.Entry).Chunks
			appendAt(placed, int64(base.GetAttributes().GetFileSize()), tail)
			fh.UpdateEntry(func(e *filer_pb.Entry) {
				e.Chunks, e.Attributes.FileSize = placed.Chunks, placed.Attributes.FileSize
				fh.chunkViewStale.Store(fh.entryChunkGroup.SetChunks(e.Chunks) != nil)
			})
			fh.setAuthoritativeBase(placed)
			return true, nil
		}
		// The handle's chunks past its base are not known to be the file's:
		// they leave its entry.
		fh.UpdateEntry(func(e *filer_pb.Entry) {
			e.Chunks = proto.Clone(base).(*filer_pb.Entry).Chunks
			e.Attributes.FileSize = base.GetAttributes().GetFileSize()
		})
		fh.chunkViewStale.Store(true)
		// The append's event carries this mount's signature, so the
		// subscription does not bring the record to the cache either.
		wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(dir))
		// Every flush reads the stored entry first until one is adopted. The
		// handle stays dirty so that the next flush, with or without writes
		// since, gets there.
		fh.appendUnsettled = true
		fh.dirtyMetadata.Store(true)
		fh.pendingAttrs = pending
		if err == nil {
			err = lookupErr
		}
		return true, &appendOutcomeError{err: err}
	}
	wfs.adoptAppendedEntry(fh, path, stored, version)
	if pending != 0 {
		// Attribute changes made since the base go out after the record:
		// the ordinary flush publishes them over the adopted entry, with no
		// chunk of its own to place.
		reapplyPendingAttrs(fh, base, entry, pending, mark)
		if err == nil {
			return false, nil
		}
	}
	if err != nil {
		return true, &appendOutcomeError{err: err}
	}
	return true, nil
}

// pendingXattr marks, in FileHandle.pendingAttrs, an extended attribute
// changed while the handle was dirty.
const pendingXattr uint32 = 1 << 31

// pendingMtimeSet comes with fuse.FATTR_MTIME there for a time that the program
// gave, which only the owner of a file may set. Any writer may set the time to now.
const pendingMtimeSet uint32 = 1 << 30

// reapplyPendingAttrs puts the attribute changes pending names back from
// wanted, the handle's entry before the append, onto the adopted entry, and
// leaves the handle dirty for the ordinary flush that publishes them. Only the
// extended attributes wanted changed over base are put back, so a peer's
// changes to the others stay. mark is what the handle did over base.
func reapplyPendingAttrs(fh *FileHandle, base, wanted *filer_pb.Entry, pending uint32, mark baseMark) {
	w := wanted.GetAttributes()
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		adopted := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileMode: e.Attributes.FileMode}, Extended: maps.Clone(e.Extended)}
		if was := base.GetAttributes().GetFileMode(); pending&fuse.FATTR_MODE != 0 {
			if mark.chmod || !clearsSetID(was, w.GetFileMode()) {
				e.Attributes.FileMode = w.GetFileMode()
			} else {
				e.Attributes.FileMode &^= was &^ w.GetFileMode()
			}
		}
		if pending&fuse.FATTR_UID != 0 {
			e.Attributes.Uid = w.GetUid()
		}
		if pending&fuse.FATTR_GID != 0 {
			e.Attributes.Gid = w.GetGid()
		}
		if pending&fuse.FATTR_MTIME != 0 {
			e.Attributes.Mtime, e.Attributes.MtimeNs = w.GetMtime(), w.GetMtimeNs()
		}
		// The change's ctime is not moved back, as the filer's append keeps
		// one ahead of its clock.
		if fuseTime(w.GetCtime(), w.GetCtimeNs()).After(fuseTime(e.Attributes.Ctime, e.Attributes.CtimeNs)) {
			e.Attributes.Ctime, e.Attributes.CtimeNs = w.GetCtime(), w.GetCtimeNs()
		}
		if pending&pendingXattr != 0 {
			for k, v := range wanted.GetExtended() {
				if old, found := base.GetExtended()[k]; !found || !bytes.Equal(old, v) {
					if e.Extended == nil {
						e.Extended = make(map[string][]byte)
					}
					e.Extended[k] = bytes.Clone(v)
				}
			}
			for k := range base.GetExtended() {
				if _, found := wanted.GetExtended()[k]; !found {
					delete(e.Extended, k)
				}
			}
		}
		mergeAccessACL(e, adopted, base, wanted, mark)
	})
	if mark.chmod || mark.aclSet || mark.aclRemoved {
		fh.markBase(func(m *baseMark) { m.chmod, m.aclSet, m.aclRemoved = mark.chmod, mark.aclSet, mark.aclRemoved })
	}
	fh.pendingAttrs = pending
	fh.dirtyMetadata.Store(true)
}

// settleAppend reads the stored entry for a handle whose last append's outcome
// is unknown and adopts it. Bytes written or a size set since are given up
// with an error: they were placed at the kernel's offset over an entry the
// handle no longer knows, and no flush of this handle stores a chunk below the
// stored end. Attribute changes are put back over the adopted entry; handled
// is false when the ordinary flush is to publish them now.
func (wfs *WFS) settleAppend(ctx context.Context, fh *FileHandle, path util.FullPath, commit *commitBudget) (handled bool, err error) {
	base := fh.baseEntry.Load()
	lookupCtx, end := commit.begin(ctx)
	stored, version, err := wfs.lookupAppendedEntry(lookupCtx, path, base)
	end()
	if err != nil {
		return true, &appendOutcomeError{err: err}
	}
	var wanted *filer_pb.Entry
	fh.UpdateEntry(func(e *filer_pb.Entry) { wanted = proto.Clone(e).(*filer_pb.Entry) })
	pending, mark := fh.pendingAttrs, fh.markSince(base)
	wrote := fh.dirtyContent || fh.nonAppendWrite
	if wrote {
		wfs.fhMap.giveUpAppend(fh)
	}
	fh.ResetDirtyPages()
	fh.stream = appendStream{}
	wfs.dropKernelFileCache(fh.inode)
	wfs.adoptAppendedEntry(fh, path, stored, version)
	if pending != 0 {
		reapplyPendingAttrs(fh, base, wanted, pending, mark)
	}
	if wrote {
		return true, &appendOutcomeError{err: errors.New("bytes written after an append of unknown outcome are given up")}
	}
	return pending == 0, nil
}

// appendAt places tail's chunks end to end from offset in entry, as the
// filer's AppendToEntry does.
func appendAt(entry *filer_pb.Entry, offset int64, tail []*filer_pb.FileChunk) {
	for _, c := range tail {
		c = proto.Clone(c).(*filer_pb.FileChunk)
		c.Offset = offset
		offset += int64(c.Size)
		entry.Chunks = append(entry.Chunks, c)
	}
	entry.Attributes.FileSize = uint64(offset)
}

// appendedEntry returns the entry that an append to base's file left: placed
// says that it did, and then the reply has the entry. An earlier filer sends
// none, nor does one that finds a resent record in the file.
func (wfs *WFS) appendedEntry(ctx context.Context, path util.FullPath, base *filer_pb.Entry, resp *filer_pb.AppendToEntryResponse, placed bool, commit *commitBudget) (*filer_pb.Entry, entryVersion, error) {
	if stored := resp.GetEntry(); placed && stored.GetAttributes() != nil {
		wfs.mapPbIdFromFilerToLocal(stored)
		return stored, entryVersion{tsNs: resp.GetLogTsNs(), signature: resp.GetLogSignature()}, nil
	}
	ctx, end := commit.begin(ctx)
	defer end()
	return wfs.lookupAppendedEntry(ctx, path, base)
}

var errAppendedFileReplaced = errors.New("another file has the name appended to")

// lookupAppendedEntry reads the entry at path after an append to base's file.
// Another file at the name is not read: adopting it would point the handle's
// next append at the replacement.
func (wfs *WFS) lookupAppendedEntry(ctx context.Context, path util.FullPath, base *filer_pb.Entry) (*filer_pb.Entry, entryVersion, error) {
	stored, version, err := wfs.lookupFilerEntry(ctx, path)
	if err == nil && replacedByAnotherFile(stored, base) {
		err = fmt.Errorf("%s: %w", path, errAppendedFileReplaced)
	}
	return stored, version, err
}

// adoptAppendedEntry installs the entry the filer holds after an append as
// the handle's entry and base, and applies it to the metadata cache as the
// ordinary flush does: the append's own event refreshes no kernel attributes.
func (wfs *WFS) adoptAppendedEntry(fh *FileHandle, path util.FullPath, stored *filer_pb.Entry, version entryVersion) {
	filer_pb.AfterEntryDeserialization(stored.Chunks)
	wfs.readAuth.Track(path, stored.Chunks)
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Attributes, e.Extended, e.Content, e.Chunks = stored.Attributes, stored.Extended, stored.Content, stored.Chunks
		e.HardLinkId, e.HardLinkCounter = stored.HardLinkId, stored.HardLinkCounter
		err := fh.entryChunkGroup.SetChunks(e.Chunks)
		if err != nil {
			glog.Warningf("append %s: resolve chunks: %v", path, err)
		}
		fh.chunkViewStale.Store(err != nil)
	})
	fh.setAuthoritativeBase(proto.Clone(stored).(*filer_pb.Entry))
	fh.advanceEntryVersion(version.tsNs, version.signature)
	fh.appendUnsettled = false

	dir, _ := path.DirAndName()
	if version.tsNs == 0 {
		// Without the lookup's log position the apply has no version fence.
		wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(dir))
		return
	}
	event := metadataUpdateEvent(dir, stored)
	event.TsNs = version.tsNs
	wfs.mapPbIdFromLocalToFiler(event.EventNotification.NewEntry)
	if err := wfs.applyLocalMetadataEvent(context.Background(), event); err != nil {
		glog.Warningf("append %s: best-effort metadata apply failed: %v", path, err)
		wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(dir))
	}
}

// appendToEntryOnce sends request to one filer, once: withFilerClient retries
// a transport error and moves on to the next filer, and a lost reply would
// place the record twice.
func (wfs *WFS) appendToEntryOnce(ctx context.Context, request *filer_pb.AppendToEntryRequest) (*filer_pb.AppendToEntryResponse, error) {
	defer wfs.lookupAnswers.change(util.NewFullPath(request.Directory, request.EntryName))()
	i := atomic.LoadInt32(&wfs.option.filerIndex)
	address := wfs.option.FilerAddresses[int(i)%len(wfs.option.FilerAddresses)].ToGrpcAddress()
	var resp *filer_pb.AppendToEntryResponse
	err := wfs.callFiler(ctx, false, wfs.filerRPCWait(), address, func(ctx context.Context, client filer_pb.SeaweedFilerClient) (err error) {
		resp, err = client.AppendToEntry(ctx, request)
		return err
	})
	return resp, err
}

// dropKernelFileCache drops the kernel's cached pages and attributes of inode
// off the serving thread (a notify from a handler can deadlock against the
// page it holds): after an append the filer may have placed the record past
// the offset the kernel wrote it at, with another mount's record there.
func (wfs *WFS) dropKernelFileCache(inode uint64) {
	wfs.invalidateOpenMtimeCache(inode)
	server := wfs.fuseServer
	if server == nil {
		return
	}
	// One that has not been sent yet drops these pages as well.
	if _, waiting := wfs.kernelNotifies.pages.LoadOrStore(inode, true); waiting {
		return
	}
	notify := kernelInodeNotify
	go wfs.sendKernelNotify(func() {
		wfs.kernelNotifies.pages.Delete(inode)
		notify(server, inode, 0, -1)
	})
}

// uploadWritten has all that was written to fh in chunks of its entry.
//
// doFlush uploaded the pages before taking these locks; a write that
// landed since is in no chunk yet, or still uploading. With the handle
// lock held no write lands from here on: buffered pages are uploaded
// here, as the chunk merge does, which also waits for the uploads in
// flight. With no write since, an upload in flight is waited for within
// the flush's budget (an upload adds its chunk under the entry lock,
// which is not held here). Waiting first would wait out the budget on
// buffered pages no upload has taken.
func uploadWritten(ctx context.Context, fh *FileHandle, commit *commitBudget, publication *contentPublication) error {
	if fh.pageWrites.Load() != publication.writes {
		if err := fh.dirtyPages.FlushData(); err != nil {
			return &pageUploadError{err: err}
		}
	} else if fh.dirtyPages.HasPendingUploads() {
		if err := waitForUploads(ctx, fh, commit); err != nil {
			return &appendRefusedError{err: err}
		}
	}
	return nil
}

// waitForUploads waits, within what is left of the flush's budget, for the
// handle's uploads in flight to finish.
func waitForUploads(ctx context.Context, fh *FileHandle, commit *commitBudget) error {
	waitCtx, end := commit.begin(ctx)
	defer end()
	for fh.dirtyPages.HasPendingUploads() {
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("an upload of the handle's bytes is still in flight: %w", waitCtx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	return nil
}
