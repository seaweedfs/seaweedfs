package mount

import (
	"context"
	"errors"
	"sort"
	"sync/atomic"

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
// name), for an unpublished create, inline content, a hard link or an
// encrypted object, and with a filer that has no AppendToEntry or does not
// advertise the append conditions.
//
// The append names the file it extends (must_exist, and the inode the handle
// read): a file deleted, or deleted and created again, while open for append
// is not written to; the flush is EIO and the handle keeps its bytes. The
// inode is not a full identity: a mount gives a new file hash(path) + 37 x
// the creation second (util.FullPath.AsInode), so a file created again at the
// name within the same second as the first, by a mount that no longer holds
// the old number, gets the same inode and takes the record.
//
// The condition this rests on: one filer. AppendToEntry's own store write is
// not conditional, so across filers a lapse of its cluster lock still goes
// unnoticed.

// appendOutcomeError fails a flush whose append went out: the filer answered
// with an error or the reply did not come back, or the entry could not be read
// after it. It reaches the application as EIO whatever it wraps (an
// Unavailable maps to EAGAIN elsewhere, and a writer that retries on EAGAIN
// would take the next, empty, flush for its record's). The record may or may
// not be in the file, and it is never sent again (AppendToEntry has no request
// id, so a second send after a lost reply places it twice): the handle gives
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
// application as EIO and is not retried.
type appendRefusedError struct{ err error }

func (e *appendRefusedError) Error() string {
	return "append through the filer refused, nothing placed: " + e.err.Error()
}
func (e *appendRefusedError) Unwrap() error { return e.err }

func isAppendRefusedError(err error) bool {
	var a *appendRefusedError
	return errors.As(err, &a)
}

// appendedChunks are the chunks entry holds past base, rebased to start at 0,
// when entry is base with only bytes appended at its end: every base chunk
// still there, the others contiguous from base's size to entry's, none a
// manifest. Otherwise ok is false.
func appendedChunks(base, entry *filer_pb.Entry) (tail []*filer_pb.FileChunk, ok bool) {
	baseSize := filer.FileSize(base)
	inBase := make(map[string]bool, len(base.GetChunks()))
	for _, c := range base.GetChunks() {
		inBase[contentFileIdKey(c)] = true
	}
	held := 0
	var added []*filer_pb.FileChunk
	for _, c := range entry.GetChunks() {
		if inBase[contentFileIdKey(c)] {
			held++
			continue
		}
		if c.GetIsChunkManifest() {
			return nil, false
		}
		added = append(added, c)
	}
	if held != len(base.GetChunks()) || len(added) == 0 {
		return nil, false
	}
	sort.SliceStable(added, func(i, j int) bool { return added[i].Offset < added[j].Offset })
	at := int64(baseSize)
	for _, c := range added {
		if c.Offset != at || c.Size == 0 {
			return nil, false
		}
		at += int64(c.Size)
		r := proto.Clone(c).(*filer_pb.FileChunk)
		r.Offset -= int64(baseSize)
		tail = append(tail, r)
	}
	if uint64(at) != entry.GetAttributes().GetFileSize() {
		return nil, false
	}
	return tail, true
}

// appendFlushBase is the acknowledged entry fh's flush appends to, when the
// flush is an append through the filer. The caller holds the handle's lock.
func (wfs *WFS) appendFlushBase(fh *FileHandle) (*filer_pb.Entry, bool) {
	if wfs.option.WritebackCache || fh.dlmLock != nil || fh.nonAppendWrite || !wfs.fhMap.hasAppendOpen(fh) {
		return nil, false
	}
	base := fh.baseEntry.Load()
	if base == nil || len(base.GetContent()) > 0 || len(base.GetHardLinkId()) > 0 {
		return nil, false
	}
	if fh.GetEntry().sseType() != filer_pb.SSEType_NONE {
		return nil, false
	}
	return base, true
}

// flushAppendToFiler publishes fh's appended bytes through AppendToEntry and
// adopts the entry the filer then holds. handled is false when the flush is
// not an append through the filer, and the caller flushes as before. The
// caller holds the handle's and the publication's locks.
func (wfs *WFS) flushAppendToFiler(ctx context.Context, fh *FileHandle, dir, name string, commit *commitBudget, publication *contentPublication) (handled bool, err error) {
	path := util.NewFullPath(dir, name)
	if fh.appendUnsettled {
		return true, wfs.settleAppend(ctx, fh, path)
	}
	base, ok := wfs.appendFlushBase(fh)
	if !ok {
		return false, nil
	}
	// doFlush uploaded the pages before taking these locks; a write that
	// landed since is in no chunk yet, or still uploading. With the handle
	// lock held no write lands from here on: buffered pages are uploaded
	// here, as the chunk merge does. An upload in flight is not waited for
	// under the lock (a writeback upload retries until storage recovers), and
	// that flush goes the ordinary way. This is the one window where an
	// O_APPEND record can reach the entry-equal flush, refused or, with the
	// merge option, placed at the kernel's offset.
	if fh.dirtyPages.HasPendingUploads() {
		return false, nil
	}
	if fh.pageWrites.Load() != publication.writes {
		if err := fh.dirtyPages.FlushData(); err != nil {
			return true, &pageUploadError{err: err}
		}
	}
	var entry *filer_pb.Entry
	fh.UpdateEntry(func(e *filer_pb.Entry) { entry = proto.Clone(e).(*filer_pb.Entry) })
	tail, ok := appendedChunks(base, entry)
	if !ok {
		return false, nil
	}
	if !wfs.filerHasCapability(ctx, filer_pb.CapabilityAppendConditions) {
		// A filer that does not check must_exist would create a deleted file
		// again: flush as before.
		return false, nil
	}
	// The append names the file it extends: it must exist, and with the inode
	// the handle read (a delete and create at the name gets a new one). An
	// entry without an inode is checked for existence only.
	request := &filer_pb.AppendToEntryRequest{Directory: dir, EntryName: name, Chunks: tail,
		MustExist: true, ExpectedInode: base.GetAttributes().GetInode()}
	callCtx, end := commit.begin(ctx)
	resp, err := wfs.appendToEntryOnce(callCtx, request)
	end()
	switch status.Code(err) {
	case codes.Unimplemented:
		// A filer without the call placed nothing: flush as before.
		return false, nil
	case codes.NotFound, codes.FailedPrecondition:
		// With conditions set the filer gives these codes for a refused
		// condition only, before anything is stored.
		glog.Errorf("append %s fh %d through the filer refused: %v", path, fh.fh, err)
		return true, &appendRefusedError{err: err}
	}
	if err == nil && !resp.GetConditionsChecked() {
		// A filer that advertised the check and did not make it (downgraded or
		// swapped since) may have created the file: the outcome is unknown.
		err = errors.New("the filer did not check the append's conditions")
	}

	// From here the record may be in the file. Apart from the two condition
	// codes above, AppendToEntryResponse carries no error code, so a refusal
	// (WORM, scope, a lost lock) cannot be told from a lost reply, and every
	// other error is an unknown outcome. The bytes
	// are given up whatever happens below, or a later flush would publish
	// them again. The chunks of a record that was never placed are orphans.
	fh.ResetDirtyPages()
	wfs.dropKernelFileCache(fh.inode)
	if err != nil {
		glog.Errorf("append %s fh %d through the filer, outcome unknown: %v", path, fh.fh, err)
	}
	stored, version, lookupErr := wfs.lookupFilerEntry(ctx, path)
	if lookupErr != nil {
		// The handle's chunks past its base are not known to be the file's:
		// they leave its entry, and every flush reads the stored entry first
		// until one is adopted.
		fh.UpdateEntry(func(e *filer_pb.Entry) {
			e.Chunks = proto.Clone(base).(*filer_pb.Entry).Chunks
			e.Attributes.FileSize = base.GetAttributes().GetFileSize()
		})
		fh.appendUnsettled = true
		fh.chunkViewStale.Store(true)
		if err == nil {
			err = lookupErr
		}
		return true, &appendOutcomeError{err: err}
	}
	wfs.adoptAppendedEntry(fh, path, stored, version)
	if err != nil {
		return true, &appendOutcomeError{err: err}
	}
	return true, nil
}

// settleAppend reads the stored entry for a handle whose last append's outcome
// is unknown and adopts it. Bytes written since are given up with an error:
// they were written at the kernel's offset over an entry the handle no longer
// knows, and no flush of this handle stores a chunk below the stored end.
func (wfs *WFS) settleAppend(ctx context.Context, fh *FileHandle, path util.FullPath) error {
	stored, version, err := wfs.lookupFilerEntry(ctx, path)
	if err != nil {
		return &appendOutcomeError{err: err}
	}
	wrote := fh.dirtyContent
	fh.ResetDirtyPages()
	wfs.dropKernelFileCache(fh.inode)
	wfs.adoptAppendedEntry(fh, path, stored, version)
	if wrote {
		return &appendOutcomeError{err: errors.New("bytes written after an append of unknown outcome are given up")}
	}
	return nil
}

// adoptAppendedEntry installs the entry the filer holds after an append as
// the handle's entry and base.
func (wfs *WFS) adoptAppendedEntry(fh *FileHandle, path util.FullPath, stored *filer_pb.Entry, version entryVersion) {
	filer_pb.AfterEntryDeserialization(stored.Chunks)
	wfs.readAuth.Track(path, stored.Chunks)
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Attributes, e.Extended, e.Content, e.Chunks = stored.Attributes, stored.Extended, stored.Content, stored.Chunks
		err := fh.entryChunkGroup.SetChunks(e.Chunks)
		if err != nil {
			glog.Warningf("append %s: resolve chunks: %v", path, err)
		}
		fh.chunkViewStale.Store(err != nil)
	})
	fh.setAuthoritativeBase(proto.Clone(stored).(*filer_pb.Entry))
	fh.advanceEntryVersion(version.tsNs, version.signature)
	fh.appendUnsettled = false
}

// appendToEntryOnce sends request to one filer, once: withFilerClient retries
// a transport error and moves on to the next filer, and a lost reply would
// place the record twice.
func (wfs *WFS) appendToEntryOnce(ctx context.Context, request *filer_pb.AppendToEntryRequest) (*filer_pb.AppendToEntryResponse, error) {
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
	go kernelInodeNotify(server, inode)
}
