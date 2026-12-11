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
// encrypted object, and with a filer that has no AppendToEntry.
//
// The condition this rests on: one filer. AppendToEntry's own store write is
// not conditional, so across filers a lapse of its cluster lock still goes
// unnoticed.

// appendOutcomeError fails a flush whose append went out: the reply did not
// come back, or the entry could not be read after it. The record may or may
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
	if wfs.option.WritebackCache || fh.dlmLock != nil || fh.nonAppendWrite || fh.appendUnsettled || !wfs.fhMap.hasAppendOpen(fh) {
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
	base, ok := wfs.appendFlushBase(fh)
	if !ok {
		return false, nil
	}
	// doFlush uploaded the pages before taking these locks. A write that
	// landed since is in no chunk yet, or still uploading, and a writeback
	// upload retries until storage recovers: rather than wait for it under
	// the handle lock, this flush goes the ordinary way. With the lock held
	// no write lands from here on.
	if fh.pageWrites.Load() != publication.writes || fh.dirtyPages.HasPendingUploads() {
		return false, nil
	}
	var entry *filer_pb.Entry
	fh.UpdateEntry(func(e *filer_pb.Entry) { entry = proto.Clone(e).(*filer_pb.Entry) })
	tail, ok := appendedChunks(base, entry)
	if !ok {
		return false, nil
	}
	path := util.NewFullPath(dir, name)
	request := &filer_pb.AppendToEntryRequest{Directory: dir, EntryName: name, Chunks: tail}
	callCtx, end := commit.begin(ctx)
	err = wfs.appendToEntryOnce(callCtx, request)
	end()
	if status.Code(err) == codes.Unimplemented {
		// A filer without the call placed nothing: flush as before.
		return false, nil
	}
	if filer_pb.IsFilerVerdict(err) {
		// Refused, nothing placed: the handle keeps its bytes for a later
		// flush, as an ordinary flush the filer refused does.
		glog.Errorf("append %s fh %d through the filer: %v", path, fh.fh, err)
		return true, err
	}

	// From here the record may be in the file: the bytes are given up
	// whatever happens below, or a later flush would append them again.
	fh.ResetDirtyPages()
	wfs.dropKernelFileCache(fh.inode)
	if err != nil {
		glog.Errorf("append %s fh %d through the filer, outcome unknown: %v", path, fh.fh, err)
	}
	stored, version, lookupErr := wfs.lookupFilerEntry(ctx, path)
	if lookupErr != nil {
		// The chunks the handle holds past its base are not known to be the
		// file's: until an entry is adopted, no flush appends them.
		fh.appendUnsettled = true
		fh.chunkViewStale.Store(true)
		if err == nil {
			err = lookupErr
		}
		return true, &appendOutcomeError{err: err}
	}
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
	if err != nil {
		return true, &appendOutcomeError{err: err}
	}
	return true, nil
}

// appendToEntryOnce sends request to one filer, once: withFilerClient retries
// a transport error and moves on to the next filer, and a lost reply would
// place the record twice.
func (wfs *WFS) appendToEntryOnce(ctx context.Context, request *filer_pb.AppendToEntryRequest) error {
	i := atomic.LoadInt32(&wfs.option.filerIndex)
	address := wfs.option.FilerAddresses[int(i)%len(wfs.option.FilerAddresses)].ToGrpcAddress()
	return wfs.callFiler(ctx, false, wfs.filerRPCWait(), address, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.AppendToEntry(ctx, request)
		return err
	})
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
