package mount

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/constants"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

// errRenameNotChecked fails a RENAME_NOREPLACE whose filer answered without
// saying it checked the target (downgraded or swapped since its capabilities
// were read): the rename ran, and may have replaced the target.
var errRenameNotChecked = errors.New("the filer did not check that the rename target is free")

// maxHeldRenameBytes bounds the responses of a directory's rename that wait for
// its end, as sent. Past it, those of a very large one are applied as they come.
var maxHeldRenameBytes = 32 << 20

// renameAttempts bounds how often a rename is sent while the filer's store
// refuses its commit for a concurrent write, renameConflictWait apart, then
// twice that, and so on.
const (
	renameAttempts     = 5
	renameConflictWait = 20 * time.Millisecond
)

// renameConflicted reports whether the filer's store refused the rename for a
// concurrent write to an entry it moves, such as the times of a directory that
// another mount saves up to a second after its last change there. Nothing has
// moved then. These are the words of older filers, which run only a file's
// rename again: the others do so themselves, unless a part of it stays moved,
// and use other words. Transport errors quote both paths, which can hold them.
func renameConflicted(err error, request *filer_pb.StreamRenameEntryRequest) bool {
	refusal := request.OldDirectory + "/" + request.OldName + " move commit error: " + filer.ErrTransactionConflict.Error()
	return err != nil && strings.Contains(err.Error(), refusal) &&
		!strings.Contains(request.NewDirectory+"/"+request.NewName, refusal)
}

// doRename tries the streaming mux first, falling back to unary on transport
// errors, and applies the filer's responses here. source is the entry being
// renamed as the mount knew it when the rename was sent (see renameSource),
// nil if unknown: when an attempt lost its answer and the rename then fails,
// it tells whether that attempt moved the file after all.
// sourceInode is the inode this mount had for the old name when the rename
// began, 0 if none.
// A RENAME_NOREPLACE answered without fail_if_target_exists_checked still has
// its responses applied (the rename ran, and this mount's own changes do not
// come back through the subscription), then fails with errRenameNotChecked,
// also when the answer was lost after that and a lookup found the move.
//
// Those of a directory are applied once the rename has ended. Older filers send
// them before they commit the move: with the directory under its new name here
// already, a lookup below it would list what the filer does not have there yet,
// and a refused commit would leave it there.
//
// movedTsNs is the log position of the move, 0 when its answer was lost.
func (wfs *WFS) doRename(ctx context.Context, request *filer_pb.StreamRenameEntryRequest, oldPath, newPath util.FullPath, source *filer_pb.Entry, sourceInode uint64, newPathLock **cluster.LiveLock) (movedTsNs int64, err error) {
	var answerLost atomic.Bool
	var unchecked bool // of the last attempt
	var lost error     // of an earlier attempt that may have moved the entry
	var held []*filer_pb.StreamRenameEntryResponse
	limit := 0
	if source.GetIsDirectory() {
		limit = maxHeldRenameBytes
		defer wfs.metaCache.HoldEventsOfRename(newPath)()
	}
	apply := func() (err error) {
		for _, resp := range held {
			if err == nil {
				if resp.EventNotification.GetNewEntry() != nil {
					movedTsNs = resp.TsNs
				}
				err = wfs.handleRenameResponse(ctx, resp, newPath, newPathLock)
			}
		}
		held = nil
		return err
	}
	for n := 1; ; n++ {
		unchecked = false
		room := limit // for the responses still to be held
		err = wfs.sendRename(ctx, request, oldPath, newPath, source, &answerLost, func(resp *filer_pb.StreamRenameEntryResponse) error {
			if request.FailIfTargetExists && !resp.GetFailIfTargetExistsChecked() {
				unchecked = true
			}
			held = append(held, resp)
			if room > 0 {
				room -= proto.Size(resp)
			}
			if room > 0 {
				return nil
			}
			return apply()
		})
		if !renameConflicted(err, request) {
			break
		}
		held = nil
		if errors.Is(err, ErrStreamTransport) {
			lost = err
		}
		if n == renameAttempts {
			break
		}
		glog.V(0).Infof("Rename %s => %s: sending it again (%d of %d) after a concurrent write: %v", oldPath, newPath, n+1, renameAttempts, err)
		time.Sleep(time.Duration(n) * renameConflictWait)
	}
	// Also those of a rename that failed on the way: a store without
	// transactions keeps what it has moved.
	if applyErr := apply(); err == nil {
		err = applyErr
	}
	if err != nil && answerLost.Load() && wfs.renameLandedEarlier(ctx, request, oldPath, newPath, source, sourceInode, newPathLock) {
		movedTsNs, err = 0, nil
	}
	if err != nil && lost != nil {
		err = fmt.Errorf("%w; retried: %v", lost, err)
	}
	if err == nil && unchecked {
		return movedTsNs, errRenameNotChecked
	}
	return movedTsNs, err
}

// sendRename runs the rename on the filer, the mux first and unary after a
// transport error or when the filer could not reach the write owner
// (writeOwnerDown), and sets answerLost when an attempt failed without the
// filer's answer: such an attempt may have moved the entry all the same.
// A retry refused after an attempt that sent the rename and failed without a
// refusal keeps that failure in its error: the earlier attempt may have moved
// the entry the retry finds gone.
//
// So it may have when another client has put something at the old name since,
// and a retry would move that over what this rename moved: see
// checkRenameSource.
func (wfs *WFS) sendRename(ctx context.Context, request *filer_pb.StreamRenameEntryRequest, oldPath, newPath util.FullPath, source *filer_pb.Entry, answerLost *atomic.Bool, handle func(*filer_pb.StreamRenameEntryResponse) error) error {
	defer wfs.lookupAnswers.change(oldPath)()
	defer wfs.lookupAnswers.change(newPath)()
	var streamErr error
	if wfs.streamMutate != nil && wfs.streamMutate.IsAvailable() && !answerLost.Load() {
		err := wfs.streamMutate.Rename(ctx, request, handle)
		if err == nil || !errors.Is(err, ErrStreamTransport) && !writeOwnerDown(err) {
			return err // success or application error
		}
		glog.V(1).Infof("Rename %s => %s: stream failed, falling back to unary: %v", oldPath, newPath, err)
		// One that never went out has moved nothing, nor has a filer that is not
		// the write owner. An owner that went away may have, like one whose
		// answer was lost.
		if !errors.Is(err, errStreamNotSent) && !filer_pb.IsNotWriteOwner(err) {
			answerLost.Store(true)
			streamErr = err
			if !errors.Is(err, ErrStreamTransport) {
				streamErr = fmt.Errorf("%w: %v", ErrStreamTransport, err)
			}
		}
	}
	var lostReply error
	err := wfs.WithFilerClient(true, func(client filer_pb.SeaweedFilerClient) (err error) {
		// The stream is dedicated to this attempt, so cancelling its context
		// abandons just this rename. Bound the silence between events the way
		// the mutation mux does: a filer that accepts the stream then stalls
		// must not hold the failover walk hostage, but a long rename that
		// keeps sending events may take as long as it needs. Local event
		// work is not wire silence — a directory rename can spend longer
		// than the bound migrating a child's DLM lock — so the timer defers
		// while the handler runs instead of cancelling a healthy stream.
		streamCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		var inHandler atomic.Bool
		var silence *time.Timer
		silence = time.AfterFunc(wfs.filerRPCWait(), func() {
			if inHandler.Load() {
				silence.Reset(wfs.filerRPCWait())
				return
			}
			cancel()
		})
		defer silence.Stop()

		if answerLost.Load() && source != nil {
			if err := checkRenameSource(streamCtx, client, request, source); err != nil {
				return fmt.Errorf("rename %s again after a lost answer: %w", oldPath, err)
			}
			silence.Reset(wfs.filerRPCWait())
		}
		stream, streamErr := client.StreamRenameEntry(streamCtx, request)
		if streamErr != nil {
			if renameAnswerLost(streamErr) {
				answerLost.Store(true)
			}
			return fmt.Errorf("dir AtomicRenameEntry %s => %s : %v", oldPath, newPath, streamErr)
		}
		notOwner := false // as above: nothing was moved
		defer func() {
			if err != nil && !notOwner && !renameConflicted(err, request) && renameRefusal(err, request) == fuse.EIO {
				lostReply = err
			}
		}()
		for {
			resp, recvErr := stream.Recv()
			if recvErr != nil {
				if recvErr == io.EOF {
					break
				}
				if ctx.Err() == nil && streamCtx.Err() != nil {
					answerLost.Store(true)
					return fmt.Errorf("dir Rename %s => %s: no event for %s", oldPath, newPath, wfs.filerRPCWait())
				}
				if notOwner = filer_pb.IsNotWriteOwner(recvErr); !notOwner && renameAnswerLost(recvErr) {
					answerLost.Store(true)
				}
				return fmt.Errorf("dir Rename %s => %s receive: %v", oldPath, newPath, recvErr)
			}
			inHandler.Store(true)
			err := handle(resp)
			inHandler.Store(false)
			if err != nil {
				return err
			}
			// The event just proved the filer alive; the bound covers the
			// wait for the next one, not the whole rename.
			silence.Reset(wfs.filerRPCWait())
		}
		return nil
	})
	if err != nil && lostReply != nil && (renameConflicted(err, request) || renameRefusal(err, request) != fuse.EIO) {
		err = fmt.Errorf("%w: %v; retried: %v", ErrStreamTransport, lostReply, err)
	}
	if err != nil && streamErr != nil {
		return fmt.Errorf("%w; retried: %v", streamErr, err)
	}
	return err
}

// checkRenameSource returns why a rename whose answer was lost must not be sent
// to the filer again: the old name holds something else than source, or the new
// name has source already. A filer that has it at neither gets the rename all the
// same. If it keeps a store of its own, that may be behind, and it passes the
// rename, though not a lookup, on to the filer that has the source.
func checkRenameSource(ctx context.Context, client filer_pb.SeaweedFilerClient, request *filer_pb.StreamRenameEntryRequest, source *filer_pb.Entry) error {
	found, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: request.OldDirectory, Name: request.OldName})
	if err == nil && !canBeSameEntry(source, found.Entry) {
		return errors.New("another entry has the name")
	}
	if !errors.Is(err, filer_pb.ErrNotFound) {
		return err
	}
	moved, movedErr := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: request.NewDirectory, Name: request.NewName})
	if movedErr == nil && canBeSameEntry(source, moved.Entry) && !storedBefore(moved.Entry, source) {
		return err
	}
	if errors.Is(movedErr, filer_pb.ErrNotFound) {
		return nil
	}
	return movedErr
}

// renameAnswerLost reports whether a rename attempt failed without the filer's
// answer about the rename: the connection broke, was cancelled or reset, or
// the filer was out of resources. A failure the filer chose to send, such as
// "not found" or "not empty", is its answer.
func renameAnswerLost(err error) bool {
	st, ok := util.ServerStatus(err)
	if !ok {
		return true
	}
	switch st.Code() {
	case codes.Unavailable, codes.Canceled, codes.DeadlineExceeded, codes.Internal, codes.ResourceExhausted:
		return true
	}
	return false
}

// renameLandedEarlier reports whether a rename attempt whose answer was lost
// moved the file or directory after all, and if so applies the move to the local
// view as that attempt's events would have.
//
// A filer commits a rename before it answers. An answer lost to a stalled
// filer or a dropped connection can therefore leave the move done, and the
// next attempt, on another filer, finds no source and fails a rename that
// happened. It did happen when the source is gone from its name and the
// destination holds what source was: a rename carries an entry over whole, so
// the destination has its stored inode and creation time (see sameRenamedFile
// and sameRenamedDirectory). The old name of a directory goes last, so all that
// was below it has moved by then (see moveRenamedBelow).
//
// Anything else keeps the failure: a filer that does not answer the lookups, or
// a destination that another client has replaced or removed since.
func (wfs *WFS) renameLandedEarlier(ctx context.Context, request *filer_pb.StreamRenameEntryRequest, oldPath, newPath util.FullPath, source *filer_pb.Entry, sourceInode uint64, newPathLock **cluster.LiveLock) bool {
	if source == nil {
		return false
	}
	same := sameRenamedFile
	if source.IsDirectory {
		same = sameRenamedDirectory
	}
	moved := wfs.renameOutcome(ctx, request, source)
	if !same(source, moved) || storedBefore(moved, source) {
		return false
	}
	// The destination half of the filer's rename events, at the commit stamp
	// of the entry it moves: a write to the destination that reached this
	// mount since the lookup keeps its newer version.
	if err := wfs.applyLocalMetadataEvent(ctx, &filer_pb.SubscribeMetadataResponse{
		Directory: request.NewDirectory,
		EventNotification: &filer_pb.EventNotification{
			NewEntry:      moved,
			NewParentPath: request.NewDirectory,
		},
		TsNs: moved.GetCommitTsNs(),
	}); err != nil {
		glog.Warningf("Rename %s => %s: apply the landed move: %v", oldPath, newPath, err)
		wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(request.NewDirectory))
	}
	// The local move goes by the inode this mount had for the source, which
	// can differ from the stored one: the table numbers apart two files it
	// knows that were created at one path in one second. A file put at the
	// old name since has another number and stays. Without one, a name the
	// table maps now was looked up during the rename and can be another
	// file's that got the stored number; only a forgotten source's retained
	// path moves.
	//
	// The move comes before the old name's removal, as the filer's own events
	// come: the removal, replayed with entry invalidations when a listing of
	// the directory is being built, would otherwise find the handle still at
	// the old name and mark it deleted.
	if sourceInode != 0 {
		wfs.moveRenamedLocally(oldPath, newPath, &filer_pb.EventNotification{NewEntry: moved}, sourceInode, newPath, newPathLock, moved.GetCommitTsNs())
		wfs.catchUpMovedHandle(newPath, sourceInode, moved.GetAttributes().GetInode(), moved.GetCommitTsNs())
	} else if wfs.inodeToPath.MoveForgotten(oldPath, newPath, source.GetAttributes().GetInode()) {
		if source.IsDirectory {
			wfs.noteDirRename(oldPath, newPath, moved.GetCommitTsNs())
		}
		wfs.movePeerDirTime(oldPath, newPath)
		wfs.catchUpMovedHandle(newPath, 0, moved.GetAttributes().GetInode(), moved.GetCommitTsNs())
	}
	if source.IsDirectory {
		wfs.moveRenamedBelow(ctx, oldPath, newPath, newPathLock)
	}
	// The destination's stamp may be of a write after the move, so the old
	// name does not go with it: it goes only while this mount still holds the
	// source there, at the version it holds it at, or at the source's own
	// commit for content no log position describes. The cache checks the
	// source again as it applies the removal, which may carry no stamp at
	// all: a file put there since, by an event queued ahead of it as well, is
	// another's and stays.
	if cached, version, err := wfs.metaCache.FindEntry(ctx, oldPath); err == nil && cached != nil && same(cached.ToProtoEntry(), moved) {
		removal := metadataDeleteEvent(request.OldDirectory, request.OldName, false)
		removal.TsNs = max(version, cached.CommitTsNs)
		options := meta_cache.LocalMetadataResponseApplyOptions
		options.OldEntryIs = func(entry *filer_pb.Entry) bool { return same(entry, moved) }
		if err := wfs.metaCache.ApplyMetadataResponseOwned(ctx, removal, options); err != nil {
			glog.Warningf("Rename %s => %s: remove the moved name: %v", oldPath, newPath, err)
			wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(request.OldDirectory))
		}
	}
	glog.V(0).Infof("Rename %s => %s: an attempt whose answer was lost moved it; %s is gone and %s is there", oldPath, newPath, oldPath, newPath)
	return true
}

// movedBelowLookups bounds the lookups moveRenamedBelow has under way at once.
const movedBelowLookups = 16

// moveRenamedBelow moves what this mount has below a directory it renamed from
// oldDir to newDir when the filer's events, one for each entry there, are lost:
// the paths its inodes are known by, with the handles open on them, and not the
// listings, which are made again when they are asked for.
//
// What is there goes along when the filer has it at its new name, as with the
// event. One that is not there stays: another client took it out, and the event
// of that is still to come. It names the old name if that was before the move,
// and else the new one, which is noted to lead to it. What no filer answers for
// counts as moved, and its old name is noted.
func (wfs *WFS) moveRenamedBelow(ctx context.Context, oldDir, newDir util.FullPath, newPathLock **cluster.LiveLock) {
	below, dirs := wfs.inodeToPath.Below(oldDir)
	var mu sync.Mutex
	stored := make(map[util.FullPath]*filer_pb.Entry)
	wfs.askAfresh(ctx, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		var failed error // one without an answer, if any, for askAfresh to ask again
		var lookups errgroup.Group
		lookups.SetLimit(movedBelowLookups)
		for path := range below {
			mu.Lock()
			_, answered := stored[path]
			mu.Unlock()
			if answered {
				continue // by an earlier attempt
			}
			lookups.Go(func() error {
				dir, name := (newDir + path[len(oldDir):]).DirAndName()
				resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
				mu.Lock()
				defer mu.Unlock()
				if err == nil || errors.Is(err, filer_pb.ErrNotFound) {
					stored[path] = resp.GetEntry()
				} else if failed == nil || renameAnswerLost(err) {
					failed = err
				}
				return nil
			})
		}
		_ = lookups.Wait()
		return failed
	})
	for path, known := range below {
		newPath := newDir + path[len(oldDir):]
		held, heldLink := known.fileInode, []byte(nil)
		if fh, open := wfs.fhMap.FindFileHandle(known.inode); open {
			held, _, heldLink = fh.fileIdentity()
		}
		// Only for the note: a cached entry can be a leftover, and the number
		// here is most often the stored one, but does not prove it.
		fileInode := held
		if fileInode == 0 {
			if cached, _, err := wfs.metaCache.FindEntry(ctx, path); err == nil && cached != nil {
				fileInode = cached.Inode
			}
			fileInode = cmp.Or(fileInode, known.inode)
		}
		entry, answered := stored[path]
		if answered && (entry == nil || anotherFile(meta_cache.EntryInvalidation{
			Inode: entry.GetAttributes().GetInode(), HardLinkId: entry.HardLinkId}, held, heldLink)) {
			wfs.inodeToPath.NoteElsewhere(newPath, path, known.inode, fileInode)
			continue
		}
		if !answered {
			wfs.inodeToPath.NoteElsewhere(path, newPath, known.inode, fileInode)
			entry = &filer_pb.Entry{}
		}
		wfs.moveRenamedLocally(path, newPath, &filer_pb.EventNotification{NewEntry: entry}, known.inode, newDir, newPathLock, entry.GetCommitTsNs())
	}
	wfs.movePeerDirTimesBelow(oldDir, newDir, below)
	for _, dir := range append(dirs, oldDir) {
		wfs.purgeDirectoryCache(dir)
	}
}

// catchUpMovedHandle gives the handle a replayed rename moved to path, with
// inode, what the cache holds there when it is newer than the replay's own
// entry, stamped replayTsNs: an event about the name applied while no inode
// here had it reached no handle. The handle takes it as from any event: a
// later version of its file; another file put at the name since, to which the
// handle's inode gives the name up; or its file's removal, as the tombstone
// there keeps it: an unlink marks the handle deleted, a rename away moves it
// after the file, and what the cache holds at that name since then follows
// in turn. An inode with no handle open follows a rename away the same way,
// or the kernel would reach the file by a name it no longer has, and so does
// a forgotten one's retained path, given inode 0, which NFS file handles
// resolve by. Only a removal of the file stored as fileInode counts: one that
// names another file, or none, may be of another put at the name since and is
// left alone; the handle's next flush then finds the name gone and reports
// the conflict.
// The kernel is not told: this runs inside the rename it waits on, and it
// asks for the name again once its lookup times out.
func (wfs *WFS) catchUpMovedHandle(path util.FullPath, inode, fileInode uint64, replayTsNs int64) {
	for {
		if cached, version, found := wfs.cachedEntrySince(path, replayTsNs+1); found {
			if inode != 0 {
				wfs.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: path, Entry: cached.ToProtoEntry(), TsNs: version})
			}
			return
		}
		removal, removed := wfs.metaCache.RemovedSince(context.Background(), path, replayTsNs+1)
		if !removed || removal.FileInode() == 0 || removal.FileInode() != fileInode {
			return
		}
		if inode == 0 {
			if removal.RenamedTo == "" || !wfs.inodeToPath.MoveForgotten(path, removal.RenamedTo, fileInode) {
				return
			}
		} else {
			handled, _, _ := wfs.invalidateOpenFileHandle(removal)
			if removal.RenamedTo == "" {
				return
			}
			if !handled {
				wfs.inodeToPath.MovePath(path, removal.RenamedTo, inode)
			}
			if at, found := wfs.inodeToPath.GetInode(removal.RenamedTo); !found || at != inode {
				return
			}
		}
		wfs.noteDirRename(path, removal.RenamedTo, removal.TsNs)
		wfs.movePeerDirTime(path, removal.RenamedTo)
		path, replayTsNs = removal.RenamedTo, removal.TsNs
	}
}

// renameOutcome reads both names of a rename from one filer, as askAfresh
// asks, and returns the entry at the destination when the filer answered that
// the source is gone, or another entry at its name; nil when the source is
// still there, nothing is at the destination, or no filer answered. A hard
// link's other names share its identity, so one at the destination tells of
// the move only with the old name free.
func (wfs *WFS) renameOutcome(ctx context.Context, request *filer_pb.StreamRenameEntryRequest, source *filer_pb.Entry) *filer_pb.Entry {
	var moved *filer_pb.Entry
	wfs.askAfresh(ctx, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		moved = nil
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: request.OldDirectory, Name: request.OldName})
		if err == nil && (canBeSameEntry(source, resp.Entry) || len(source.GetHardLinkId()) > 0) || err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			return err // nil: the source is still there
		}
		resp, err = filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: request.NewDirectory, Name: request.NewName})
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil
		}
		moved = resp.GetEntry()
		return err
	})
	return moved
}

// canBeSameEntry reports whether found, read at the name source had, can be
// source: a write to it since changes neither its stored inode nor its creation
// time. An entry stored without an inode has the creation time only.
func canBeSameEntry(source, found *filer_pb.Entry) bool {
	a, b := source.GetAttributes(), found.GetAttributes()
	return source.GetIsDirectory() == found.GetIsDirectory() && a.GetCrtime() == b.GetCrtime() &&
		(a.GetInode() == b.GetInode() || a.GetInode() == 0 || b.GetInode() == 0)
}

// storedBefore reports whether found, read at a rename's new name, is a version
// older than source: a rename stamps what it moves anew. A filer that shows it
// there is behind the move that put source at the old name.
func storedBefore(found, source *filer_pb.Entry) bool {
	return found.GetCommitTsNs() != 0 && found.GetCommitTsNs() < source.GetCommitTsNs()
}

// sameRenamedFile reports whether moved, found at a rename's destination, is
// the file source was. A rename keeps an entry's attributes whole. The stored
// inode and creation time tell the file apart from one put there by anyone
// else, but for one an earlier mount created at the same path in the same
// second, which got the same two; its own write time, to the nanosecond, and
// size tell that one apart. A symlink is stamped to the second only, so its
// target does. A destination written since the move fails the test as well, and
// the rename keeps its failure. An entry stored without an inode proves nothing:
// its creation time has one-second steps, and small files of one job, empty
// markers above all, share their content.
func sameRenamedFile(source, moved *filer_pb.Entry) bool {
	if source == nil || moved == nil || source.IsDirectory || moved.IsDirectory {
		return false
	}
	a, b := source.GetAttributes(), moved.GetAttributes()
	if a == nil || b == nil {
		return false
	}
	return a.Inode != 0 && a.Inode == b.Inode && a.Crtime == b.Crtime &&
		os.FileMode(a.FileMode)&os.ModeType == os.FileMode(b.FileMode)&os.ModeType &&
		bytes.Equal(source.HardLinkId, moved.HardLinkId) &&
		a.Mtime == b.Mtime && a.MtimeNs == b.MtimeNs && filer.FileSize(source) == filer.FileSize(moved) &&
		a.SymlinkTarget == b.SymlinkTarget
}

// sameRenamedDirectory reports whether moved, found at a rename's destination,
// is the directory source was, by its stored inode and creation time as in
// sameRenamedFile. Its other times change with what is made in it, by this
// mount as well, and tell nothing.
func sameRenamedDirectory(source, moved *filer_pb.Entry) bool {
	if !source.GetIsDirectory() || !moved.GetIsDirectory() {
		return false
	}
	a, b := source.GetAttributes(), moved.GetAttributes()
	return a.GetInode() != 0 && a.GetInode() == b.GetInode() && a.GetCrtime() == b.GetCrtime()
}

// renameSource is the entry a rename of oldPath moves, as this mount knows it
// once the flushes the rename waited for are done: the cached one, the base
// of a handle open on the file in a directory not cached, or else loaded,
// read before them. A replay of the rename knows the moved file by it.
func (wfs *WFS) renameSource(oldPath util.FullPath, inode uint64, loaded *filer_pb.Entry) *filer_pb.Entry {
	if loaded == nil || loaded.IsDirectory {
		return loaded
	}
	if cached, _, found := wfs.cachedEntrySince(oldPath, 0); found {
		return cached.ToProtoEntry()
	}
	if inode != 0 {
		if fh, found := wfs.fhMap.FindFileHandle(inode); found {
			if base := fh.baseEntry.Load(); base != nil {
				return proto.Clone(base).(*filer_pb.Entry)
			}
		}
	}
	return loaded
}

/** Rename a file
 *
 * If the target exists it should be atomically replaced. If
 * the target's inode's lookup count is non-zero, the file
 * system is expected to postpone any removal of the inode
 * until the lookup count reaches zero (see description of the
 * forget function).
 *
 * If this request is answered with an error code of ENOSYS, this is
 * treated as a permanent failure with error code EINVAL, i.e. all
 * future bmap requests will fail with EINVAL without being
 * send to the filesystem process.
 *
 * *flags* may be `RENAME_EXCHANGE` or `RENAME_NOREPLACE`. If
 * RENAME_NOREPLACE is specified, the filesystem must not
 * overwrite *newname* if it exists and return an error
 * instead. If `RENAME_EXCHANGE` is specified, the filesystem
 * must atomically exchange the two files, i.e. both must
 * exist and neither may be deleted.
 *
 * Valid replies:
 *   fuse_reply_err
 *
 * @param req request handle
 * @param parent inode number of the old parent directory
 * @param name old name
 * @param newparent inode number of the new parent directory
 * @param newname new name
 */
/*
renameat2()
       renameat2() has an additional flags argument.  A renameat2() call
       with a zero flags argument is equivalent to renameat().

       The flags argument is a bit mask consisting of zero or more of
       the following flags:

       RENAME_EXCHANGE
              Atomically exchange oldpath and newpath.  Both pathnames
              must exist but may be of different types (e.g., one could
              be a non-empty directory and the other a symbolic link).

       RENAME_NOREPLACE
              Don't overwrite newpath of the rename.  Return an error if
              newpath already exists.

              RENAME_NOREPLACE can't be employed together with
              RENAME_EXCHANGE.

              RENAME_NOREPLACE requires support from the underlying
              filesystem.  Support for various filesystems was added as
              follows:

              *  ext4 (Linux 3.15);

              *  btrfs, tmpfs, and cifs (Linux 3.17);

              *  xfs (Linux 4.0);

              *  Support for many other filesystems was added in Linux
                 4.9, including ext2, minix, reiserfs, jfs, vfat, and
                 bpf.

       RENAME_WHITEOUT (since Linux 3.18)
              This operation makes sense only for overlay/union
              filesystem implementations.

              Specifying RENAME_WHITEOUT creates a "whiteout" object at
              the source of the rename at the same time as performing
              the rename.  The whole operation is atomic, so that if the
              rename succeeds then the whiteout will also have been
              created.

              A "whiteout" is an object that has special meaning in
              union/overlay filesystem constructs.  In these constructs,
              multiple layers exist and only the top one is ever
              modified.  A whiteout on an upper layer will effectively
              hide a matching file in the lower layer, making it appear
              as if the file didn't exist.

              When a file that exists on the lower layer is renamed, the
              file is first copied up (if not already on the upper
              layer) and then renamed on the upper, read-write layer.
              At the same time, the source file needs to be "whiteouted"
              (so that the version of the source file in the lower layer
              is rendered invisible).  The whole operation needs to be
              done atomically.

              When not part of a union/overlay, the whiteout appears as
              a character device with a {0,0} device number.  (Note that
              other union/overlay implementations may employ different
              methods for storing whiteout entries; specifically, BSD
              union mount employs a separate inode type, DT_WHT, which,
              while supported by some filesystems available in Linux,
              such as CODA and XFS, is ignored by the kernel's whiteout
              support code, as of Linux 4.19, at least.)

              RENAME_WHITEOUT requires the same privileges as creating a
              device node (i.e., the CAP_MKNOD capability).

              RENAME_WHITEOUT can't be employed together with
              RENAME_EXCHANGE.

              RENAME_WHITEOUT requires support from the underlying
              filesystem.  Among the filesystems that support it are
              tmpfs (since Linux 3.18), ext4 (since Linux 3.18), XFS
              (since Linux 4.1), f2fs (since Linux 4.2), btrfs (since
              Linux 4.7), and ubifs (since Linux 4.9).
*/
const (
	RenameEmptyFlag = 0
	RenameNoReplace = 1 << 0
	RenameExchange  = 1 << 1
	RenameWhiteout  = 1 << 2
)

func (wfs *WFS) inDifferentBuckets(oldDir, newDir util.FullPath) bool {
	root := wfs.option.FilerBucketsPath
	return root != "" && filer.DetectBucket(root, oldDir) != filer.DetectBucket(root, newDir)
}

func (wfs *WFS) Rename(cancel <-chan struct{}, in *fuse.RenameIn, oldName string, newName string) (code fuse.Status) {
	if wfs.IsOverQuotaWithUncommitted() {
		return fuse.Status(syscall.ENOSPC)
	}

	if !utf8.ValidString(oldName) {
		return fuse.ENOENT
	}
	var s fuse.Status
	if newName, s = checkName(newName); s != fuse.OK {
		return s
	}

	// The filer moves one entry: it can neither swap two nor leave a whiteout.
	switch in.Flags {
	case RenameEmptyFlag:
	case RenameNoReplace:
	default:
		return fuse.EINVAL
	}

	// Held before the link and the DLM locks, the order a change below the
	// names takes them in.
	dirs, unlock, code := wfs.lockResolved(func(dirs []util.FullPath) func() {
		return wfs.lockDirRename(dirs[0].Child(oldName), dirs[1].Child(newName))
	}, in.NodeId, in.Newdir)
	if code != fuse.OK {
		return code
	}
	defer unlock()
	oldDir, newDir := dirs[0], dirs[1]
	oldPath, newPath := oldDir.Child(oldName), newDir.Child(newName)
	if parents := wfs.parents.Load(); parents.refusesChange(oldPath) || parents.refusesChange(newPath) {
		return fuse.EACCES
	}

	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	if code := wfs.mayMakeNameIn(ctx, in.Newdir, newDir); code != fuse.OK {
		return code
	}
	// RENAME_NOREPLACE is the filer's check, under its locks; a filer that
	// does not make it would replace the target, so nothing is sent while there
	// is one. A filer that cannot be asked is not one without the check: EINVAL
	// would send the caller to a lookup-then-rename fallback.
	if in.Flags == RenameNoReplace {
		if checks, err := wfs.everyFilerChecksNoReplace(ctx); err != nil {
			glog.V(0).Infof("Rename %s => %s: read the filer's capabilities: %v", oldPath, newPath, err)
			return fuse.EIO
		} else if !checks {
			return fuse.EINVAL
		}
	}
	oldEntry, _, status := wfs.maybeLoadEntry(ctx, oldPath)
	if status != fuse.OK {
		return status
	}

	// POSIX: enforce sticky bit on the source directory.
	if oldDirEntry, _, dirCode := wfs.maybeLoadEntry(ctx, oldDir); dirCode != fuse.OK {
		return dirCode
	} else if oldDirEntry != nil && oldDirEntry.Attributes != nil {
		targetUid := uint32(0)
		if oldEntry != nil && oldEntry.Attributes != nil {
			targetUid = oldEntry.Attributes.Uid
		}
		if code := checkStickyBit(oldDirEntry.Attributes.FileMode, oldDirEntry.Attributes.Uid, targetUid, in.Uid); code != fuse.OK {
			return code
		}
	}

	var newEntry *filer_pb.Entry
	if in.Flags != RenameNoReplace {
		if loaded, _, newStatus := wfs.maybeLoadEntry(ctx, newPath); newStatus == fuse.OK {
			newEntry = loaded
		} else if newStatus != fuse.ENOENT {
			return newStatus
		}
	}
	// Replacing a hard link lowers its count, as Unlink does: take the same
	// lock, and the count again under it. A name that holds another hard link
	// by then takes that one's lock, a few times at most: a name that keeps
	// changing goes on without it, and its count is then not known.
	firstEntry, linkLocked := newEntry, false
	for pass := 0; pass < 3 && len(newEntry.GetHardLinkId()) > 0; pass++ {
		hlKey := string(newEntry.HardLinkId)
		lock := wfs.hardLinkLockTable.AcquireLock("rename", hlKey, util.ExclusiveLock)
		fresh, _, freshCode := wfs.maybeLoadEntry(ctx, newPath)
		if freshCode != fuse.OK && freshCode != fuse.ENOENT {
			wfs.hardLinkLockTable.ReleaseLock(hlKey, lock)
			return freshCode
		}
		if freshCode == fuse.ENOENT {
			fresh = nil
		}
		if string(fresh.GetHardLinkId()) == hlKey {
			defer wfs.hardLinkLockTable.ReleaseLock(hlKey, lock)
			newEntry = fresh
			linkLocked = true
			break
		}
		wfs.hardLinkLockTable.ReleaseLock(hlKey, lock)
		newEntry = fresh
	}

	// POSIX: enforce sticky bit on the destination directory when replacing an
	// existing entry, also the one the name held at the first read: a reread
	// that finds the name empty does not mean the filer will.
	if firstEntry != nil || newEntry != nil {
		if newDirEntry, _, dirCode := wfs.maybeLoadEntry(ctx, newDir); dirCode != fuse.OK {
			return dirCode
		} else if newDirEntry != nil && newDirEntry.Attributes != nil {
			for _, target := range []*filer_pb.Entry{firstEntry, newEntry} {
				if target == nil {
					continue
				}
				targetUid := uint32(0)
				if target.Attributes != nil {
					targetUid = target.Attributes.Uid
				}
				if code := checkStickyBit(newDirEntry.Attributes.FileMode, newDirEntry.Attributes.Uid, targetUid, in.Uid); code != fuse.OK {
					return code
				}
			}
		}
	}

	// The filer takes a directory for empty while a new file in it is only here.
	if oldEntry.GetIsDirectory() && newEntry.GetIsDirectory() && wfs.holdsUnstoredFile(newPath) {
		return fuse.Status(syscall.ENOTEMPTY)
	}

	if wormEnforced, _ := wfs.wormEnforcedForEntry(oldPath, oldEntry); wormEnforced {
		return fuse.EPERM
	}
	if newEntry != nil {
		if wormEnforced, _ := wfs.wormEnforcedForEntry(newPath, newEntry); wormEnforced {
			return fuse.EPERM
		}
	}

	// The filer refuses these. EXDEV has mv copy the file instead, which it
	// should not do with a whole bucket.
	isBucket := string(oldDir) == wfs.option.FilerBucketsPath && oldEntry.IsDirectory && !strings.HasPrefix(oldName, ".")
	if !isBucket && wfs.inDifferentBuckets(oldDir, newDir) {
		return fuse.Status(syscall.EXDEV)
	}

	glog.V(4).Infof("dir Rename %s => %s", oldPath, newPath)

	// Refuse locally. Skipping hydration and still sending the RPC would let a
	// peer swap the directory for a regular file first.
	if wfs.option.SSES3Incremental && in.Flags == RenameEmptyFlag && oldEntry.GetIsDirectory() && newEntry != nil && !newEntry.IsDirectory {
		return fuse.ENOTDIR
	}

	// Acquire DLM locks on both old and new paths to prevent another mount
	// from opening either path for writing during the rename. Lock in
	// sorted order to prevent deadlocks when two mounts rename in opposite
	// directions (A→B vs B→A).
	//
	// Skip the old-path lock if this mount already holds it via an open
	// file handle (otherwise we'd deadlock trying to re-acquire our own lock).
	// Acquiring before the handle marks below keeps a lock failure from
	// leaving source handles flagged for a rename that never happened.
	var heldLocks []*cluster.LiveLock
	var newPathLock *cluster.LiveLock
	if wfs.lockClient != nil {
		// A handle open on the target holds its lock; claiming it up front
		// keeps the path locked through the rename (its close would otherwise
		// release it mid-flight) without waiting on our own ownership.
		var newPathLockFh *FileHandle
		defer func() {
			for _, l := range heldLocks {
				l.Stop()
			}
			if newPathLock != nil {
				// Never adopted by a migrated handle — return it to the
				// handle it came from if that is still open.
				if newPathLockFh != nil {
					if cur, ok := wfs.fhMap.FindFileHandle(newPathLockFh.inode); ok && cur == newPathLockFh {
						lk := wfs.fhLockTable.AcquireLock("renameDLM", cur.fh, util.ExclusiveLock)
						if cur.giveLockLocked(newPathLock) {
							newPathLock = nil
						}
						wfs.fhLockTable.ReleaseLock(cur.fh, lk)
					}
				}
				if newPathLock != nil {
					newPathLock.Stop()
				}
			}
		}()
		owner := fmt.Sprintf("mount-%d", wfs.signature)

		// Check if the source file handle already holds a DLM lock on oldPath
		oldPathAlreadyLocked := false
		sourceInode, sourceMapped := wfs.inodeToPath.GetInode(oldPath)
		if !sourceMapped && oldEntry != nil && oldEntry.Attributes != nil {
			sourceInode = oldEntry.Attributes.Inode
		}
		if sourceInode != 0 {
			if fh, ok := wfs.fhMap.FindFileHandle(sourceInode); ok {
				lk := wfs.fhLockTable.AcquireLock("renameDLM", fh.fh, util.ExclusiveLock)
				oldPathAlreadyLocked = fh.dlmLock.Load() != nil
				wfs.fhLockTable.ReleaseLock(fh.fh, lk)
			}
		}
		targetInode, targetMapped := wfs.inodeToPath.GetInode(newPath)
		if !targetMapped && newEntry != nil && newEntry.Attributes != nil {
			targetInode = newEntry.Attributes.Inode
		}
		if targetInode != 0 && targetInode != sourceInode {
			if targetFh, ok := wfs.fhMap.FindFileHandle(targetInode); ok {
				targetFhLock := wfs.fhLockTable.AcquireLock("renameDLM", targetFh.fh, util.ExclusiveLock)
				if newPathLock = targetFh.dlmLock.Swap(nil); newPathLock != nil {
					newPathLockFh = targetFh
				}
				wfs.fhLockTable.ReleaseLock(targetFh.fh, targetFhLock)
			}
		}

		// Determine which paths need new DLM locks
		pathsToLock := []string{}
		if newPathLock == nil {
			pathsToLock = append(pathsToLock, string(newPath))
		}
		if !oldPathAlreadyLocked && string(oldPath) != string(newPath) {
			pathsToLock = append(pathsToLock, string(oldPath))
		}
		// Sort for consistent lock ordering
		if len(pathsToLock) == 2 && pathsToLock[0] > pathsToLock[1] {
			pathsToLock[0], pathsToLock[1] = pathsToLock[1], pathsToLock[0]
		}

		for _, p := range pathsToLock {
			dlmLock := wfs.lockClient.NewBlockingLongLivedLock(p, owner, lock_manager.LiveLockTTL)
			if dlmLock == nil {
				return fuse.Status(syscall.EAGAIN)
			}
			if p == string(newPath) {
				newPathLock = dlmLock
			} else {
				heldLocks = append(heldLocks, dlmLock)
			}
		}
		glog.V(1).Infof("DLM locks acquired for rename %s => %s (oldPathAlreadyLocked=%v)", oldPath, newPath, oldPathAlreadyLocked)
	}

	// Ensure the source file's metadata exists on the filer before renaming.
	// Two cases can leave the entry only in the local cache:
	//   1. deferFilerCreate=true — file handle still open, dirtyMetadata set.
	//   2. writebackCache — close() triggered async flush, handle released.
	// The filer rename will fail with ENOENT unless we flush/wait first.
	sourceInode, sourceMapped := wfs.inodeToPath.GetInode(oldPath)
	var mappedSourceInode uint64
	if sourceMapped {
		mappedSourceInode = sourceInode
		// A final release must see the moved placeholder before rollback.
		if wfs.option.SSES3CSIWrite {
			if fh, ok := wfs.fhMap.FindFileHandle(sourceInode); ok {
				if id, held := wfs.fhMap.hold(fh); held {
					defer wfs.ReleaseHandle(id)
				}
			}
		}
	}
	if sourceMapped {
		// Case 1: handle still open with deferred metadata, or with staged
		// SSE-S3 writes conditioned on the revision the rename replaces —
		// flush synchronously BEFORE any async flush interference.
		if fh, ok := wfs.fhMap.FindFileHandle(sourceInode); ok && (fh.dirtyMetadata.Load() || fh.hasDirtySSEStage()) {
			glog.V(4).Infof("dir Rename %s: flushing deferred metadata before rename", oldPath)
			// Prerequisite for the rename, so it must complete: non-cancellable
			// context and no commit deadline.
			if flushStatus := wfs.doFlush(context.Background(), fh, oldEntry.Attributes.Uid, oldEntry.Attributes.Gid, false, 0); flushStatus != fuse.OK {
				glog.Warningf("dir Rename %s: flush before rename failed: %v", oldPath, flushStatus)
				if flushStatus == fuse.EIO {
					if left, _ := wfs.leftName(ctx, fh, oldPath); left {
						// Another client has renamed or removed the file. The event
						// that says so is not waited for: it may need the kernel's
						// lock on the directory, which this request holds.
						wfs.inodeToPath.NoteChanged(oldPath)
						return fuse.ENOENT
					}
				}
				return flushStatus
			}
		}
		// Case 2: handle already released, async flush may be in flight. It
		// publishes under the old name before the rename takes the locks
		// below, which a later flush waits for.
		wfs.waitForPendingAsyncFlush(context.Background(), sourceInode)
	} else if oldEntry != nil && oldEntry.Attributes != nil && oldEntry.Attributes.Inode != 0 {
		// GetInode failed (Forget already removed the mapping), but the
		// entry's stored inode can still identify pending async flushes.
		sourceInode = oldEntry.Attributes.Inode
		wfs.waitForPendingAsyncFlush(context.Background(), sourceInode)
	}

	// A directory takes along what the filer holds below it: a file this mount
	// has created there and not published yet, or is publishing, would be left
	// under the old name. Those go first, and their names wait for the rename.
	var below []util.FullPath
	if oldEntry != nil && oldEntry.IsDirectory {
		var flushStatus fuse.Status
		if below, flushStatus = wfs.publishHandlesBelow(oldPath); flushStatus != fuse.OK {
			return flushStatus
		}
	}

	// Replacing the destination deletes what it held, so a handle still open
	// on that entry has to stop writing the name back, exactly as an unlink
	// makes it. Windows is where this bites: the close carrying the flush runs
	// after the application's CloseHandle returned, so the flush can land on
	// top of what the rename just put there.
	var replacedInode uint64
	if in.Flags == RenameEmptyFlag {
		targetInode, targetMapped := wfs.inodeToPath.GetInode(newPath)
		if !targetMapped && newEntry != nil && newEntry.Attributes != nil {
			// Forget dropped the mapping, but the entry's stored inode still
			// names the handle, the way the source side falls back.
			targetInode = newEntry.Attributes.Inode
		}
		if targetInode != 0 && targetInode != sourceInode {
			// A flush already queued belongs to the destination as it stands.
			// The mark waits for the rename to go through: a flush skipped as
			// replaced before a rename the filer then refused loses its
			// writes, and a close takes the handle with it.
			wfs.waitForPendingAsyncFlush(context.Background(), targetInode)
			replacedInode = targetInode
		}
	}
	// A replaced hard link lives on under its other names. Read without its
	// lock, a count of one may have grown since.
	countUnknown := len(newEntry.GetHardLinkId()) > 0 && !linkLocked
	replacedLink := replacedInode != 0 && newEntry.GetAttributes() != nil && (newEntry.HardLinkCounter > 1 || countUnknown)

	// update remote filer
	request := &filer_pb.StreamRenameEntryRequest{
		OldDirectory:       string(oldDir),
		OldName:            oldName,
		NewDirectory:       string(newDir),
		NewName:            newName,
		Signatures:         []int32{wfs.signature},
		FailIfTargetExists: in.Flags == RenameNoReplace,
	}

	// This mount's own flushes and attribute changes of either name wait for
	// the rename: written while the filer moves the entry, one of the two
	// fails (TiKV refuses the later commit). The locks cover the local move
	// too, so a waiter then publishes under the name the rename left. Taken
	// after the drains above, which wait for flushes that take them.
	var failed fuse.Status
	var movedTsNs int64
	err := func() error {
		defer wfs.lockRenamePublication(oldPath, newPath, below...)()
		if replacedInode != 0 && wfs.option.SSES3Incremental {
			_, unlock, target := wfs.lockHandleForDelete(replacedInode)
			err := target.materializeBeforeDelete(ctx)
			unlock()
			if err != nil {
				failed = csiEncryptedWriteError(err)
				return err
			}
		}
		source := wfs.renameSource(oldPath, mappedSourceInode, oldEntry)
		left := replacedInode != 0 && wfs.leftBeforeRename(ctx, replacedInode, newPath)
		var err error
		movedTsNs, err = wfs.doRename(context.Background(), request, oldPath, newPath, source, mappedSourceInode, &newPathLock)
		if err == nil && replacedInode != 0 && !left {
			// Under the publication locks: a flush of the destination that
			// waited for the rename sees the mark, or its new name, and leaves
			// the new content alone; after a refused rename it publishes.
			_, unlock, replaced := wfs.lockHandleForDelete(replacedInode)
			livesOn := replacedLink && wfs.keepOtherName(replaced, newPath, newEntry.HardLinkId) ||
				wfs.leaveLastName(replaced, replaced.hardLinkIdIn(newEntry))
			unlock()
			if !livesOn {
				wfs.markHandleDeleted(replacedInode)
			}
		}
		// Also under the locks, so a flush of the source that waited for
		// them reads the mark this rename left. A refusal moved nothing and
		// leaves it as it was.
		if err == nil || errors.Is(err, errRenameNotChecked) {
			wfs.fhMap.MarkInodeRenamed(sourceInode, false)
		} else if failed = renameRefusal(err, request); failed == fuse.EIO {
			// A transport error or a lost reply: the rename may have run.
			wfs.fhMap.MarkInodeRenamed(sourceInode, true)
		} else if failed == fuse.ENOENT {
			// The event that takes the name away is still to come.
			wfs.inodeToPath.NoteChanged(oldPath)
		}
		return err
	}()
	if err != nil {
		glog.V(0).Infof("Rename %s => %s: %v", oldPath, newPath, err)
	}
	if err != nil && !errors.Is(err, errRenameNotChecked) {
		return failed
	}
	wfs.followLockedFiles(oldPath)
	if replacedLink {
		removed := newEntry
		if countUnknown {
			// The other names are read again, not counted down.
			removed = proto.Clone(newEntry).(*filer_pb.Entry)
			removed.HardLinkCounter = 0
		}
		// Read after the rename, the other names are not older than it.
		wfs.refreshOtherNames(ctx, replacedInode, removed, movedTsNs, newPath, false)
	}
	wfs.inodeToPath.TouchDirectory(oldDir)
	wfs.inodeToPath.TouchDirectory(newDir)
	wfs.touchDirMtimeCtimeBest(oldDir)
	if oldDir != newDir {
		wfs.touchDirMtimeCtimeBest(newDir)
		// Adjust subdirectory counts when moving a directory across parents.
		if oldEntry != nil && oldEntry.IsDirectory {
			wfs.inodeToPath.AdjustSubdirCount(oldDir, -1)
			wfs.inodeToPath.AdjustSubdirCount(newDir, 1)
		}
	}
	if oldEntry != nil && oldEntry.IsDirectory && wfs.dirTimes != nil {
		wfs.dirTimes.moved(oldPath, newPath)
	}
	if err != nil {
		// errRenameNotChecked: the rename ran, so EINVAL would say nothing
		// happened.
		return fuse.EIO
	}

	return fuse.OK

}

// renameRefusal maps the filer's refusal of request to its status, or to EIO
// when err is not one: the rename may have run. A refusal names the path it
// is about, and transport errors quote both paths, so words count only after
// that path, and only when neither path holds them. Error strings are matched
// instead of raw errno to stay portable across platforms (errno values differ
// between Linux and macOS). Only a missing entry is ENOENT, known by the
// filer's sentinel or its text: a store error can say "not found" on its own
// (TiKV's "region not found for key"), and rename(2) callers take ENOENT for a
// source that is gone.
func renameRefusal(err error, request *filer_pb.StreamRenameEntryRequest) fuse.Status {
	if errors.Is(err, ErrStreamTransport) {
		return fuse.EIO
	}
	msg := err.Error()
	source := request.OldDirectory + "/" + request.OldName // as the filer names it
	target := string(util.NewFullPath(request.NewDirectory, request.NewName))
	said := func(words string) bool {
		return strings.Contains(msg, words) && !strings.Contains(source, words) && !strings.Contains(target, words)
	}
	switch {
	case said(target + ": " + filer_pb.ErrEntryAlreadyExists.Error()):
		return fuse.Status(syscall.EEXIST) // RENAME_NOREPLACE onto an existing name
	case said(target + ": " + filer_pb.ErrReadOnly.Error()):
		return readOnlyStatus
	case said(target + ": " + filer_pb.ErrEntryNameTooLong.Error()):
		return fuse.Status(syscall.ENAMETOOLONG)
	case errors.Is(err, filer_pb.ErrNotFound), said(filer_pb.ErrNotFound.Error()):
		return fuse.Status(syscall.ENOENT)
	case said(target + " is not empty"):
		return fuse.Status(syscall.ENOTEMPTY)
	case said(target + " is not directory"):
		return fuse.ENOTDIR
	case said(target + ": " + constants.ErrMsgOperationNotPermitted):
		return fuse.EPERM // a write-once file is moved or replaced
	}
	return fuse.EIO
}

// lockRenamePublication takes the publication locks of both names, and of the
// open files below a renamed directory, in path order, so two renames cannot
// deadlock, and returns the func that releases them.
func (wfs *WFS) lockRenamePublication(oldPath, newPath util.FullPath, below ...util.FullPath) func() {
	paths := append([]util.FullPath{oldPath, newPath}, below...)
	slices.Sort(paths)
	paths = slices.Compact(paths)
	unlocks := make([]func(), len(paths))
	for i, path := range paths {
		unlocks[i] = wfs.lockMetadataPublication(path)
	}
	return func() {
		for i := len(unlocks) - 1; i >= 0; i-- {
			unlocks[i]()
		}
	}
}

// publishHandlesBelow publishes deferred creates and staged SSE writes below
// dir and waits for their queued flushes, as Rename does for a file it moves.
// It returns the names of the handles below dir, for the rename to hold.
func (wfs *WFS) publishHandlesBelow(dir util.FullPath) ([]util.FullPath, fuse.Status) {
	wfs.fhMap.RLock()
	handles := make([]*FileHandle, 0, len(wfs.fhMap.inode2fh))
	for _, fh := range wfs.fhMap.inode2fh {
		handles = append(handles, fh)
	}
	wfs.fhMap.RUnlock()

	var below []util.FullPath
	for _, fh := range handles {
		path := fh.FullPath()
		if !path.IsUnder(dir) {
			continue
		}
		below = append(below, path)
		// A file the filer already holds moves with the directory.
		if wfs.deferredCreatePending(fh) || fh.hasDirtySSEStage() {
			glog.V(4).Infof("dir Rename %s: publishing %s before rename", dir, path)
			if flushStatus := wfs.publishHeld(fh, 0); flushStatus != fuse.OK {
				glog.Warningf("dir Rename %s: flush of %s before rename failed: %v", dir, path, flushStatus)
				return nil, flushStatus
			}
		}
		wfs.waitForPendingAsyncFlush(context.Background(), fh.inode)
	}
	return below, fuse.OK
}

// publishHeld flushes fh for an operation that needs the file on the filer,
// and leaves its owner as it is. The handle is held open across the flush, so
// a release meanwhile leaves it, or its drain, to this one. A handle closed
// before that is left to its queued flush, for the caller to wait for.
func (wfs *WFS) publishHeld(fh *FileHandle, metadataTimeout time.Duration) fuse.Status {
	held, open := wfs.fhMap.hold(fh)
	if !open {
		return fuse.OK
	}
	defer wfs.ReleaseHandle(held)
	return wfs.doFlush(context.Background(), fh, unknownCallerId, unknownCallerId, false, metadataTimeout)
}

// lockDirRename holds the names of a rename, and what is below them, against
// changes made here until the returned func. The filer moves a directory with
// what it has in it: a change that reaches it with the old name later is lost,
// or makes the old directory again. One in progress finishes first, and one
// after it waits and is made under the new name. A deferred create the filer
// does not hold moves only if publishHandlesBelow finds its handle.
func (wfs *WFS) lockDirRename(names ...util.FullPath) func() {
	wfs.dirRenames.Add(1)
	unlock, _ := filer.LockEntryPaths(wfs.dirRenameTable(), "dir Rename", names...)
	return func() {
		unlock()
		wfs.dirRenames.Add(-1)
	}
}

// lockCSIWritePath takes the path and ancestor locks a rename takes, then the
// handle lock. A writer waiting for either may have moved to another
// directory, by a peer rename too, so its path is checked again under both.
func (wfs *WFS) lockCSIWritePath(fh *FileHandle) (func(), fuse.Status) {
	// An unlinked handle's write fails under its own lock. A create of the
	// freed name can hold the path while it waits for this handle's DLM.
	if wfs.handleDeleted(fh) {
		fhActiveLock := wfs.fhLockTable.AcquireLock("sseS3CSIWrite", fh.fh, util.ExclusiveLock)
		return func() { wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock) }, fuse.OK
	}
	for attempt := 0; attempt < 4; attempt++ {
		path := fh.FullPath()
		unlock, _ := filer.LockEntryPaths(wfs.dirRenameTable(), "SSE write", "", path)
		fhActiveLock := wfs.fhLockTable.AcquireLock("sseS3CSIWrite", fh.fh, util.ExclusiveLock)
		if fh.FullPath() == path {
			return func() {
				wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
				unlock()
			}, fuse.OK
		}
		wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
		unlock()
	}
	return nil, fuse.Status(syscall.EAGAIN)
}

// lockCreateDir resolves the directory of a create, or of another change of
// name in it, and holds it, and those above it, against a rename until the
// returned func, as lockDirRename describes. The changes share the locks. A name
// in a made-up directory is refused (see grantedParents).
func (wfs *WFS) lockCreateDir(dirInode uint64, name string) (util.FullPath, func(), fuse.Status) {
	dirs, unlock, st := wfs.lockResolved(func(dirs []util.FullPath) func() {
		unlock, _ := filer.ShareEntryPaths(wfs.dirRenameTable(), "Create", dirs[0].Child(name))
		return unlock
	}, dirInode)
	if st != fuse.OK {
		return "", nil, st
	}
	if name != "" && wfs.parents.Load().refusesChange(dirs[0].Child(name)) {
		unlock()
		return "", nil, fuse.EACCES
	}
	return dirs[0], unlock, fuse.OK
}

// lockResolved has lock hold what it does by the paths of inodes, and returns
// those. An inode that a rename moved while lock waited is resolved again.
func (wfs *WFS) lockResolved(lock func(paths []util.FullPath) func(), inodes ...uint64) ([]util.FullPath, func(), fuse.Status) {
	resolve := func() (paths []util.FullPath, st fuse.Status) {
		for _, inode := range inodes {
			path, st := wfs.inodeToPath.GetPath(inode)
			if st != fuse.OK {
				return nil, wfs.pathlessDirStatus(inode, st)
			}
			paths = append(paths, path)
		}
		return paths, fuse.OK
	}
	for attempt := 0; ; attempt++ {
		paths, st := resolve()
		if st != fuse.OK {
			return nil, nil, st
		}
		unlock := lock(paths)
		if now, _ := resolve(); slices.Equal(now, paths) {
			return paths, unlock, fuse.OK
		}
		unlock()
		if attempt == 3 {
			return nil, nil, fuse.Status(syscall.EAGAIN)
		}
	}
}

// lockNode holds a node whose attributes change, and the directories above it,
// as lockCreateDir does. One without a path here has none to hold.
func (wfs *WFS) lockNode(inode uint64) (unlock func()) {
	for {
		_, unlock, st := wfs.lockCreateDir(inode, "")
		if st == fuse.OK {
			return unlock
		}
		if st != fuse.Status(syscall.EAGAIN) {
			return func() {}
		}
		// Renamed again each time it waited: it has a path all the same.
	}
}

// lockListed is lockNode for a directory being listed. The program can be
// interrupted while it waits for a rename.
func (wfs *WFS) lockListed(ctx context.Context, dirInode uint64) (unlock func(), code fuse.Status) {
	locked := make(chan func())
	go func() {
		unlock := wfs.lockNode(dirInode)
		select {
		case locked <- unlock:
		case <-ctx.Done():
			unlock()
		}
	}()
	select {
	case unlock = <-locked:
		return unlock, fuse.OK
	case <-ctx.Done():
		return nil, fuse.EINTR
	}
}

// renamedMeanwhile is for a name that was not found in the directory dirInode,
// at dir: the filer and the mount do not move what is in a directory at the same
// moment. While this mount renames, it waits for a rename in progress here, and
// only for a create of name besides. It sets dir to where the directory is then,
// and reports whether to look for the name again.
func (wfs *WFS) renamedMeanwhile(ctx context.Context, dirInode uint64, dir *util.FullPath, name string) (again bool, code fuse.Status) {
	was := *dir
	if wfs.dirRenames.Load() > 0 {
		ended := make(chan bool, 1)
		go func() {
			unlock, waited := filer.LockEntryPaths(wfs.dirRenameTable(), "Lookup", "", was.Child(name))
			unlock()
			ended <- waited
		}()
		select {
		case again = <-ended:
		case <-ctx.Done():
			return false, fuse.EINTR
		}
	}
	if now, status := wfs.inodeToPath.GetPath(dirInode); status == fuse.OK && now != was {
		*dir, again = now, true
	}
	return again, fuse.OK
}

// readNode is maybeReadEntry for a request that holds no name. The filer moves
// what a rename here moves before the mount has the new path: a node that is not
// at its path is read again after the rename.
func (wfs *WFS) readNode(ctx context.Context, inode uint64) (path util.FullPath, fh *FileHandle, entry *filer_pb.Entry, status fuse.Status) {
	for try := 0; ; try++ {
		was, _ := wfs.inodeToPath.GetPath(inode)
		path, fh, entry, status = wfs.maybeReadEntry(ctx, inode)
		if status != fuse.ENOENT && status != fuse.Status(syscall.ESTALE) || was == "" || try == 10 {
			return path, fh, entry, status
		}
		again, code := wfs.renamedMeanwhile(ctx, inode, &was, "")
		if code != fuse.OK {
			return "", nil, nil, code
		}
		if !again {
			return path, fh, entry, status
		}
	}
}

func (wfs *WFS) dirRenameTable() *util.LockTable[util.FullPath] {
	wfs.dirRenameOnce.Do(func() { wfs.dirRenameLocks = util.NewLockTable[util.FullPath]() })
	return wfs.dirRenameLocks
}

// deferredCreatePending reports whether the filer has no entry for fh yet. It
// asks under the locks a flush holds, so it waits for a publication in flight
// instead of having the caller start a second flush beside it.
func (wfs *WFS) deferredCreatePending(fh *FileHandle) bool {
	dir, name := fh.FullPath().DirAndName()
	_, _, _, release, err := wfs.lockFlushTarget(fh, "dir Rename", dir, name)
	if err != nil {
		return true // the name keeps changing: the flush reports it
	}
	defer release()
	return fh.dirtyMetadata.Load() && !fh.isDeleted && fh.baseEntry.Load() == nil
}

// holdsUnstoredFile reports whether the filer has no entry yet for a file that
// was made here directly in dir.
func (wfs *WFS) holdsUnstoredFile(dir util.FullPath) bool {
	return slices.ContainsFunc(wfs.unpublishedCreates(), func(fh *FileHandle) bool {
		// Another client may have renamed the directory just now, and the file not followed it yet.
		_, path := wfs.placeInDirectory(fh)
		if path == "" {
			path = fh.FullPath()
		}
		if parent, _ := path.DirAndName(); util.FullPath(parent) != dir || !wfs.deferredCreatePending(fh) {
			return false
		}
		lock := wfs.fhLockTable.AcquireLock("holdsUnstoredFile", fh.fh, util.SharedLock)
		defer wfs.fhLockTable.ReleaseLock(fh.fh, lock)
		return !fh.nameTaken
	})
}

func (wfs *WFS) handleRenameResponse(ctx context.Context, resp *filer_pb.StreamRenameEntryResponse, renameNewPath util.FullPath, renameNewPathLock **cluster.LiveLock) error {
	// comes from filer StreamRenameEntry, can only be create or delete entry

	glog.V(4).Infof("dir Rename %s/%s -> %s/%s", resp.Directory, resp.EventNotification.GetOldEntry().GetName(), resp.EventNotification.GetNewParentPath(), resp.EventNotification.GetNewEntry().GetName())

	if resp.EventNotification.NewEntry != nil {
		if err := wfs.applyLocalMetadataEvent(ctx, metadataEventFromRenameResponse(resp)); err != nil {
			glog.Warningf("rename apply metadata event: %v", err)
			wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(resp.Directory))
			if resp.EventNotification.NewParentPath != "" {
				wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(resp.EventNotification.NewParentPath))
			}
		}

		oldParent, newParent := util.FullPath(resp.Directory), util.FullPath(resp.EventNotification.NewParentPath)
		oldName, newName := resp.EventNotification.OldEntry.Name, resp.EventNotification.NewEntry.Name

		oldPath := oldParent.Child(oldName)
		newPath := newParent.Child(newName)

		wfs.moveRenamedLocally(oldPath, newPath, resp.EventNotification, 0, renameNewPath, renameNewPathLock, resp.TsNs)

	} else if resp.EventNotification.OldEntry != nil {
		// without new entry, only old entry name exists. This is the second step to delete old entry
		if err := wfs.applyLocalMetadataEvent(ctx, metadataEventFromRenameResponse(resp)); err != nil {
			glog.Warningf("rename apply delete event: %v", err)
			wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(resp.Directory))
		}
	}

	return nil

}

// moveRenamedLocally moves the mount's own state of a renamed file from oldPath
// to newPath: the inode's path, and an open handle's name, remembered path and
// DLM lock, and the note a late rename left it under. fileInode, when not 0, is
// the file's inode: a name the table maps to another file is left alone. tsNs
// is the rename's log position.
func (wfs *WFS) moveRenamedLocally(oldPath, newPath util.FullPath, event *filer_pb.EventNotification, fileInode uint64, renameNewPath util.FullPath, renameNewPathLock **cluster.LiveLock, tsNs int64) {
	stored := event.GetNewEntry()
	wfs.inodeToPath.CatchUp(oldPath, wfs.hardLinkInode(stored.GetAttributes().GetInode(), stored.GetHardLinkId()))
	// Noted before the new name leads to the file: the late event of an earlier
	// one there finds it from then on.
	stamp := stored.GetCommitTsNs()
	var stamped *FileHandle
	var stampBefore int64
	if inode, found := wfs.inodeToPath.GetInode(oldPath); found && (fileInode == 0 || inode == fileInode) {
		wfs.inodeToPath.NoteStored(inode, stored.GetAttributes().GetInode(), stamp)
		if fh, open := wfs.fhMap.FindFileHandle(inode); open {
			stamped, stampBefore = fh, fh.renamedTsNs.Swap(stamp)
		}
	}
	if stored.GetIsDirectory() {
		wfs.noteDirRename(oldPath, newPath, tsNs)
	}
	wfs.movePeerDirTime(oldPath, newPath)
	sourceInode, targetInode := wfs.inodeToPath.MovePath(oldPath, newPath, fileInode)
	// Without the file's inode only the move tells which file was renamed, and
	// the name can have changed hands since it was looked up. A forgotten inode
	// moves without being reported, so only another one counts.
	if stamped != nil && fileInode == 0 && sourceInode != 0 && sourceInode != stamped.inode {
		stamped.renamedTsNs.CompareAndSwap(stamp, stampBefore)
	}
	if sourceInode != 0 {
		fh, foundFh := wfs.fhMap.FindFileHandle(sourceInode)
		if foundFh {
			_, newName := newPath.DirAndName()
			if wfs.option.SSES3CSIWrite {
				lock := wfs.fhLockTable.AcquireLock("renameSSECreate", fh.fh, util.ExclusiveLock)
				fh.moveSSECreateLocked(oldPath, newPath, event)
				wfs.fhLockTable.ReleaseLock(fh.fh, lock)
			}
			isNoted := wfs.fhMap.IsRenamedTo(fh)
			var kept *FileHandle
			if isNoted {
				kept, _ = wfs.destinationNoteKept(newPath, fh, tsNs)
			}
			noteLock := wfs.fhLockTable.AcquireLock("renameNote", fh.fh, util.ExclusiveLock)
			// A peer's later rename the subscriber applied since MovePath
			// took the handle further.
			moves := tsNs == 0 || fh.followedRename.tsNs <= tsNs
			notes := isNoted && fh.followedRename.tsNs <= tsNs
			// A file a later rename brought to the name keeps its note there,
			// and this one stays where its note is.
			if notes && !wfs.fhMap.SetRenamedTo(newPath, fh, tsNs, kept) {
				moves, notes = false, false
			}
			if moves {
				if entry := fh.GetEntry(); entry != nil {
					entry.Name = newName
				}
				// Keep the saved handle path current so any flush fallback
				// after Forget uses the post-rename location, not the old one.
				fh.RememberPath(newPath)
				// Writeback mounts skip their own rename event, so the
				// subscriber never re-tracks this handle.
				wfs.readAuth.TrackHandle(newPath, fh)
			}
			if notes {
				fh.followedRename = followedRename{to: newPath, tsNs: tsNs}
			}
			wfs.fhLockTable.ReleaseLock(fh.fh, noteLock)

			// Migrate the DLM lock from old path to new path so the
			// lock key matches the current file location. Hold the
			// fhLockTable to prevent ReleaseHandle from concurrently
			// stopping the lock during migration. Acquire before
			// releasing: a failed migration keeps the old lock rather
			// than leaving the handle unlocked.
			if wfs.lockClient != nil && oldPath != newPath {
				fhActiveLock := wfs.fhLockTable.AcquireLock("renameDLM", fh.fh, util.ExclusiveLock)
				// A write open that found the file at newPath already has locked it there.
				if oldLock := fh.dlmLock.Load(); oldLock != nil && oldLock.Key() != string(newPath) {
					var newLock *cluster.LiveLock
					if newPath == renameNewPath && renameNewPathLock != nil && *renameNewPathLock != nil {
						// The rename already holds a lock on the target;
						// adopt it — re-acquiring our own lock would block
						// until this handle is released.
						newLock = *renameNewPathLock
						*renameNewPathLock = nil
					} else {
						owner := fmt.Sprintf("mount-%d", wfs.signature)
						newLock = wfs.lockClient.NewBlockingLongLivedLock(
							string(newPath), owner, lock_manager.LiveLockTTL,
						)
					}
					if newLock != nil {
						oldLock.Stop()
						fh.dlmLock.Store(newLock)
						glog.V(1).Infof("DLM lock migrated from %s to %s", oldPath, newPath)
					} else {
						glog.Warningf("DLM lock migration to %s failed; keeping lock on %s", newPath, oldPath)
					}
				}
				wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
			}
		}
		// invalidate attr and data
		// wfs.fuseServer.InodeNotify(sourceInode, 0, -1)
		if stored.GetIsDirectory() {
			// A change that another client made in it before can have its event
			// still to come. That has the old name, where nothing is found any
			// more, and the kernel would keep the listing from before the change.
			// Not waited for: the rename may hold up a listing that is being read.
			go wfs.invalidateKernelListingsOf(wfs.inodeToPath.InodesOf(newPath))
		}
	}
	if targetInode != 0 {
		// invalidate attr and data
		// wfs.fuseServer.InodeNotify(targetInode, 0, -1)
	}
	// A file a late rename left reachable only by its note is not the one the
	// name leads to here, so MovePath left its handle on the vacated name.
	if noted := wfs.fhMap.FindRenamedTo(oldPath); noted != nil && noted.inode != sourceInode {
		renamed := meta_cache.EntryInvalidation{Path: oldPath, RenamedTo: newPath, TsNs: tsNs, HardLinkId: event.GetNewEntry().GetHardLinkId()}
		if attributes := event.GetNewEntry().GetAttributes(); attributes != nil {
			renamed.Inode, renamed.Crtime = attributes.Inode, attributes.Crtime
		}
		kept, later := wfs.destinationNoteKept(newPath, noted, tsNs)
		lock := wfs.fhLockTable.AcquireLock("renameNoted", noted.fh, util.ExclusiveLock)
		noted.entryLock.Lock()
		followed := false
		if !later && wfs.followedOnlyTo(noted, oldPath, tsNs) && noted.holdsFileOf(renamed) {
			if followed = wfs.fhMap.SetRenamedTo(newPath, noted, tsNs, kept); followed {
				wfs.followRename(noted, newPath, tsNs)
			}
		}
		noted.entryLock.Unlock()
		wfs.fhLockTable.ReleaseLock(noted.fh, lock)
		// The subscriber may have applied a peer's rename from the new name
		// before the note was there to lead it to the handle.
		if followed {
			wfs.catchUpNotedHandle(noted, newPath, tsNs, renamed.FileInode())
		}
	}
}

// destinationNoteKept returns another handle that keeps its note at name
// against the rename at tsNs that brings fh's file there, or nil: one that has
// no other way to its file, as a peer may have moved that file on before this
// rename and the event is still to come, or one a later rename brought there
// (later). Neither tells that this rename's file is gone.
func (wfs *WFS) destinationNoteKept(name util.FullPath, fh *FileHandle, tsNs int64) (kept *FileHandle, later bool) {
	held := wfs.fhMap.FindRenamedTo(name)
	if held == nil || held == fh {
		return nil, false
	}
	lock := wfs.fhLockTable.AcquireLock("renameNoteHeld", held.fh, util.SharedLock)
	defer wfs.fhLockTable.ReleaseLock(held.fh, lock)
	later = held.followedRename.to == name && held.followedRename.tsNs > tsNs
	if later || wfs.followedOnlyTo(held, name, tsNs) {
		return held, later
	}
	return nil, false
}

// catchUpNotedHandle follows the renames the cache recorded from name after
// tsNs, to where the cache has the handle's file now. The cache keeps only the
// latest removal at a name, and not the creation time of the file it removed:
// a delete on the way, or another file at the end, leaves the handle as it is.
func (wfs *WFS) catchUpNotedHandle(fh *FileHandle, name util.FullPath, tsNs int64, fileInode uint64) {
	path, after := name, tsNs
	for {
		removal, removed := wfs.metaCache.RemovedSince(context.Background(), path, after+1)
		if !removed {
			break
		}
		if removal.RenamedTo == "" || removal.FileInode() != fileInode {
			return
		}
		path, after = removal.RenamedTo, removal.TsNs
	}
	if path == name {
		return
	}
	entry, _, err := wfs.metaCache.FindEntry(context.Background(), path)
	if err != nil || entry == nil {
		return
	}
	caught := meta_cache.EntryInvalidation{Path: name, RenamedTo: path, TsNs: after, Inode: entry.Attr.Inode, Crtime: entry.Attr.Crtime.Unix(), HardLinkId: entry.HardLinkId}
	if wfs.fhMap.FindRenamedTo(name) != fh || !fh.holdsFileOf(caught) {
		return
	}
	wfs.followFromTakenName(caught)
	// The subscriber may have applied a rename from path before the handle was
	// there to be found.
	if wfs.fhMap.FindRenamedTo(path) == fh {
		wfs.catchUpMovedHandle(path, fh.inode, fileInode, after)
	}
}
