package filer

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// Replay applies the delete and the insert of a move as separate,
// non-transactional store calls, so retrying it after a partial failure is not
// atomic; both operations are idempotent and the timestamp check tolerates
// re-delivery. A change of the entry in place is one store call, see
// updateExistingEntry.
//
// A replayed event can be older than local state: a peer resuming from a
// stale offset replays everything since the offset, and two writes through
// different filers race within the replication lag. Apply each path's change
// only when no newer local change is recorded, so a late event cannot revert
// an entry.
//
// Ordering uses the commit timestamp stamped on each entry (meta_path_ts.go),
// which is not client-controllable the way entry mtime is — a mounted client
// can set mtime into the future, and a rename keeps the source file's mtime on
// the destination entry. Entries written before stamping existed fall back to
// their mtime. The stamp of a peer's delete is kept in memory until no peer can
// bring what is older (meta_replay_deletes.go).
//
// The check and the mutation run under the same per-path entry lock the
// filer server's local writes hold, so they cannot be split by a concurrent
// local update or by another peer's replay.
func (f *Filer) Replay(resp *filer_pb.SubscribeMetadataResponse) error {
	return f.replay("", resp, nil)
}

// handOnFunc adds an event to the log that clients follow and returns its
// position there.
type handOnFunc func(event *filer_pb.SubscribeMetadataResponse) (tsNs int64, err error)

// replay is Replay of an event from the log of peer. handOn, if not nil, gets what is taken of the event, while no
// write here can come in between.
func (f *Filer) replay(peer pb.ServerAddress, resp *filer_pb.SubscribeMetadataResponse, handOn handOnFunc) (err error) {
	inBucket := util.FullPath(resp.Directory)
	inBucketLog := f.bucketLogHas(inBucket, eventMutationTsNs(resp))
	if inBucketLog && handOn == nil {
		return nil
	}
	if !filer_pb.HasCleanPaths(resp) {
		glog.V(0).Infof("leave out a change of %q in %q, whose path has no such spelling here", filer_pb.MetadataEventTargetFullPath(resp), resp.Directory)
		return nil
	}
	message := resp.EventNotification
	dir := resp.Directory
	if message.NewParentPath != "" {
		dir = message.NewParentPath
	}
	var oldPath, newPath util.FullPath
	if message.OldEntry != nil {
		oldPath = util.NewFullPath(resp.Directory, message.OldEntry.Name)
	}
	if message.NewEntry != nil {
		newPath = util.NewFullPath(dir, message.NewEntry.Name)
	}
	ctx := context.Background()
	mutationTsNs := eventMutationTsNs(resp)

	if oldPath != "" && oldPath != newPath {
		defer func() { // once the paths are unlocked
			if err == nil {
				err = f.dropKeptFolders(ctx, util.FullPath(resp.Directory), mutationTsNs)
			}
		}()
	}
	unlock := f.lockReplayPaths(oldPath, newPath)
	defer unlock()

	if handOn != nil {
		taken, err := f.notReplaced(ctx, peer, resp)
		if err != nil {
			return err
		}
		if taken != nil {
			tsNs, err := handOn(taken)
			if err != nil {
				return err
			}
			resp.TsNs = tsNs
			if taken.EventNotification.OldEntry != nil {
				handOn = nil // what is below a folder goes with it
			}
		}
		if inBucketLog {
			return nil
		}
	}
	defer func() {
		if err != nil && f.followsBucketLog(inBucket) { // became a copy meanwhile
			err = nil
		}
	}()

	samePath := oldPath != "" && oldPath == newPath
	if samePath {
		newer, err := f.replayedEntryBlocked(ctx, peer, oldPath, mutationTsNs)
		if err != nil || newer {
			return err
		}
		newEntry := FromPbEntry(dir, message.NewEntry)
		newEntry.CommitTsNs = mutationTsNs
		glog.V(4).Infof("updating %v", newPath)
		return f.updateExistingEntry(ctx, peer, oldPath, newEntry)
	}

	if message.NewEntry == nil && IsReplacedByRename(message.OldEntry) {
		return nil // the event of the rename follows, and puts the new file there
	}

	// A renamed file gets its new name before it loses the old one, so that a
	// reader finds it under one of them. A hard link has to lose the old one
	// first: its names are counted.
	renamed := message.OldEntry != nil && message.NewEntry != nil
	newNameFirst := renamed && !message.OldEntry.IsDirectory && len(message.NewEntry.HardLinkId) == 0
	if newNameFirst {
		if err := f.replayNewEntry(ctx, peer, newPath, message.NewEntry, mutationTsNs, true); err != nil {
			return err
		}
	}

	if message.OldEntry != nil {
		emptyOnPeer := f.isEmptyFolderDelete(resp)
		f.noteReplayedDelete(peer, oldPath, message.OldEntry.IsDirectory && !emptyOnPeer, mutationTsNs)
		newer, err := f.replayBlockedByLocal(ctx, oldPath, mutationTsNs)
		if err != nil {
			return err
		}
		if !newer {
			// A directory delete on the origin removed the whole subtree, but
			// only the directory's own key replicates. Sweep local children the
			// origin never listed, or they orphan under a missing parent.
			keepDir := false
			if emptyOnPeer {
				var err error
				if keepDir, err = f.keepFolderInUse(ctx, oldPath, mutationTsNs); err != nil {
					return err
				}
			} else if message.OldEntry.IsDirectory {
				var err error
				keepDir, err = f.deleteReplayedFolderChildren(ctx, oldPath, message, mutationTsNs, resp.TsNs, handOn)
				if err != nil {
					return err
				}
			}
			if !keepDir {
				glog.V(4).Infof("deleting %v", oldPath)
				if err := f.Store.DeleteEntry(ctx, oldPath); err != nil {
					return err
				}
			}
		}
	}

	if message.NewEntry == nil || newNameFirst {
		return nil
	}
	return f.replayNewEntry(ctx, peer, newPath, message.NewEntry, mutationTsNs, renamed)
}

// noteReplayedDelete records a delete, by which older changes of other peers are
// left out.
func (f *Filer) noteReplayedDelete(by pb.ServerAddress, path util.FullPath, withChildren bool, tsNs int64) {
	var throughTsNs int64
	if f.MetaAggregator != nil {
		throughTsNs = f.MetaAggregator.ReplayedThroughTsNs()
	}
	f.replayedDeletes.add(by, path, withChildren, tsNs, throughTsNs)
}

// isEmptyFolderDelete reports whether a peer deleted a folder that was empty
// there. What is below it here is not part of that delete. A bucket is left out:
// its data goes with its collection. So is a copy of a bucket, which takes its
// entries from the log of the bucket.
func (f *Filer) isEmptyFolderDelete(event *filer_pb.SubscribeMetadataResponse) bool {
	message := event.EventNotification
	return message.NewEntry == nil && IsEmptyFolderDelete(message.OldEntry) &&
		!f.IsBucket(FromPbEntry(event.Directory, message.OldEntry)) && !f.followsBucketLog(util.FullPath(event.Directory))
}

// keepFolderInUse reports whether the folder at dir, which a peer deleted at tsNs
// as empty, stays because it holds something here. The peers have to make it
// again, or they would not list what is in there: it is logged as a new folder,
// without the object that was deleted with it. The caller has dir locked.
func (f *Filer) keepFolderInUse(ctx context.Context, dir util.FullPath, tsNs int64) (kept bool, err error) {
	inUse, err := f.holdsEntry(ctx, dir)
	if err != nil || !inUse {
		return false, err
	}
	folder, err := f.Store.FindEntry(ctx, dir)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	entry := folder.ToProtoEntry()
	if entry.IsDirectoryKeyObject() {
		entry.ClearDirectoryKeyObject()
		entry.RemoteEntry, entry.WormEnforcedAtTsNs = nil, 0
		entry.HardLinkId, entry.HardLinkCounter = nil, 0
	}
	parent, _ := dir.DirAndName()
	plain := FromPbEntry(parent, entry)
	plain.CommitTsNs = keptFolderTsNs(tsNs)
	if err := f.UpdateEntry(ctx, folder, plain, true); err != nil {
		return false, fmt.Errorf("keep folder %s: %w", dir, err)
	}
	glog.V(1).Infof("keep folder %s, which was empty on the peer that deleted it", dir)
	f.NotifyUpdateEvent(withMutationTsNs(ctx, plain.CommitTsNs), nil, plain, false, false, nil)
	return true, nil
}

// keptFolderTsNs is the stamp of a folder that stays although it was deleted at
// deletedTsNs. It is the next one, so that any change made since is newer.
func keptFolderTsNs(deletedTsNs int64) int64 {
	return deletedTsNs + 1
}

// holdsEntry reports whether the store has anything below dir.
func (f *Filer) holdsEntry(ctx context.Context, dir util.FullPath) (bool, error) {
	count, err := f.CountDirectoryEntries(WithoutRemoteFetch(ctx), dir, 1)
	if err != nil {
		return false, fmt.Errorf("list folder %s: %w", dir, err)
	}
	return count > 0, nil
}

// dropKeptFolders deletes dir, and then the folders above it, if keepFolderInUse
// kept them for something that had been deleted at tsNs, before the folder was: the
// log of another peer has brought that delete only now.
func (f *Filer) dropKeptFolders(ctx context.Context, dir util.FullPath, tsNs int64) error {
	for dir != "/" {
		deletedTsNs := f.replayedDeletes.fileDeletedTsNs(dir)
		if deletedTsNs <= tsNs {
			return nil
		}
		dropped, err := f.dropKeptFolder(ctx, dir, keptFolderTsNs(deletedTsNs))
		if err != nil || !dropped {
			return err
		}
		parent, _ := dir.DirAndName()
		dir = util.FullPath(parent)
	}
	return nil
}

func (f *Filer) dropKeptFolder(ctx context.Context, dir util.FullPath, keptTsNs int64) (dropped bool, err error) {
	defer f.lockReplayPaths(dir, "")()
	folder, err := f.Store.FindEntry(ctx, dir)
	if errors.Is(err, filer_pb.ErrNotFound) {
		// dropped by an attempt that failed further up
		return true, nil
	}
	if err != nil || !folder.IsDirectory() || folder.CommitTsNs != keptTsNs {
		return false, err
	}
	if inUse, err := f.holdsEntry(ctx, dir); err != nil || inUse {
		return false, err
	}
	if err := f.Store.DeleteEntry(ctx, dir); err != nil {
		return false, fmt.Errorf("delete kept folder %s: %w", dir, err)
	}
	// the keep of another filer can still come, and is older than this
	var self pb.ServerAddress
	if f.MetaAggregator != nil {
		self = f.MetaAggregator.self
	}
	f.noteReplayedDelete(self, dir, false, keptTsNs+1)
	deleted := MarkedForEvent(deleteEventEntry(f.emptyFolderDeleteContext(ctx, dir), folder), ExtEmptyFolderDeleteKey)
	f.NotifyUpdateEvent(withMutationTsNs(ctx, keptTsNs+1), deleted, nil, false, false, nil)
	return true, nil
}

// replayNewEntry puts the entry an event brings at path, unless a newer change
// is recorded there. A rename mayReplace an entry.
func (f *Filer) replayNewEntry(ctx context.Context, peer pb.ServerAddress, path util.FullPath, entry *filer_pb.Entry, mutationTsNs int64, mayReplace bool) error {
	newer, err := f.replayedEntryBlocked(ctx, peer, path, mutationTsNs)
	if err != nil || newer {
		return err
	}
	glog.V(4).Infof("creating %v", path)
	dir, _ := path.DirAndName()
	newEntry := FromPbEntry(dir, entry)
	newEntry.CommitTsNs = mutationTsNs
	if mayReplace {
		return f.updateExistingEntry(ctx, peer, path, newEntry)
	}
	return f.Store.InsertEntry(ctx, newEntry)
}

// notReplaced returns what Replay takes of an event: nothing if the store holds
// something newer at each of its paths, and one half of a move if it does at the
// other path. Something newer in a folder keeps the folder too.
func (f *Filer) notReplaced(ctx context.Context, peer pb.ServerAddress, event *filer_pb.SubscribeMetadataResponse) (*filer_pb.SubscribeMetadataResponse, error) {
	message := event.EventNotification
	if filer_pb.IsEmpty(event) {
		return event, nil
	}
	mutationTsNs := eventMutationTsNs(event)
	source, target := filer_pb.MetadataEventSourceFullPath(event), filer_pb.MetadataEventTargetFullPath(event)
	var sourceReplaced bool
	var err error
	if source == target && message.NewEntry != nil {
		sourceReplaced, err = f.replayedEntryBlocked(ctx, peer, util.FullPath(source), mutationTsNs)
	} else {
		sourceReplaced, err = f.replayBlockedByLocal(ctx, util.FullPath(source), mutationTsNs)
	}
	if err == nil && !sourceReplaced && message.OldEntry.GetIsDirectory() && (source != target || message.NewEntry == nil) {
		if f.isEmptyFolderDelete(event) {
			sourceReplaced, err = f.holdsEntry(ctx, util.FullPath(source))
		} else {
			sourceReplaced, err = f.holdsNewer(ctx, util.FullPath(source), mutationTsNs)
		}
	}
	if err != nil {
		return nil, err
	}
	if source == target {
		if sourceReplaced {
			return nil, nil
		}
		return event, nil
	}
	targetReplaced, err := f.replayedEntryBlocked(ctx, peer, util.FullPath(target), mutationTsNs)
	if err != nil {
		return nil, err
	}
	half := &filer_pb.SubscribeMetadataResponse{Directory: event.Directory, TsNs: event.TsNs, MutationTsNs: event.MutationTsNs,
		EventNotification: &filer_pb.EventNotification{Signatures: message.Signatures, IsFromOtherCluster: message.IsFromOtherCluster}}
	switch {
	case sourceReplaced && targetReplaced:
		return nil, nil
	case sourceReplaced:
		half.Directory = filer_pb.MetadataEventTargetDirectory(event)
		half.EventNotification.NewEntry, half.EventNotification.NewParentPath = message.NewEntry, half.Directory
	case targetReplaced:
		half.EventNotification.OldEntry = message.OldEntry
	default:
		return event, nil
	}
	return half, nil
}

// holdsNewer reports whether anything below dir was committed after tsNs.
func (f *Filer) holdsNewer(ctx context.Context, dir util.FullPath, tsNs int64) (bool, error) {
	lastFileName := ""
	for {
		entries, _, err := f.ListDirectoryEntries(ctx, dir, lastFileName, false, PaginationSize, "", "", "")
		if err != nil {
			return false, fmt.Errorf("list folder %s: %w", dir, err)
		}
		for _, sub := range entries {
			// the name as it is stored: Name() may differ, and come before it
			lastFileName = string(sub.FullPath)[strings.LastIndexByte(string(sub.FullPath), '/')+1:]
			newer, err := f.replayBlockedByLocal(ctx, sub.FullPath, tsNs)
			if err == nil && !newer && sub.IsDirectory() {
				newer, err = f.holdsNewer(ctx, sub.FullPath, tsNs)
			}
			if err != nil || newer {
				return newer, err
			}
		}
		if len(entries) < PaginationSize {
			return false, nil
		}
	}
}

// eventMutationTsNs returns the mutation's commit stamp: TsNs carries the
// delivery stream position while MutationTsNs was stamped before the store
// write. Events from older peers lack the field and fall back to TsNs.
func eventMutationTsNs(event *filer_pb.SubscribeMetadataResponse) int64 {
	if event.MutationTsNs != 0 {
		return event.MutationTsNs
	}
	return event.TsNs
}

// updateExistingEntry applies a same-path update without deleting the row in
// between: the path never sits absent, so no reader is told that the entry does
// not exist, and a failed retry cannot leave it unordered — a tombstone would
// instead read as a subtree delete that suppresses a directory's children.
// UpdateEntry goes on a present row and InsertEntry on an absent one
// (InsertEntry is not an upsert on stores configured without upsert support, and
// UpdateEntry touches no row that is not there).
//
// A peer filer sharing the store can still delete the row between the find
// and the update — the UPDATE then changes zero rows yet reports success,
// silently dropping the replay while its subscription offset advances. The
// write is verified by re-reading the entry, and each pass re-checks the
// recorded commit order so a newer peer change wins instead of being
// resurrected over.
func (f *Filer) updateExistingEntry(ctx context.Context, peer pb.ServerAddress, path util.FullPath, newEntry *Entry) error {
	var lastErr error
	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			newer, err := f.replayedEntryBlocked(ctx, peer, path, newEntry.CommitTsNs)
			if err != nil {
				return err
			}
			if newer {
				return nil
			}
		}
		if _, findErr := f.Store.FindEntry(ctx, path); findErr == nil {
			if err := f.Store.UpdateEntry(ctx, newEntry); err != nil {
				return err
			}
			if _, err := f.Store.FindEntry(ctx, path); err == nil {
				return nil
			} else if !errors.Is(err, filer_pb.ErrNotFound) {
				return err
			} else {
				lastErr = err
			}
		} else if errors.Is(findErr, filer_pb.ErrNotFound) {
			// An insert colliding with a racing peer create retries as an
			// update on the next pass.
			if err := f.Store.InsertEntry(ctx, newEntry); err != nil {
				lastErr = err
			} else {
				return nil
			}
		} else {
			return findErr
		}
	}
	return fmt.Errorf("update %s: %w", path, lastErr)
}

// deleteReplayedFolderChildren removes local entries under dir, and queues
// the chunks of removed files for deletion. Children this filer committed
// after the event stay — a newer local write wins over a delayed delete —
// along with the directories that hold them. handOn, if not nil, gets the
// removal of each child.
func (f *Filer) deleteReplayedFolderChildren(ctx context.Context, dir util.FullPath, message *filer_pb.EventNotification, commitTsNs, streamTsNs int64, handOn handOnFunc) (bool, error) {
	if f.followsBucketLog(dir) { // the owner has deleted the chunks
		return false, f.Store.DeleteFolderChildren(ctx, dir)
	}
	sweep := &folderSweep{chunksByPath: make(map[util.FullPath][]*filer_pb.FileChunk), handOn: handOn}
	kept, err := f.sweepReplayedFolder(ctx, dir, message, commitTsNs, streamTsNs, sweep)
	// Flush what was collected even on error: the entries already deleted
	// cannot be listed again on retry, so their chunks must be queued now.
	sweep.flush(ctx, f)
	if err != nil {
		return false, err
	}
	return kept, nil
}

// folderSweep accumulates the chunks of removed children for deletion. It
// flushes in batches so a large subtree cannot hold every chunk reference in
// memory at once, and so chunk queueing overlaps the listing work.
type folderSweep struct {
	chunksByPath map[util.FullPath][]*filer_pb.FileChunk
	count        int
	handOn       handOnFunc
}

const folderSweepChunkBatch = 4096

func (s *folderSweep) add(path util.FullPath, chunks []*filer_pb.FileChunk) {
	s.chunksByPath[path] = append(s.chunksByPath[path], chunks...)
	s.count += len(chunks)
}

func (s *folderSweep) flush(ctx context.Context, f *Filer) {
	for path, chunks := range s.chunksByPath {
		f.DeleteChunks(ctx, path, chunks)
	}
	s.chunksByPath = make(map[util.FullPath][]*filer_pb.FileChunk)
	s.count = 0
}

// sweepReplayedFolder deletes every child of dir whose local commit is not
// newer than the event, working subtree-first so nested entries go too.
// It reports whether a newer descendant keeps dir alive — the caller then
// keeps the dir entry itself.
func (f *Filer) sweepReplayedFolder(ctx context.Context, dir util.FullPath, message *filer_pb.EventNotification, commitTsNs, streamTsNs int64, sweep *folderSweep) (kept bool, err error) {
	keepRemote := IsMetadataOnlyDelete(message.OldEntry)
	deleteRemote := !keepRemote && !message.GetIsFromOtherCluster()
	lastFileName := ""
	for {
		entries, _, lerr := f.ListDirectoryEntries(ctx, dir, lastFileName, false, PaginationSize, "", "", "")
		if lerr != nil {
			return false, fmt.Errorf("list folder %s: %w", dir, lerr)
		}
		for _, sub := range entries {
			lastFileName = sub.Name()
			childKept := false
			if commitTsNs > 0 {
				localTsNs, tsErr := f.localCommitTsNs(ctx, sub.FullPath)
				if tsErr != nil {
					return false, tsErr
				}
				childKept = localTsNs > commitTsNs
			}
			if !childKept && sub.IsDirectory() {
				childKept, err = f.sweepReplayedFolder(ctx, sub.FullPath, message, commitTsNs, streamTsNs, sweep)
				if err != nil {
					return false, err
				}
			}
			if childKept {
				kept = true
				continue
			}
			childKept, err = f.deleteSweptChild(ctx, sub, message, commitTsNs, streamTsNs, sweep, keepRemote, deleteRemote)
			if err != nil {
				return false, err
			}
			if childKept {
				kept = true
			}
		}
		if len(entries) < PaginationSize {
			break
		}
	}
	return kept, nil
}

// deleteSweptChild removes sub under its entry lock and reports whether the
// child was kept instead. The listing and the first commit-time check run
// without the lock, so a local write can land in between: the check runs
// again under the lock before anything is removed. A remote-only entry that
// has taken the path since — one the commit record may not cover, such as a
// lazy fetch materialized from the remote — reads the object at the key as
// its only copy: the write-back daemon's processDeleteEvent keeps such an
// object, and the sweep does too.
func (f *Filer) deleteSweptChild(ctx context.Context, sub *Entry, message *filer_pb.EventNotification, commitTsNs, streamTsNs int64, sweep *folderSweep, keepRemote, deleteRemote bool) (bool, error) {
	var childLock *util.ActiveLock
	if lt := f.EntryLockTable; lt != nil {
		// The sweep already holds locks on the event's paths; waiting for a
		// descendant here can deadlock against a local rename that holds the
		// child and waits for one of them. ErrLockContended is transient, so
		// the replication retry picks the event up once the write settles.
		var acquired bool
		childLock, acquired = lt.TryAcquireLock("MetaReplay", sub.FullPath, util.ExclusiveLock)
		if !acquired {
			return false, fmt.Errorf("sweep %s: %w", sub.FullPath, util.ErrLockContended)
		}
		defer lt.ReleaseLock(sub.FullPath, childLock)
	}
	if commitTsNs > 0 {
		localTsNs, tsErr := f.localCommitTsNs(ctx, sub.FullPath)
		if tsErr != nil {
			return false, tsErr
		}
		if localTsNs > commitTsNs {
			return true, nil
		}
	}
	current, findErr := f.Store.FindEntry(ctx, sub.FullPath)
	if findErr != nil && !errors.Is(findErr, filer_pb.ErrNotFound) {
		return false, fmt.Errorf("find %s: %w", sub.FullPath, findErr)
	}
	if current != nil && len(current.Content) == 0 && current.IsInRemoteOnly() &&
		!proto.Equal(current.ToProtoEntry(), sub.ToProtoEntry()) {
		glog.V(0).InfofCtx(ctx, "keep %s: a remote-only entry has taken the path since the listing", sub.FullPath)
		return true, nil
	}
	if sweep.handOn != nil {
		removed := sub
		if keepRemote {
			removed = deleteEventEntry(WithKeepRemoteObject(ctx), sub)
		}
		var err error
		if streamTsNs, err = sweep.handOn(f.newMetadataEvent(removed, nil, message.DeleteChunks, message.IsFromOtherCluster, message.Signatures, commitTsNs)); err != nil {
			return false, err
		}
	}
	if !keepRemote && f.RemoteStorage != nil && f.remoteTombstones != nil {
		if _, remoteLoc := f.RemoteStorage.FindMountDirectory(sub.FullPath); remoteLoc != nil {
			f.remoteTombstones.addFromEvent(string(sub.FullPath), sub.IsDirectory(), commitTsNs, streamTsNs)
		}
	}
	if deleteRemote && !sub.IsDirectory() {
		if remoteErr := f.deleteSweptEntryRemote(ctx, sub); remoteErr != nil {
			return false, fmt.Errorf("remote delete %s: %w", sub.FullPath, remoteErr)
		}
	}
	if derr := f.Store.DeleteEntry(ctx, sub.FullPath); derr != nil {
		return false, fmt.Errorf("delete %s: %w", sub.FullPath, derr)
	}
	// chunks of a hard-linked child belong to the shared inode record; free
	// them only once its last link went, judged by the count read under the
	// lock. A directory entry can still carry chunks of its own — an S3 child
	// promotes an existing file to a directory without dropping them — so the
	// entry's chunks are keyed to its own path whatever it is.
	linked := sub
	if current != nil && string(current.HardLinkId) == string(sub.HardLinkId) {
		linked = current
	}
	if message.DeleteChunks && len(sub.GetChunks()) > 0 && (len(sub.HardLinkId) == 0 || f.lastLinkDropped(ctx, linked)) {
		sweep.add(sub.FullPath, sub.GetChunks())
		if sweep.count >= folderSweepChunkBatch {
			sweep.flush(ctx, f)
		}
	}
	return false, nil
}

// replayBlockedByLocal reports whether the local store already holds a
// version of path committed after the event's timestamp. Lookup failures are
// propagated: a replayed change must not be applied on the guess that the
// path was simply absent, or a transient read error could let a stale event
// overwrite a newer entry past the point of no return.
func (f *Filer) replayBlockedByLocal(ctx context.Context, path util.FullPath, tsNs int64) (bool, error) {
	if tsNs <= 0 {
		return false, nil
	}
	localTsNs, err := f.localCommitTsNs(ctx, path)
	if err != nil {
		return false, err
	}
	return localTsNs > tsNs, nil
}

// replayedEntryBlocked is replayBlockedByLocal for an event that leaves an entry
// at path: another peer can also have deleted the path after it. That does not
// hold back an older delete, as what it removes is older still.
func (f *Filer) replayedEntryBlocked(ctx context.Context, peer pb.ServerAddress, path util.FullPath, tsNs int64) (bool, error) {
	if tsNs > 0 && f.replayedDeletes.after(peer, path, tsNs) {
		return true, nil
	}
	return f.replayBlockedByLocal(ctx, path, tsNs)
}

// lockReplayPaths holds the shared entry locks for every path the event
// touches, in the same sorted order the rename handler takes them.
// lockReplayPaths takes the per-path entry locks for the event's paths and
// every ancestor of them, in lexicographic order — parents sort before
// children, the same ordering the local rename handler's two-path lock uses,
// so lock acquisition is deadlock-free across operations. Ancestors are
// included because the replay check consults ancestor delete records: a
// local recursive delete or directory rename holds only the ancestor's lock,
// and without contending on it a replay could reinsert a stale child after
// its check. Ancestors are locked shared — they only need to exclude an
// exclusive holder, not each other, or every replay under a busy parent
// would serialize — while a path the event actually changes stays exclusive
// even when it is also the other path's ancestor. The root is never locked:
// it cannot be deleted, and a shared root lock would still be excluded by
// every top-level delete.
func (f *Filer) lockReplayPaths(oldPath, newPath util.FullPath) func() {
	unlock, _ := LockEntryPaths(f.EntryLockTable, "MetaReplay", oldPath, newPath)
	return unlock
}

// LockEntryPaths takes the entry locks of targets (any may be empty) and,
// shared, of their ancestors, in path order, as lockReplayPaths describes.
// waited: an ancestor's lock was held or awaited by a writer of it.
func LockEntryPaths(lt *util.LockTable[util.FullPath], intention string, targets ...util.FullPath) (unlock func(), waited bool) {
	return lockEntryPaths(lt, intention, util.ExclusiveLock, targets)
}

// ShareEntryPaths takes the same locks, those of targets shared too: its
// callers do not wait for each other, only for who locks a target or a path
// above one.
func ShareEntryPaths(lt *util.LockTable[util.FullPath], intention string, targets ...util.FullPath) (unlock func(), waited bool) {
	return lockEntryPaths(lt, intention, util.SharedLock, targets)
}

// TryLockEntryPath takes the locks that LockEntryPaths takes for p, unless one
// of them is held or awaited. unlock may be called more than once.
func (f *Filer) TryLockEntryPath(intention string, p util.FullPath) (unlock func(), acquired bool) {
	lt := f.EntryLockTable
	if lt == nil {
		return func() {}, true
	}
	paths := withAncestors([]util.FullPath{p})
	locks := make([]*util.ActiveLock, 0, len(paths))
	unlock = sync.OnceFunc(func() {
		for i, lock := range locks {
			lt.ReleaseLock(paths[i], lock)
		}
	})
	for _, path := range paths {
		lockType := util.SharedLock
		if path == p {
			lockType = util.ExclusiveLock
		}
		lock, free := lt.TryAcquireLock(intention, path, lockType)
		if !free {
			unlock()
			return nil, false
		}
		locks = append(locks, lock)
	}
	return unlock, true
}

// withAncestors returns targets and the paths above them in order, without the root.
func withAncestors(targets []util.FullPath) (paths []util.FullPath) {
	for _, p := range targets {
		if p == "" {
			continue
		}
		paths = append(paths, p)
		for i := strings.LastIndexByte(string(p), '/'); i > 0; i = strings.LastIndexByte(string(p), '/') {
			p = p[:i]
			paths = append(paths, p)
		}
	}
	slices.Sort(paths)
	return slices.Compact(paths)
}

func lockEntryPaths(lt *util.LockTable[util.FullPath], intention string, targetLock util.LockType, targets []util.FullPath) (unlock func(), waited bool) {
	if lt == nil {
		return func() {}, false
	}
	paths := withAncestors(targets)
	locks := make([]*util.ActiveLock, len(paths))
	for i, p := range paths {
		lockType := util.SharedLock
		if slices.Contains(targets, p) {
			lockType = targetLock
		}
		locks[i] = lt.AcquireLock(intention, p, lockType)
		waited = waited || lockType == util.SharedLock && locks[i].Waited()
	}
	return func() {
		for i := len(paths) - 1; i >= 0; i-- {
			lt.ReleaseLock(paths[i], locks[i])
		}
	}, waited
}
