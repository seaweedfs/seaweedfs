package weed_server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// acquireRenamePathLocks holds both paths across commit and notification so a
// fenced lookup cannot read renamed state under a fence preceding its events.
// Path order avoids deadlock with a reverse rename. A create below either
// path takes that path's lock shared and so waits; the returned func releases.
// Writes sent on from either path, below or above it are waited for (noteSentWrite).
func (fs *FilerServer) acquireRenamePathLocks(intention string, oldPath, newPath util.FullPath) (unlock func(), err error) {
	unlock, _ = filer.LockEntryPaths(fs.entryLockTable, intention, oldPath, newPath)
	if err = fs.sentWrites.wait(oldPath, newPath); err != nil {
		unlock()
	}
	return unlock, err
}

// lockEntryWrite takes the entry lock of a path about to be created, changed
// or deleted and, shared, those of its ancestors: the write lands before a
// rename or delete of a directory above it, or after. waited reports the second.
// Writes sent on from path, below or above it are waited for (noteSentWrite).
// With an error, nothing is locked.
func (fs *FilerServer) lockEntryWrite(intention string, path util.FullPath) (unlock func(), waited bool, err error) {
	unlock, waited = filer.LockEntryPaths(fs.entryLockTable, intention, "", path)
	if err = fs.sentWrites.wait(path); err != nil {
		unlock()
	}
	return unlock, waited, err
}

// lockEntryCreate is lockEntryWrite for a write that can make a new entry: it
// fails if the bucket of path was deleted while it waited.
func (fs *FilerServer) lockEntryCreate(ctx context.Context, intention string, path util.FullPath) (unlock func(), waited bool, err error) {
	unlock, waited, err = fs.lockEntryWrite(intention, path)
	if err == nil && waited {
		if err = fs.checkBucketStillThere(ctx, path); err != nil {
			unlock()
		}
	}
	return unlock, waited, err
}

// sentWrites are the overwrites this filer has sent to their write owner and
// has no answer to yet.
type sentWrites struct {
	mu    sync.Mutex
	paths map[chan struct{}]util.FullPath
}

// sentWriteWait bounds the wait for a sent write, which its caller spends with
// the path locked: while the rings disagree, two filers can wait for each other.
// It is also how long a write counts as sent after its answer was lost.
var sentWriteWait = 5 * time.Second

// noteSentWrite has later writes of path on this filer wait until answered is
// called. The sender does not hold the path meanwhile, and one that read the
// entry now would store it over the sent write, with chunks that one deletes.
func (fs *FilerServer) noteSentWrite(path util.FullPath) (answered func(err error)) {
	unlock, _ := filer.LockEntryPaths(fs.entryLockTable, "sentWrite", "", path)
	defer unlock()
	s, done := &fs.sentWrites, make(chan struct{})
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.paths == nil {
		s.paths = make(map[chan struct{}]util.FullPath)
	}
	s.paths[done] = path
	forget := func() {
		s.mu.Lock()
		delete(s.paths, done)
		s.mu.Unlock()
		close(done)
	}
	return func(err error) {
		if answerLost(err) {
			time.AfterFunc(sentWriteWait, forget)
			return
		}
		forget()
	}
}

// answerLost reports whether the write owner may still be making a write that
// failed here with err.
func answerLost(err error) bool {
	if err == nil || filer_pb.IsNotWriteOwner(err) || filer_pb.IsLockUnsettled(err) {
		return false
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.Canceled, codes.DeadlineExceeded:
		return true
	}
	return false
}

// wait returns once the writes sent from targets (any may be empty), or from
// below them, are answered. So are those from above: a create below a file makes
// it a directory with the chunks it has. The caller has targets locked, so that
// no more are sent, and makes no change if they are not answered in time.
func (s *sentWrites) wait(targets ...util.FullPath) error {
	var sent []chan struct{}
	s.mu.Lock()
	for done, path := range s.paths {
		if slices.ContainsFunc(targets, func(target util.FullPath) bool {
			return target != "" && (path == target || path.IsUnder(target) || target.IsUnder(path))
		}) {
			sent = append(sent, done)
		}
	}
	s.mu.Unlock()
	if len(sent) == 0 {
		return nil
	}
	limit := time.NewTimer(sentWriteWait)
	defer limit.Stop()
	for _, done := range sent {
		select {
		case <-done:
		case <-limit.C:
			return filer_pb.LockUnsettledError("a write sent on from %v is not answered after %v; retry the request", targets, sentWriteWait)
		}
	}
	return nil
}

// checkRenameTarget refuses a rename onto a path where its storage rule would
// refuse a create and, for a folder, where the rule for what it will hold is
// read-only, both from one generation of filer.conf. Moving or deleting out of
// such a place stays possible.
func (fs *FilerServer) checkRenameTarget(target util.FullPath, isDirectory bool) error {
	rules := fs.filer.FilerConf.Snapshot()
	rule := rules.MatchStorageRule(string(target))
	if rule.ReadOnly || isDirectory && rules.MatchStorageRule(string(target)+"/").ReadOnly {
		return status.Errorf(codes.FailedPrecondition, "%s: %v", target, filer_pb.ErrReadOnly)
	}
	maxFileNameLength := rule.MaxFileNameLength
	if maxFileNameLength == 0 {
		maxFileNameLength = fs.filer.MaxFilenameLength
	}
	if target.IsLongerFileName(maxFileNameLength) {
		return status.Errorf(codes.InvalidArgument, "%s: %v", target, filer_pb.ErrEntryNameTooLong)
	}
	return nil
}

// lockLinkWrite takes the lock of a hard-linked file, after the path lock of the
// name a write goes through. The names have path locks of their own and share
// one record: writes through two of them would both find the file as they
// expect it, and the later one would undo the other. The filers on one store
// share the lock where the store does not refuse the later one (HoldLink).
// What is done with the held context does not take the locks again. Several
// files are taken in the order of their ids.
func (fs *FilerServer) lockLinkWrite(ctx context.Context, intention string, hardLinkIds ...[]byte) (held context.Context, unlock func(), err error) {
	fs.linkLockOnce.Do(fs.makeLinkLocks)
	var unlocks []func()
	unlock = func() {
		for _, release := range slices.Backward(unlocks) {
			release()
		}
	}
	wait, cancel := filer.BoundSecondLinkWait(ctx)
	defer cancel()
	slices.SortFunc(hardLinkIds, bytes.Compare)
	for _, hardLinkId := range hardLinkIds {
		if len(hardLinkId) == 0 || filer.HoldsLink(ctx, hardLinkId) {
			continue
		}
		id := string(hardLinkId)
		lock, lockErr := waitForLock(wait, fs.linkLockTable, intention, id)
		if lockErr != nil {
			unlock()
			if ctx.Err() == nil {
				return ctx, func() {}, status.Errorf(codes.Unavailable, "%s: lock hard link while holding another: %v", intention, lockErr)
			}
			return ctx, func() {}, status.FromContextError(lockErr).Err()
		}
		unlocks = append(unlocks, func() { fs.linkLockTable.ReleaseLock(id, lock) })
		var release func()
		if ctx, release, err = fs.filer.HoldLink(ctx, hardLinkId); err != nil {
			unlock()
			return ctx, func() {}, status.Errorf(codes.Unavailable, "%s: lock hard link: %v", intention, err)
		}
		unlocks = append(unlocks, release)
	}
	return ctx, unlock, nil
}

func (fs *FilerServer) makeLinkLocks() {
	fs.linkLockTable, fs.linkQueues = util.NewLockTable[string](), util.NewLockTable[util.FullPath]()
}

// waitForLock queues for this filer's lock of a hard-linked file until ctx
// ends: its holder may be waiting for another filer, and the caller holds paths.
func waitForLock[K comparable](ctx context.Context, locks *util.LockTable[K], intention string, key K) (*util.ActiveLock, error) {
	if lock, acquired := locks.TryAcquireLock(intention, key, util.ExclusiveLock); acquired {
		return lock, nil
	}
	acquired := make(chan *util.ActiveLock, 1)
	go func() { acquired <- locks.AcquireLock(intention, key, util.ExclusiveLock) }()
	select {
	case lock := <-acquired:
		return lock, nil
	case <-ctx.Done():
		go func() { locks.ReleaseLock(key, <-acquired) }()
		return nil, ctx.Err()
	}
}

// lockLinkOnRing takes the lock of a hard-linked file that the filers on this
// store share, from the filer the lock ring gives it to.
func (fs *FilerServer) lockLinkOnRing(ctx context.Context, hardLinkId filer.HardLinkId) (release func(), held func() bool, err error) {
	if !fs.ringPeerSharesStore() {
		return func() {}, func() bool { return true }, nil
	}
	lock, err := fs.newRingLockClient().NewBlockingLongLivedLockContext(ctx, fmt.Sprintf("hard-link.%x", []byte(hardLinkId)), string(fs.option.Host), 0, 0)
	if err != nil {
		return nil, nil, err
	}
	lease := lock_manager.LeaseID(lock.Token()) // another once the lock was lost and taken again
	return func() { _ = lock.Stop() }, func() bool { return lock.IsLocked() && lock_manager.LeaseID(lock.Token()) == lease }, nil
}

func (fs *FilerServer) newRingLockClient() *cluster.LockClient {
	lockClient := fs.newLockClient()
	lockClient.ContendedPause, lockClient.ReleaseWait = 20*time.Millisecond, time.Second
	return lockClient
}

// lockRename takes the locks for a rename that the filers on this store share:
// lockDirectoryMove if it is one of a directory, and then lockLinksAt, which
// looks at what is there once other filers are done. The caller holds the path
// locks.
func (fs *FilerServer) lockRename(ctx context.Context, intention string, oldPath, newPath util.FullPath) (held context.Context, unlock func(), err error) {
	// Of two filers at one rename, the store refuses the later one's commit. It
	// does so for what it holds itself, not for what is in a path-specific store.
	refuses := func(p util.FullPath) bool {
		return fs.filer.RefusesConflictingCommits(ctx, p) && fs.filer.DefaultStoreHolds(p)
	}
	unlockMove := func() {}
	if fs.ringPeerSharesStore() && !(refuses(oldPath) && refuses(newPath)) {
		entry, findErr := fs.filer.FindEntryWithoutRemoteFetch(ctx, oldPath)
		if findErr != nil && !errors.Is(findErr, filer_pb.ErrNotFound) {
			return ctx, nil, renameSourceLookupError(oldPath, findErr)
		}
		// Where there is nothing, another filer may be moving a directory back.
		if findErr != nil || entry.IsDirectory() {
			if unlockMove, err = fs.lockDirectoryMove(ctx, intention, oldPath, newPath); err != nil {
				return ctx, nil, err
			}
		}
	}
	held, unlockLinks, err := fs.lockLinksAt(ctx, intention, nil, oldPath, newPath)
	if err != nil {
		unlockMove()
		return ctx, nil, err
	}
	return held, func() { unlockLinks(); unlockMove() }, nil
}

// lockLinksAt is lockLinkWrite for a file a write brings, if any, and those that
// have the paths it changes. Without a lock that filers share, those are locked
// as they are changed. A file at paths that has no hard link is kept from
// getting its first one meanwhile, or from being renamed when the write brings
// that link. The caller holds the path locks.
func (fs *FilerServer) lockLinksAt(ctx context.Context, intention string, hardLinkId []byte, paths ...util.FullPath) (held context.Context, unlock func(), err error) {
	if !fs.ringPeerSharesStore() || fs.filer.RefusesConflictingCommits(ctx, paths[0]) {
		return fs.lockLinkWrite(ctx, intention, hardLinkId)
	}
	linkIds, firstLinks, folder, err := fs.linksAt(ctx, paths)
	if err != nil {
		return ctx, func() {}, err
	}
	held, unlockFirst := ctx, func() {}
	if folder && len(hardLinkId) == 0 && fs.filer.LocksBeforeTransaction() {
		// A rename that cannot run again (retryableRename) needs the locks of
		// the files that the folder may get, too.
		once := slices.ContainsFunc(paths, func(p util.FullPath) bool {
			return fs.filer.IsUnderRemoteMount(p) || !fs.filer.DefaultStoreHolds(p)
		})
		var entries []*filer.Entry
		if held, unlockFirst, entries, err = fs.lockFilesIn(ctx, paths[0], once, firstLinks...); err == nil &&
			slices.ContainsFunc(entries, func(entry *filer.Entry) bool { return entry.Remote != nil }) {
			unlockFirst()
			held, unlockFirst, _, err = fs.lockFilesIn(ctx, paths[0], true, firstLinks...)
		}
	} else {
		held, unlockFirst, err = fs.lockLinkWrite(ctx, intention, firstLinks...)
	}
	if err != nil {
		return ctx, func() {}, err
	}
	if len(firstLinks) > 0 {
		if linkIds, _, _, err = fs.linksAt(held, paths); err != nil {
			unlockFirst()
			return ctx, func() {}, err
		}
	}
	held, unlockLinks, err := fs.lockLinkWrite(held, intention, append(linkIds, hardLinkId)...)
	if err != nil {
		unlockFirst()
		return ctx, func() {}, err
	}
	return held, func() { unlockLinks(); unlockFirst() }, nil
}

// linksAt returns the links of the files at paths, the locks for those that
// have none, and whether there is a folder at the first path.
func (fs *FilerServer) linksAt(ctx context.Context, paths []util.FullPath) (linkIds, firstLinks [][]byte, folder bool, err error) {
	for i, p := range paths {
		entry, findErr := fs.filer.FindEntryWithoutRemoteFetch(ctx, p)
		switch {
		case errors.Is(findErr, filer_pb.ErrNotFound):
		case findErr != nil:
			return nil, nil, false, fmt.Errorf("look up %s: %w", p, findErr)
		case len(entry.HardLinkId) > 0:
			linkIds = append(linkIds, entry.HardLinkId)
		case !entry.IsDirectory():
			firstLinks = append(firstLinks, filer.FirstLinkLock(p))
		case i == 0:
			folder = true
		}
	}
	return linkIds, firstLinks, folder, nil
}

// lockFilesIn takes the locks that keep the files in dir, which a rename moves,
// from getting their first link. It returns what is in dir by then, or nil if
// it is to be listed: the locks are those of any file then, as with all, or
// filers share none. The locks of others, such as the file at the target, are
// taken in one order with them: a rename of one file may hold some of both.
func (fs *FilerServer) lockFilesIn(ctx context.Context, dir util.FullPath, all bool, others ...[]byte) (held context.Context, unlock func(), entries []*filer.Entry, err error) {
	held, unlock = ctx, func() {}
	if !fs.ringPeerSharesStore() || !fs.filer.SharesLinkLock(ctx) {
		return held, unlock, nil, nil
	}
	for {
		entries, hasMore, err := fs.filer.ListDirectoryEntries(held, dir, "", false, filer.FirstLinkLocks, "", "", "")
		if err != nil {
			unlock()
			return ctx, func() {}, nil, err
		}
		var ids []filer.HardLinkId
		if hasMore || all {
			ids, entries = filer.AllFirstLinkLocks(dir), nil
		}
		for _, id := range others {
			ids = append(ids, id)
		}
		for _, entry := range entries {
			if !entry.IsDirectory() {
				ids = append(ids, filer.FirstLinkLock(entry.FullPath))
			}
		}
		if !slices.ContainsFunc(ids, func(id filer.HardLinkId) bool { return !filer.HoldsLink(held, id) }) {
			if len(entries) == 0 && !hasMore && !all {
				entries = []*filer.Entry{}
			}
			return held, unlock, entries, nil
		}
		unlock()
		if held, unlock, err = fs.filer.HoldFirstLinks(ctx, ids); err != nil {
			return ctx, func() {}, nil, fmt.Errorf("lock the files in %s: %w", dir, err)
		}
	}
}

// directoryLockWait is how long the rename of a directory waits for a filer of
// the lock ring that does not answer.
var directoryLockWait = 3 * time.Second // less in a test

// lockDirectoryMove keeps the other filers on this store from renaming the
// directory at oldPath, or another one to newPath, until unlock. A directory is
// moved entry by entry, and of two filers at it each would take a part: as when
// a client that lost its connection sends its rename to another filer while the
// first goes on. When no filer gives or refuses a lock in time, the rename goes
// on without.
func (fs *FilerServer) lockDirectoryMove(ctx context.Context, intention string, oldPath, newPath util.FullPath) (unlock func(), err error) {
	var locks []*cluster.LiveLock
	unlock = func() {
		for _, lock := range slices.Backward(locks) {
			go lock.Stop() // the client need not wait for it
		}
	}
	lockClient := fs.newRingLockClient()
	lockClient.NoServerWait = directoryLockWait
	paths := []util.FullPath{oldPath, newPath}
	slices.Sort(paths)
	for _, p := range slices.Compact(paths) {
		lock, lockErr := lockClient.NewBlockingLongLivedLockContext(ctx, "rename."+string(p), string(fs.option.Host), 0, 0)
		if lockErr == nil {
			locks = append(locks, lock)
		}
		if ctx.Err() != nil {
			unlock()
			return func() {}, status.FromContextError(ctx.Err()).Err()
		}
		if lockErr != nil {
			glog.WarningfCtx(ctx, "%s %s to %s: goes on without the lock of %s: %v", intention, oldPath, newPath, p, lockErr)
			break
		}
	}
	return unlock, nil
}

// lockWrittenLink is lockLinksAt for the write of one name. Only a linked file
// written over a name of another takes two locks.
func (fs *FilerServer) lockWrittenLink(ctx context.Context, intention string, hardLinkId []byte, path util.FullPath) (held context.Context, unlock func(), err error) {
	if len(hardLinkId) == 0 {
		return ctx, func() {}, nil
	}
	return fs.lockLinksAt(ctx, intention, hardLinkId, path)
}

// errLinkNotLocked is a failure to lock a hard-linked file before its write.
var errLinkNotLocked = errors.New("hard link not locked")

// findEntryLockingLink looks up the entry at path for a write made from it. A
// hard-linked one is returned as it is once its file is locked, until unlock,
// for what is done with held. The caller holds the path lock.
func (fs *FilerServer) findEntryLockingLink(ctx context.Context, intention string, path util.FullPath) (held context.Context, entry *filer.Entry, unlock func(), err error) {
	entry, err = fs.filer.FindEntry(ctx, path)
	for err == nil && len(entry.HardLinkId) > 0 && !filer.HoldsLink(ctx, entry.HardLinkId) {
		hardLinkId := entry.HardLinkId
		if held, unlock, err = fs.lockLinkWrite(ctx, intention, hardLinkId); err != nil {
			err = fmt.Errorf("%w: %w", errLinkNotLocked, err)
			break
		}
		if entry, err = fs.filer.FindEntryWithoutRemoteFetch(held, path); err == nil && bytes.Equal(entry.HardLinkId, hardLinkId) {
			return held, entry, unlock, nil
		}
		unlock() // another filer has put another file there, or removed it
	}
	return ctx, entry, func() {}, err
}

func (fs *FilerServer) AtomicRenameEntry(ctx context.Context, req *filer_pb.AtomicRenameEntryRequest) (*filer_pb.AtomicRenameEntryResponse, error) {

	glog.V(1).Infof("AtomicRenameEntry %v", req)
	req.NewDirectory = cleanFolder(filepath.ToSlash(req.NewDirectory))

	if req.LockName != "" || req.LockToken != "" {
		oldPath := util.FullPath(filepath.ToSlash(req.OldDirectory)).Child(req.OldName)
		newPath := util.FullPath(filepath.ToSlash(req.NewDirectory)).Child(req.NewName)
		return fs.atomicRenameEntryUnderLock(ctx, req, oldPath, newPath)
	}
	return fs.atomicRenameEntry(ctx, req, true, nil)
}

// atomicRenameEntry renames on this filer. A routed rename may be forwarded
// to, or have been forwarded from, the write owner of its source or of its
// target (renameRoutePath). check, if any, may refuse the rename under its path
// locks; a forwarded rename does not run it.
func (fs *FilerServer) atomicRenameEntry(ctx context.Context, req *filer_pb.AtomicRenameEntryRequest, routed bool, check func(ctx context.Context, oldEntry *filer.Entry) error) (*filer_pb.AtomicRenameEntryResponse, error) {
	oldParent := util.FullPath(filepath.ToSlash(req.OldDirectory))
	newParent := util.FullPath(filepath.ToSlash(req.NewDirectory))
	if err := fs.checkRenameTarget(newParent.Child(req.NewName), false); err != nil {
		return nil, err
	}

	oldPath := oldParent.Child(req.OldName)
	if routed {
		routePath, byTarget := fs.renameRoutePath(ctx, req.FailIfTargetExists, oldPath, newParent.Child(req.NewName))
		if req.IsMoved {
			if err := fs.checkForwardedWrite(ctx, entryRouteKey(routePath)); err != nil {
				return nil, err
			}
		} else if byTarget {
			if resp, handled, forwardErr := fs.forwardAtomicRenameEntry(ctx, req, routePath); handled {
				return resp, forwardErr
			}
		}
	}
	if err := fs.filer.CanRename(ctx, oldParent, newParent, req.OldName); err != nil {
		if routed && err == filer_pb.ErrNotFound && !req.IsMoved && fs.ownerKeepsOwnStore(entryRouteKey(oldPath)) {
			if resp, handled, forwardErr := fs.forwardAtomicRenameEntry(ctx, req, oldPath); handled {
				return resp, forwardErr
			}
		}
		return nil, err
	}

	unlock, err := fs.acquireRenamePathLocks("AtomicRenameEntry", oldParent.Child(req.OldName), newParent.Child(req.NewName))
	if err != nil {
		return nil, err
	}
	defer unlock()
	if err := checkScopeAncestors(ctx, "AtomicRenameEntry", string(newParent.Child(req.NewName))); err != nil {
		return nil, err
	}
	fs.filer.FetchMissingRemoteParents(ctx, newParent.Child(req.NewName))

	ctx, unlockRename, err := fs.lockRename(ctx, "AtomicRenameEntry", oldPath, newParent.Child(req.NewName))
	if err != nil {
		return nil, err
	}
	defer unlockRename()

	if err := fs.filer.CheckExistingBucket(fs.withCallersBucket(ctx), newParent.Child(req.NewName), true); err != nil {
		return nil, err
	}

	// a SQL store keeps the transaction in the context and refuses calls
	// through it once committed; the work after the commit uses this one
	afterCommitCtx := ctx
	effects, err := fs.runRenameTransaction(ctx, oldPath, newParent.Child(req.NewName), req.Signatures, func(ctx context.Context, effects *renameEffects) (bool, error) {
		oldEntry, err := fs.filer.FindEntry(ctx, oldParent.Child(req.OldName))
		if err == nil {
			oldEntry, err = fs.fileToMove(ctx, oldEntry)
		}
		if err != nil {
			// nothing is done yet, so a conflict here may run again
			return true, renameSourceLookupError(oldParent.Child(req.OldName), err)
		}
		// On the entry that is moved: what it is decides whether children go along.
		if req.FailIfSourceIsDirectory && oldEntry.IsDirectory() {
			return false, status.Errorf(codes.FailedPrecondition, "%s: %v", oldPath, filer_pb.ErrExistingIsDirectory)
		}
		if conditionIsSet(req.SourceCondition) && !writeConditionSatisfied(req.SourceCondition, oldEntry) {
			return false, status.Errorf(codes.FailedPrecondition, "%s: %v", oldPath, filer_pb.ErrPreconditionFailed)
		}
		if check != nil {
			if err := check(ctx, oldEntry); err != nil {
				return false, err
			}
		}
		if err := fs.checkCatalogRename(ctx, oldEntry, newParent.Child(req.NewName)); err != nil {
			return false, err
		}
		if err := fs.checkScopeWorm(ctx, string(oldParent.Child(req.OldName))); err != nil {
			return false, err
		}
		if err := fs.checkScopeWorm(ctx, string(newParent.Child(req.NewName))); err != nil {
			return false, err
		}
		if oldEntry.IsDirectory() {
			if err := fs.checkRenameTarget(newParent.Child(req.NewName), true); err != nil {
				return false, err
			}
			if err := fs.checkScopeWormDirectory(ctx, string(oldParent.Child(req.OldName))); err != nil {
				return false, err
			}
			if err := fs.checkScopeWormDirectory(ctx, string(newParent.Child(req.NewName))); err != nil {
				return false, err
			}
		}

		// The check runs under the rename path locks, which CreateEntry on the same
		// filer also takes, so a target created concurrently cannot slip through.
		// Across filers on one store, renameRoutePath has them meet on one.
		if req.FailIfTargetExists && newParent.Child(req.NewName) != oldParent.Child(req.OldName) {
			if _, findErr := fs.filer.FindEntry(ctx, newParent.Child(req.NewName)); findErr == nil {
				return false, fmt.Errorf("%s/%s: %w", req.NewDirectory, req.NewName, filer_pb.ErrEntryAlreadyExists)
			} else if findErr != filer_pb.ErrNotFound {
				return true, findErr
			}
		}
		if req.RefuseObjectLocked && newParent.Child(req.NewName) != oldParent.Child(req.OldName) {
			if err := fs.checkObjectUnlocked(ctx, oldParent.Child(req.OldName), true); err != nil {
				return false, err
			}
			if err := fs.checkRenameWriteOnce(ctx, oldEntry, newParent.Child(req.NewName), keptWriteOnce); errors.Is(err, ErrWormEnforced) {
				return false, errWriteOnce
			} else if err != nil {
				return false, err
			}
			// what is at the target is replaced: a file, or an empty directory
			if err := fs.checkObjectUnlocked(ctx, newParent.Child(req.NewName), false); err != nil {
				return false, err
			}
		} else if newParent.Child(req.NewName) != oldParent.Child(req.OldName) && len(req.Signatures) == 0 {
			// Only filer.sync and its like sign this call, and a replica follows its source.
			if err := writeOnceStatus(fs.checkRenameWriteOnce(ctx, oldEntry, newParent.Child(req.NewName), keptReadOnly)); err != nil {
				return false, err
			}
		}

		covered := fs.transactionCoversMove(ctx, oldEntry, oldParent.Child(req.OldName), newParent.Child(req.NewName))
		if moveErr := fs.moveEntry(ctx, nil, oldParent, oldEntry, newParent, req.NewName, req.Signatures, false, &effects.metadataEvents, &effects.pendingChunkDeletes, &effects.pendingRemoteCopies); moveErr != nil {
			retryable := covered && fs.retryableFailedMove(oldParent.Child(req.OldName), newParent.Child(req.NewName), oldEntry, effects)
			return retryable, fmt.Errorf("%s/%s move error: %w", req.OldDirectory, req.OldName, moveErr)
		}
		return covered && retryableRename(oldEntry, effects), nil
	})
	if err != nil {
		return nil, lockRefusalStatus(err)
	}
	lastEventTsNs := fs.finishRename(afterCommitCtx, newParent.Child(req.NewName), effects, req.Signatures)
	if req.IsMoved {
		return &filer_pb.AtomicRenameEntryResponse{TsNs: lastEventTsNs}, nil
	}
	return &filer_pb.AtomicRenameEntryResponse{}, nil
}

func (fs *FilerServer) StreamRenameEntry(req *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer) (err error) {

	glog.V(1).Infof("StreamRenameEntry %v", req)
	req.NewDirectory = cleanFolder(filepath.ToSlash(req.NewDirectory))

	if req.LockName != "" || req.LockToken != "" {
		oldPath := util.FullPath(filepath.ToSlash(req.OldDirectory)).Child(req.OldName)
		newPath := util.FullPath(filepath.ToSlash(req.NewDirectory)).Child(req.NewName)
		return fs.streamRenameEntryUnderLock(req, stream, oldPath, newPath)
	}
	return fs.streamRenameEntry(stream.Context(), req, stream, true)
}

// streamRenameEntry renames on this filer; see atomicRenameEntry for routed.
func (fs *FilerServer) streamRenameEntry(ctx context.Context, req *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer, routed bool) (err error) {
	oldParent := util.FullPath(filepath.ToSlash(req.OldDirectory))
	newParent := util.FullPath(filepath.ToSlash(req.NewDirectory))
	if err := fs.checkRenameTarget(newParent.Child(req.NewName), false); err != nil {
		return err
	}

	oldPath := oldParent.Child(req.OldName)
	if routed {
		routePath, byTarget := fs.renameRoutePath(ctx, req.FailIfTargetExists, oldPath, newParent.Child(req.NewName))
		if req.IsMoved {
			if err := fs.checkForwardedWrite(ctx, entryRouteKey(routePath)); err != nil {
				return err
			}
		} else if byTarget {
			if handled, forwardErr := fs.forwardStreamRenameEntry(req, stream, routePath); handled {
				return forwardErr
			}
		}
	}
	unwrapped := stream
	if req.FailIfTargetExists {
		// An owner the rename is forwarded to marks its own responses, and
		// may not check: they go out on unwrapped.
		stream = checkedRenameStream{stream}
	}
	// Started before the source lookup and the path locks, which another
	// rename may hold for long, and stopped after they are given up.
	keptAlive := &keptAliveRenameStream{SeaweedFiler_StreamRenameEntryServer: stream, sentAt: time.Now()}
	stream = keptAlive
	stopKeepAlive := keptAlive.keepAlive()
	defer stopKeepAlive()

	if err := fs.filer.CanRename(ctx, oldParent, newParent, req.OldName); err != nil {
		// Exclusive and conditional creates land on the write owner, so a
		// source missing here may only not have replicated yet: the owner
		// renames it. A scoped rename goes there with the caller's token, and
		// the owner runs the scope's checks again.
		if routed && err == filer_pb.ErrNotFound && !req.IsMoved && fs.ownerKeepsOwnStore(entryRouteKey(oldPath)) {
			stopKeepAlive()
			if handled, forwardErr := fs.forwardStreamRenameEntry(req, unwrapped, oldPath); handled {
				return forwardErr
			}
		}
		return err
	}

	unlock, err := fs.acquireRenamePathLocks("StreamRenameEntry", oldParent.Child(req.OldName), newParent.Child(req.NewName))
	if err != nil {
		return err
	}
	defer unlock()
	if err := checkScopeAncestors(ctx, "StreamRenameEntry", string(newParent.Child(req.NewName))); err != nil {
		return err
	}
	fs.filer.FetchMissingRemoteParents(ctx, newParent.Child(req.NewName))

	afterCommitCtx := context.Background()
	if scopeKeepOnly(ctx) {
		afterCommitCtx = withScopeKeepOnly(afterCommitCtx)
	}
	if lockName := filer.HeldLock(ctx); lockName != "" {
		afterCommitCtx = filer.WithHeldLock(afterCommitCtx, lockName)
	}
	heldCtx, unlockRename, err := fs.lockRename(ctx, "StreamRenameEntry", oldPath, newParent.Child(req.NewName))
	if err != nil {
		return err
	}
	defer unlockRename()
	afterCommitCtx = filer.WithHeldLinksOf(afterCommitCtx, heldCtx)
	var held *renameResponseBuffer
	var shown *renameResponseSender
	// Without the client's signature, so that it is sent the events of a rename
	// that fails: it may have missed some of the responses.
	effects, err := fs.runRenameTransaction(afterCommitCtx, oldPath, newParent.Child(req.NewName), nil, func(ctx context.Context, effects *renameEffects) (bool, error) {
		held, shown = nil, nil
		oldEntry, err := fs.filer.FindEntry(ctx, oldParent.Child(req.OldName))
		if err == nil {
			oldEntry, err = fs.fileToMove(ctx, oldEntry)
		}
		if err != nil {
			// nothing is done yet, so a conflict here may run again
			return true, renameSourceLookupError(oldParent.Child(req.OldName), err)
		}
		if req.FailIfTargetExists {
			// Under the rename's path locks and inside its transaction, so no
			// create of the target on this filer lands between the check and
			// the move. Across filers on one store, renameRoutePath has them
			// meet on one.
			target := newParent.Child(req.NewName)
			if _, err := fs.filer.FindEntry(ctx, target); err == nil {
				return false, status.Errorf(codes.AlreadyExists, "%s: %v", target, filer_pb.ErrEntryAlreadyExists)
			} else if err != filer_pb.ErrNotFound {
				return true, err
			}
		}
		if err := fs.checkCatalogRename(ctx, oldEntry, newParent.Child(req.NewName)); err != nil {
			return false, err
		}
		if err := fs.checkScopeWorm(ctx, string(oldParent.Child(req.OldName))); err != nil {
			return false, err
		}
		if err := fs.checkScopeWorm(ctx, string(newParent.Child(req.NewName))); err != nil {
			return false, err
		}
		// For every caller: mounts rename with this, and they keep write-once files.
		if err := fs.checkRenameWriteOnce(ctx, oldEntry, newParent.Child(req.NewName), keptWriteOnce); errors.Is(err, ErrWormEnforced) {
			return false, status.Errorf(codes.PermissionDenied, "%s: %v", newParent.Child(req.NewName), err)
		} else if err != nil {
			return true, err
		}
		if oldEntry.IsDirectory() {
			if err := fs.checkRenameTarget(newParent.Child(req.NewName), true); err != nil {
				return false, err
			}
			if err := fs.checkScopeWormDirectory(ctx, string(oldParent.Child(req.OldName))); err != nil {
				return false, err
			}
			if err := fs.checkScopeWormDirectory(ctx, string(newParent.Child(req.NewName))); err != nil {
				return false, err
			}
		}

		if oldEntry.IsDirectory() {
			// follow https://pubs.opengroup.org/onlinepubs/000095399/functions/rename.html
			targetDir := newParent.Child(req.NewName)
			newEntry, err := fs.filer.FindEntry(ctx, targetDir)
			if err == nil {
				if !newEntry.IsDirectory() {
					return false, fmt.Errorf("%s is not directory", targetDir)
				}
				if entries, _, _ := fs.filer.ListDirectoryEntries(ctx, targetDir, "", false, 1, "", "", ""); len(entries) > 0 {
					return false, fmt.Errorf("%s is not empty", targetDir)
				}
			}
		}

		// The client applies each response as it arrives. When the store's
		// transaction covers the rename's writes, the responses wait for the
		// commit: a rename the store refuses never reaches the client, one that
		// runs again sends them once, and a client that lists a directory under
		// its new name finds everything that was moved there. Without such a
		// transaction the writes show as they are made, and so do the
		// responses.
		if err := renameClientErr(stream); err != nil {
			return false, err
		}
		var responses filer_pb.SeaweedFiler_StreamRenameEntryServer
		covered := fs.transactionCoversMove(ctx, oldEntry, oldParent.Child(req.OldName), newParent.Child(req.NewName))
		if covered || fs.dropsOldNameLate(ctx, oldParent.Child(req.OldName)) {
			held = &renameResponseBuffer{SeaweedFiler_StreamRenameEntryServer: stream, covered: covered}
			responses = held
		} else {
			shown = &renameResponseSender{SeaweedFiler_StreamRenameEntryServer: stream}
			responses = shown
		}
		if moveErr := fs.moveEntry(ctx, responses, oldParent, oldEntry, newParent, req.NewName, req.Signatures, false, &effects.metadataEvents, &effects.pendingChunkDeletes, &effects.pendingRemoteCopies); moveErr != nil {
			retryable := covered && fs.retryableFailedMove(oldParent.Child(req.OldName), newParent.Child(req.NewName), oldEntry, effects)
			return retryable, fmt.Errorf("%s/%s move error: %w", req.OldDirectory, req.OldName, moveErr)
		}
		return covered && retryableRename(oldEntry, effects), nil
	})
	if err != nil {
		return lockRefusalStatus(err)
	}
	if held != nil {
		held.stamp(fs.filer.LogFenceTsNs())
	}
	// Committed. The held responses go out while the rename finishes what the
	// commit leaves (events, chunk deletions, remote copies): a client that
	// stopped reading cannot hold that work up, and a slow remote copy does
	// not keep the client waiting for its responses. The call returns, and
	// gives up the rename's path locks, once both are done.
	finished := make(chan struct{})
	var lastEventTsNs int64
	signatures := req.Signatures
	if shown != nil && shown.err != nil || renameClientErr(stream) != nil {
		// A client that missed responses hears of the rename as the others do:
		// it is not sent events with its own signature.
		signatures = nil
	}
	go func() {
		defer close(finished)
		lastEventTsNs = fs.finishRename(afterCommitCtx, newParent.Child(req.NewName), effects, signatures)
	}()
	if held != nil {
		err = held.release()
	} else {
		err = shown.err
	}
	<-finished
	if err != nil {
		return err
	}
	return sendForwardedRenameEnd(req, stream, lastEventTsNs)
}

// sendForwardedRenameEnd ends a forwarded rename's responses with one that
// carries only the log position of the rename's last event, for the
// forwarding filer to wait on.
func sendForwardedRenameEnd(req *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer, lastEventTsNs int64) error {
	if !req.IsMoved {
		return nil
	}
	return stream.Send(&filer_pb.StreamRenameEntryResponse{TsNs: lastEventTsNs})
}

// renameAttempts bounds how often a rename runs its transaction while the
// store refuses the commit for a concurrent write to one of its keys.
const renameAttempts = 5

// folderMoveAttempts bounds how often a rename moves what is in a folder, while
// another filer writes more to it.
const folderMoveAttempts = 10

// folderLooksAtOnce is how many of the folders that a rename has moved are looked
// at again at the same time.
const folderLooksAtOnce = 16

// renameEffects is what a rename's transaction leaves for after its commit.
type renameEffects struct {
	metadataEvents      []metadataEvent
	pendingChunkDeletes []*filer_pb.FileChunk
	pendingRemoteCopies []*pendingRemoteCopy
}

// runRenameTransaction runs attempt in a new store transaction and commits it.
// A store with optimistic transactions (TiKV) refuses the commit when another
// writer changed one of the transaction's keys after it began: a flush of the
// file being renamed, say. YDB can refuse an earlier statement for it. While attempt reports that nothing it did has left
// the transaction, it runs again in a new one, which reads that write and
// moves it along instead of failing the rename. The signatures are for the
// events of a rename that fails (endFailedRename).
func (fs *FilerServer) runRenameTransaction(ctx context.Context, oldPath, newPath util.FullPath, signatures []int32, attempt func(ctx context.Context, effects *renameEffects) (retryable bool, err error)) (*renameEffects, error) {
	for n := 1; ; n++ {
		txCtx, err := fs.filer.BeginTransaction(ctx)
		if err != nil {
			return nil, err
		}
		newDir, _ := newPath.DirAndName()
		fs.filer.PrefetchEntries(txCtx, oldPath, newPath, util.FullPath(newDir)) // each is looked up
		effects := &renameEffects{}
		retryable, err := attempt(txCtx, effects)
		if err != nil {
			fs.endFailedRename(ctx, txCtx, effects.metadataEvents, signatures)
			if !retryable || n == renameAttempts || !errors.Is(err, filer.ErrTransactionConflict) {
				return nil, err
			}
			glog.V(0).Infof("rename %s: running it again (%d of %d) after a concurrent write: %v", oldPath, n+1, renameAttempts, err)
			time.Sleep(time.Duration(n) * 10 * time.Millisecond)
			continue
		}
		var commitErr error
		if retryable { // one that cannot run again would be left half done
			commitErr = fs.checkMovedFilesLocked(ctx, oldPath, effects.metadataEvents)
		}
		if commitErr == nil {
			commitErr = fs.filer.CommitTransaction(txCtx)
		}
		if commitErr == nil {
			fs.dropMovedNames(context.WithoutCancel(ctx), effects.metadataEvents)
			return effects, nil
		}
		fs.endFailedRename(ctx, txCtx, effects.metadataEvents, signatures)
		if !retryable || n == renameAttempts || !errors.Is(commitErr, filer.ErrTransactionConflict) {
			// Filers that never run a directory's rename again say "move
			// commit error: " here, which has a mount send it again.
			return nil, fmt.Errorf("%s move commit error, attempt %d: %w", oldPath, n, commitErr)
		}
		glog.V(0).Infof("rename %s: running it again (%d of %d) after a concurrent write: %v", oldPath, n+1, renameAttempts, commitErr)
		if errors.Is(commitErr, errMovedUnlocked) {
			held, unlock, err := fs.filer.HoldFirstLinks(ctx, filer.AllFirstLinkLocks(oldPath))
			if err != nil {
				return nil, fmt.Errorf("lock the files in %s: %w", oldPath, err)
			}
			defer unlock()
			ctx = held
			continue
		}
		time.Sleep(time.Duration(n) * 10 * time.Millisecond)
	}
}

var errMovedUnlocked = fmt.Errorf("%w: a file was made in the folder", filer.ErrTransactionConflict)

// checkMovedFilesLocked fails with errMovedUnlocked if a rename moved a file out
// of folder without its lock: one made after lockLinksAt had listed the folder,
// where no lock can be taken inside the transaction.
func (fs *FilerServer) checkMovedFilesLocked(ctx context.Context, folder util.FullPath, events []metadataEvent) error {
	if !fs.ringPeerSharesStore() || !fs.filer.LocksBeforeTransaction() || fs.filer.RefusesConflictingCommits(ctx, folder) {
		return nil
	}
	for _, event := range events {
		if event.oldEntry == nil || event.newEntry == nil || event.oldEntry.IsDirectory() || len(event.oldEntry.HardLinkId) > 0 {
			continue
		}
		p := event.oldEntry.FullPath
		if dir, _ := p.DirAndName(); dir == string(folder) && !filer.HoldsLink(ctx, filer.FirstLinkLock(p)) {
			return errMovedUnlocked
		}
	}
	return nil
}

// endFailedRename rolls back the transaction txCtx of a rename that failed. A
// store without transactions keeps what was moved until then, and followers are
// sent the events of that.
func (fs *FilerServer) endFailedRename(ctx, txCtx context.Context, events []metadataEvent, signatures []int32) {
	fs.filer.RollbackTransaction(txCtx)
	if fs.filer.HasTransaction(txCtx) {
		fs.logLeftByFailedRename(ctx, events)
		releaseMetadataEventStamps(fs.filer, events)
		return
	}
	ctx = context.WithoutCancel(ctx)
	for _, event := range events {
		if event.oldStays {
			gone := false
			if event.newEntry.IsDirectory() {
				gone = fs.deletedAnyway(ctx, event.oldEntry.FullPath)
			} else {
				gone = fs.dropCutOffName(ctx, event)
			}
			if !gone {
				event.oldEntry = nil
			}
		}
		fs.filer.NotifyUpdateEvent(ctx, event.oldEntry, event.newEntry, event.deleteChunks, false, signatures)
	}
}

// logLeftByFailedRename names what a failed rename changed in path-specific
// stores, which no rollback takes back. The old names are still there
// (dropsOldNameLate) unless the commit took effect, so the new ones stay too.
func (fs *FilerServer) logLeftByFailedRename(ctx context.Context, events []metadataEvent) {
	var logged util.FullPath
	for _, event := range events {
		old, moved := event.oldEntry, event.newEntry
		switch {
		case old == nil:
		case moved == nil && !fs.filer.Store.SameActualStore(old.FullPath, "/"):
			glog.ErrorfCtx(ctx, "%s was removed for a rename that failed", old.FullPath)
		case moved != nil && !fs.filer.Store.SameActualStore(moved.FullPath, "/") && (logged == "" || !moved.FullPath.IsUnder(logged)):
			glog.ErrorfCtx(ctx, "the rename of %s failed, and %s may be left next to it", old.FullPath, moved.FullPath)
			logged = moved.FullPath
		}
	}
}

// deletedAnyway reports whether a delete that returned an error has removed the
// entry from a store without transactions: Redis deletes the entry before it
// takes the name out of the directory listing.
func (fs *FilerServer) deletedAnyway(ctx context.Context, p util.FullPath) bool {
	if fs.filer.HasTransaction(ctx) {
		return false
	}
	_, err := fs.filer.Store.FindEntry(context.WithoutCancel(ctx), p)
	return errors.Is(err, filer_pb.ErrNotFound)
}

// writtenAnyway reports whether a write that returned an error has left entry in
// a store without transactions, and whether it is complete there: listed in its
// directory, with the directories above it. Redis stores an entry before it lists
// it, and the directories are made after it; those made now are added to
// createdParents. The entry is not written again: another filer may have changed
// it, and these stores have no conditional write.
func (fs *FilerServer) writtenAnyway(ctx context.Context, entry *filer.Entry, oldPath util.FullPath, createdParents *[]*filer.Entry) (stored, complete bool) {
	if fs.filer.HasTransaction(ctx) || entry.CommitTsNs == 0 {
		return false, false
	}
	ctx = context.WithoutCancel(ctx)
	current, err := fs.filer.Store.FindEntry(ctx, entry.FullPath)
	if err != nil || current.CommitTsNs != entry.CommitTsNs {
		return false, false
	}
	// A store that lists in another order (Elasticsearch) has no listing apart
	// from its entries, so what is stored there is listed.
	dir, name := entry.FullPath.DirAndName()
	if fs.filer.ListsInNameOrder(util.FullPath(dir)) {
		listed := false
		_, err = fs.filer.Store.ListDirectoryEntries(ctx, util.FullPath(dir), name, true, 1, func(first *filer.Entry) (bool, error) {
			listed = first.FullPath == entry.FullPath
			return false, nil
		})
		if err == nil && !listed {
			err = errors.New("its directory does not list it")
		}
	}
	if err == nil {
		err = fs.filer.EnsureParentDirectories(filer.WithCreatedParents(ctx, createdParents), entry, false)
	}
	if err != nil {
		glog.ErrorfCtx(ctx, "%s is stored, and %s is kept: %v", entry.FullPath, oldPath, err)
	}
	return true, err == nil
}

// dropCutOffName deletes the old name of a file whose move was cut off once the
// new one was stored, and reports whether it is gone. Both names share the
// chunks of the file, and deleting one of them would take the content of the
// other. A delete that failed can have taken effect, and another client have
// written to the name since: that stays.
func (fs *FilerServer) dropCutOffName(ctx context.Context, event metadataEvent) bool {
	ctx = filer.WithSuppressedMetadataEvents(ctx)
	if !event.dropsLink {
		ctx = context.WithValue(ctx, "OP", "MV")
	}
	if event.deleteOldRemote { // only once a rename has succeeded
		ctx = filer.WithKeepRemoteObject(ctx)
	}
	old := event.oldEntry
	for n := 1; ; n++ {
		current, err := fs.filer.Store.FindEntry(ctx, old.FullPath)
		if err == nil && !isSameVersion(current, old) {
			return false
		}
		if err == nil {
			err = fs.filer.DeleteEntryMetaAndData(ctx, old.FullPath, false, false, false, false, nil, time.Time{})
		}
		if err == nil || errors.Is(err, filer_pb.ErrNotFound) {
			return true
		}
		if n == renameAttempts {
			glog.ErrorfCtx(ctx, "%s was renamed to %s and is still there: %v", old.FullPath, event.newEntry.FullPath, err)
			if event.dropsLink {
				event.newEntry.HardLinkCounter++ // counted still
				return false
			}
			if err = fs.filer.CountLinkName(ctx, old); err != nil {
				glog.ErrorfCtx(ctx, "hard link %x counts %s and %s as one name: %v", old.HardLinkId, old.FullPath, event.newEntry.FullPath, err)
			}
			return false
		}
		time.Sleep(time.Duration(n) * 10 * time.Millisecond)
	}
}

// isSameVersion reports whether a and b, read at one path, are the same version
// of the same file. The names of a hard link share its record, which is written
// through all of them.
func isSameVersion(a, b *filer.Entry) bool {
	if len(a.HardLinkId)+len(b.HardLinkId) > 0 {
		return bytes.Equal(a.HardLinkId, b.HardLinkId)
	}
	return a.CommitTsNs == b.CommitTsNs && a.Attr.Inode == b.Attr.Inode && a.Attr.Crtime.Equal(b.Attr.Crtime)
}

// dropsOldNameLate reports whether the transaction in ctx could still be
// refused once oldPath is gone: a path-specific store that holds it, or
// something below it, deletes at once.
func (fs *FilerServer) dropsOldNameLate(ctx context.Context, oldPath util.FullPath) bool {
	return fs.filer.HasTransaction(ctx) && !fs.filer.DefaultStoreHolds(oldPath)
}

// dropMovedNames deletes the old names a rename left for after its commit
// (dropsOldNameLate), what is in a directory before the directory. A name that
// cannot be deleted stays next to the new one, and a hard link counts both.
func (fs *FilerServer) dropMovedNames(ctx context.Context, events []metadataEvent) {
	ctx = filer.WithSuppressedMetadataEvents(context.WithValue(ctx, "OP", "MV"))
	for _, event := range slices.Backward(events) {
		if !event.dropOldName {
			continue
		}
		deleteCtx := ctx
		if event.keepOldRemote {
			deleteCtx = filer.WithKeepRemoteObject(ctx)
		}
		for n := 1; ; n++ {
			if current, err := fs.filer.Store.FindEntry(ctx, event.oldEntry.FullPath); err == nil && !current.IsDirectory() && !isSameVersion(current, event.oldEntry) {
				break // another filer has put a file there
			}
			err := fs.filer.DeleteEntryMetaAndData(deleteCtx, event.oldEntry.FullPath, false, false, false, false, nil, time.Time{})
			if err == nil || errors.Is(err, filer_pb.ErrNotFound) {
				break
			}
			if n == renameAttempts {
				glog.ErrorfCtx(ctx, "%s was renamed to %s and is still there: %v", event.oldEntry.FullPath, event.newEntry.FullPath, err)
				if err = fs.filer.CountLinkName(ctx, event.oldEntry); err != nil {
					glog.ErrorfCtx(ctx, "hard link %x counts %s and %s as one name: %v", event.oldEntry.HardLinkId, event.oldEntry.FullPath, event.newEntry.FullPath, err)
				}
				break
			}
			time.Sleep(time.Duration(n) * 10 * time.Millisecond)
		}
	}
}

// transactionCoversMove reports whether the store transaction in ctx covers
// every write of moving entry from oldPath to newPath, those for everything
// below a directory included.
func (fs *FilerServer) transactionCoversMove(ctx context.Context, entry *filer.Entry, oldPath, newPath util.FullPath) bool {
	return fs.filer.TransactionCovers(ctx, oldPath, newPath) &&
		(!entry.IsDirectory() || fs.filer.DefaultStoreHolds(oldPath) && fs.filer.DefaultStoreHolds(newPath))
}

// retryableRename reports whether a rename's transaction may run again after
// the store refused its commit: a move that did nothing outside the
// transaction. A remote object copied or deleted on the way, for a moved file
// or for the target it replaced, would stay copied or deleted. The caller also
// checks that the transaction covers the rename's writes
// (transactionCoversMove).
func retryableRename(oldEntry *filer.Entry, effects *renameEffects) bool {
	if oldEntry.Remote != nil || len(effects.pendingRemoteCopies) > 0 {
		return false
	}
	for _, event := range effects.metadataEvents {
		if event.oldEntry != nil && event.oldEntry.Remote != nil {
			return false
		}
	}
	return true
}

// retryableFailedMove is retryableRename for a move that failed on the way,
// whose effects do not tell all it has done: under a remote mount it may have
// copied an object that no event names yet.
func (fs *FilerServer) retryableFailedMove(oldPath, newPath util.FullPath, oldEntry *filer.Entry, effects *renameEffects) bool {
	return !fs.filer.IsUnderRemoteMount(oldPath) && !fs.filer.IsUnderRemoteMount(newPath) && retryableRename(oldEntry, effects)
}

// finishRename does what a committed rename leaves for after its commit and
// returns the log position of the last event it emitted.
func (fs *FilerServer) finishRename(ctx context.Context, target util.FullPath, effects *renameEffects, signatures []int32) int64 {
	// Chunks from an overwritten rename target are only deletable after the
	// rename transaction has committed: anything that fails mid-rename (move,
	// child moves, oldPath delete, CommitTransaction) would otherwise leave
	// live metadata pointing at freshly-deleted chunks.
	if len(effects.pendingChunkDeletes) > 0 {
		fs.filer.DeleteReplacedChunks(target, effects.pendingChunkDeletes)
	}
	for _, event := range effects.metadataEvents {
		if event.checkParents {
			fs.ensureParentsAfterCommit(ctx, event.newEntry, false)
		}
	}
	fs.finishRemoteCopies(ctx, effects.pendingRemoteCopies)
	applyRemoteCopies(effects.metadataEvents, effects.pendingRemoteCopies)
	ctx, eventSink := filer.WithMetadataEventSink(ctx)
	for _, event := range effects.metadataEvents {
		event.notify(fs.filer, ctx, signatures)
	}
	// After the events: they take the old folders away.
	fs.putBackWrittenFolders(ctx, effects.metadataEvents)
	return eventSink.Last().GetTsNs()
}

// putBackWrittenFolders looks once more at the folders a rename has moved away.
// The path locks are per filer, so another filer on this store can have written
// an entry to one of them after the rename looked there last, or after its
// transaction began, if that shows the store as it was then. No listing shows an
// entry whose folder is gone, so the folder is made again, as by a create that
// comes after the rename.
func (fs *FilerServer) putBackWrittenFolders(ctx context.Context, events []metadataEvent) {
	ctx = filer.WithoutRemoteFetch(ctx)
	written := make([]*filer.Entry, len(events))
	var looks errgroup.Group
	looks.SetLimit(folderLooksAtOnce)
	for i, event := range events {
		if event.oldEntry == nil || event.newEntry == nil || !event.oldEntry.IsDirectory() {
			continue
		}
		looks.Go(func() error {
			var err error
			if written[i], err = fs.filer.FirstStoredIn(ctx, event.oldEntry.FullPath); err != nil {
				glog.WarningfCtx(ctx, "list folder %s again after it was renamed: %v", event.oldEntry.FullPath, err)
			}
			return nil
		})
	}
	looks.Wait()
	for _, entry := range written {
		if entry != nil {
			fs.ensureParentsAfterCommit(ctx, entry, false)
		}
	}
}

// renameKeepAlive is how long a rename leaves its client without a response:
// while it holds them, while the store reads, writes or commits, and while it
// finishes. weed mount gives a rename up after 20 seconds of silence, and
// moving a large directory takes longer.
var renameKeepAlive = 5 * time.Second

// sendRenameKeepAlive sends an event without entries: clients of any version
// pass over it.
func sendRenameKeepAlive(stream filer_pb.SeaweedFiler_StreamRenameEntryServer) error {
	return stream.Send(&filer_pb.StreamRenameEntryResponse{EventNotification: &filer_pb.EventNotification{}})
}

// keptAliveRenameStream sends a rename's responses one at a time and notes
// when the client last heard from it.
type keptAliveRenameStream struct {
	filer_pb.SeaweedFiler_StreamRenameEntryServer
	mu     sync.Mutex
	sentAt time.Time
}

func (s *keptAliveRenameStream) Send(resp *filer_pb.StreamRenameEntryResponse) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sentAt = time.Now()
	return s.SeaweedFiler_StreamRenameEntryServer.Send(resp)
}

// keepAlive sends a response without entries whenever the client has heard
// nothing for renameKeepAlive, until the returned function, which waits for
// the last one to be sent, is first called.
func (s *keptAliveRenameStream) keepAlive() (stop func()) {
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(renameKeepAlive)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
			}
			s.mu.Lock()
			var err error
			if time.Since(s.sentAt) >= renameKeepAlive {
				s.sentAt = time.Now()
				err = sendRenameKeepAlive(s.SeaweedFiler_StreamRenameEntryServer)
			}
			s.mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	return sync.OnceFunc(func() {
		close(done)
		<-stopped
	})
}

// renameResponseBuffer holds a rename's responses for its client until the
// transaction that produced them has committed.
type renameResponseBuffer struct {
	filer_pb.SeaweedFiler_StreamRenameEntryServer
	covered bool // the transaction covers all of the rename's writes
	held    []*filer_pb.StreamRenameEntryResponse
}

// Send keeps resp for after the commit. It fails as the stream would once the
// client has gone away or its scoped token has expired, so such a rename is
// rolled back instead of committed unseen, if a rollback takes back all of it
// (see renameResponseSender).
func (b *renameResponseBuffer) Send(resp *filer_pb.StreamRenameEntryResponse) error {
	if b.covered {
		if err := renameClientErr(b); err != nil {
			return err
		}
	}
	b.held = append(b.held, resp)
	return nil
}

// renameClientErr is what a response would fail with because the client has gone
// away or its scoped token has expired.
func renameClientErr(stream filer_pb.SeaweedFiler_StreamRenameEntryServer) error {
	if err := stream.Context().Err(); err != nil {
		return err
	}
	return checkScopeExpiry(stream.Context())
}

// stamp moves the responses to tsNs, a log position drawn after the commit.
// Until the commit nobody sees the moves, while the log goes on: a listing or
// an event the client got meanwhile can have a position past the one a
// response was made at. The client would take its own rename for the older
// change and keep the old name, and no event corrects that, since a filer does
// not send a client the events of the changes it made.
func (b *renameResponseBuffer) stamp(tsNs int64) {
	for _, resp := range b.held {
		resp.TsNs = tsNs
	}
}

func (b *renameResponseBuffer) release() error {
	for _, resp := range b.held {
		if err := b.SeaweedFiler_StreamRenameEntryServer.Send(resp); err != nil {
			return err
		}
	}
	return nil
}

// renameResponseSender sends the responses of a rename without a transaction as
// they come, until one fails. The rename does not hear of that and goes on to
// its end, since no rollback takes back what it has written: stopped there, it
// would leave a directory in two parts, the file it was at under both names,
// and every other client without word of what has moved.
type renameResponseSender struct {
	filer_pb.SeaweedFiler_StreamRenameEntryServer
	err error // of the response that failed
}

func (s *renameResponseSender) Send(resp *filer_pb.StreamRenameEntryResponse) error {
	if s.err == nil {
		s.err = s.SeaweedFiler_StreamRenameEntryServer.Send(resp)
	}
	return nil
}

type metadataEvent struct {
	oldEntry     *filer.Entry
	newEntry     *filer.Entry
	deleteChunks bool
	// The old entry's remote object is deleted once the rename has committed:
	// it was copied to the new key, or belonged to an overwritten target.
	deleteOldRemote bool
	// The new entry's parents were looked up inside the transaction only
	// (ensureParentsAfterCommit).
	checkParents bool
	// The old name is deleted once the rename has committed (dropMovedNames).
	dropOldName, keepOldRemote bool
	// The old name is not deleted yet.
	oldStays bool
	// The old name is counted off its file as it is deleted.
	dropsLink bool
	// The old entry is a file the rename replaces. Its event is marked once the
	// rename has succeeded: the event that brings the new file follows only then.
	replaced bool
}

// releaseMetadataEventStamps drops the commit stamps queued events would
// never adopt when the rename fails — left in flight they pin the delivered
// and flushed watermarks below the aborted rename forever.
func releaseMetadataEventStamps(f *filer.Filer, events []metadataEvent) {
	for _, event := range events {
		if event.newEntry != nil {
			f.ReleaseEntryCommitTsNs(event.newEntry.CommitTsNs)
		}
	}
}

// pendingRemoteCopy is a remote-only rename over a remote-only target whose
// copy runs after the commit: the store transaction cannot roll a remote
// write back, so the new entry keeps the old key's stamp until the copy lands.
type pendingRemoteCopy struct {
	source  *filer.Entry
	oldPath util.FullPath
	newPath util.FullPath
	failed  bool
	copied  *filer_pb.RemoteEntry
}

// finishRemoteCopies runs the deferred remote copies after the commit. A
// failure leaves the new entry pointing at the old key, whose object the
// caller then keeps: remote.sync completes the copy the same way it does a
// rename whose event it finds unfinished.
func (fs *FilerServer) finishRemoteCopies(ctx context.Context, pendings []*pendingRemoteCopy) {
	for _, pending := range pendings {
		remoteEntry, err := fs.filer.CopyRemoteOnlyEntry(ctx, pending.source, pending.oldPath, pending.newPath)
		if err != nil {
			glog.WarningfCtx(ctx, "remote rename copy of %s: %v", pending.newPath, err)
			pending.failed = true
			continue
		}
		entry, findErr := fs.filer.FindEntry(ctx, pending.newPath)
		if findErr != nil {
			glog.WarningfCtx(ctx, "stamp remote rename copy of %s: %v", pending.newPath, findErr)
			pending.failed = true
			continue
		}
		entry.Remote = remoteEntry
		delete(entry.Extended, filer.ExtRemoteRenameSourceKey)
		if updateErr := fs.filer.UpdateEntry(ctx, entry, entry, false); updateErr != nil {
			glog.WarningfCtx(ctx, "stamp remote rename copy of %s: %v", pending.newPath, updateErr)
			pending.failed = true
			continue
		}
		pending.copied = remoteEntry
	}
}

// applyRemoteCopies brings the queued rename events in line with the deferred
// copies. The stamp is written with a plain UpdateEntry, which publishes no
// event, so the rename event carries it, without the pending-source marker,
// to peer filers and subscribers. A failed copy keeps the old object, which
// the entry still reads through the marker.
func applyRemoteCopies(events []metadataEvent, pendings []*pendingRemoteCopy) {
	for i := range events {
		event := &events[i]
		for _, pending := range pendings {
			if event.oldEntry == nil || event.oldEntry.FullPath != pending.oldPath {
				continue
			}
			if pending.failed {
				event.deleteOldRemote = false
			} else if pending.copied != nil && event.newEntry != nil {
				newEntry := event.newEntry.ShallowClone()
				newEntry.Remote = pending.copied
				newEntry.Extended = maps.Clone(newEntry.Extended)
				delete(newEntry.Extended, filer.ExtRemoteRenameSourceKey)
				event.newEntry = newEntry
			}
		}
	}
}

func (event metadataEvent) notify(f *filer.Filer, ctx context.Context, signatures []int32) {
	if event.deleteOldRemote {
		deleteRenamedRemoteObject(f, ctx, event.oldEntry)
	}
	if event.replaced {
		event.oldEntry = filer.MarkedForEvent(event.oldEntry, filer.ExtReplacedByRenameKey)
	}
	f.NotifyUpdateEvent(ctx, event.oldEntry, event.newEntry, event.deleteChunks, false, signatures)
}

// deleteRenamedRemoteObject deletes the remote object a committed rename no
// longer needs. A child path is not locked by its directory's rename, so
// another rename may have put a remote-only entry at the key meanwhile; the
// store is asked directly, a lazy fetch would revive the key. When in doubt
// the object stays: an extra object loses nothing.
func deleteRenamedRemoteObject(f *filer.Filer, ctx context.Context, entry *filer.Entry) {
	current, findErr := f.Store.FindEntry(ctx, entry.FullPath)
	switch {
	case findErr != nil && !errors.Is(findErr, filer_pb.ErrNotFound):
		glog.WarningfCtx(ctx, "keep remote object of renamed %s: look up its old path: %v", entry.FullPath, findErr)
	case findErr == nil && current.IsInRemoteOnly():
		glog.V(0).InfofCtx(ctx, "keep remote object of renamed %s: a remote-only entry has taken its path", entry.FullPath)
	default:
		if err := f.DeleteFromRemote(ctx, entry); err != nil {
			glog.WarningfCtx(ctx, "delete remote object of renamed %s: %v", entry.FullPath, err)
		}
	}
}

// renameSourceLookupError reports a failed read of a rename's source. Only a
// source that is gone is "not found", which clients answer with ENOENT; a
// store that could not answer, a timeout or a TiKV region miss, is a failure
// of the store, and rename(2) reports it as EIO.
func renameSourceLookupError(source util.FullPath, err error) error {
	if errors.Is(err, filer_pb.ErrNotFound) {
		return fmt.Errorf("%s not found: %w", source, err)
	}
	return fmt.Errorf("look up %s: %w", source, err)
}

func (fs *FilerServer) moveEntry(ctx context.Context, stream filer_pb.SeaweedFiler_StreamRenameEntryServer, oldParent util.FullPath, entry *filer.Entry, newParent util.FullPath, newName string, signatures []int32, skipTargetLookup bool, metadataEvents *[]metadataEvent, pendingChunkDeletes *[]*filer_pb.FileChunk, pendingRemoteCopies *[]*pendingRemoteCopy) error {

	if err := fs.moveSelfEntry(ctx, stream, oldParent, entry, newParent, newName, func(again bool) error {
		if entry.IsDirectory() {
			if err := fs.moveFolderSubEntries(ctx, stream, oldParent, entry, newParent, newName, again, signatures, metadataEvents, pendingChunkDeletes, pendingRemoteCopies); err != nil {
				return err
			}
		}
		return nil
	}, signatures, skipTargetLookup, metadataEvents, pendingChunkDeletes, pendingRemoteCopies); err != nil {
		return fmt.Errorf("fail to move %s => %s: %w", oldParent.Child(entry.Name()), newParent.Child(newName), err)
	}

	return nil
}

// moveFolderSubEntries moves what is in the folder entry. Again, after the first
// time, some of it can be at the new name already.
func (fs *FilerServer) moveFolderSubEntries(ctx context.Context, stream filer_pb.SeaweedFiler_StreamRenameEntryServer, oldParent util.FullPath, entry *filer.Entry, newParent util.FullPath, newName string, again bool, signatures []int32, metadataEvents *[]metadataEvent, pendingChunkDeletes *[]*filer_pb.FileChunk, pendingRemoteCopies *[]*pendingRemoteCopy) error {

	currentDirPath := oldParent.Child(entry.Name())
	newDirPath := newParent.Child(newName)

	glog.V(1).Infof("moving folder %s => %s", currentDirPath, newDirPath)

	ctx, unlock, all, err := fs.lockFilesIn(ctx, currentDirPath, false)
	if err != nil {
		return err
	}
	defer unlock()

	lastFileName := ""
	includeLastFile := false
	for {

		entries, hasMore := all, false
		if entries == nil {
			if entries, hasMore, err = fs.filer.ListDirectoryEntries(ctx, currentDirPath, lastFileName, includeLastFile, 1024, "", "", ""); err != nil {
				return err
			}
		}

		// println("found", len(entries), "entries under", currentDirPath)

		for _, item := range entries {
			lastFileName = item.Name()
			// println("processing", lastFileName)
			newChildPath := newDirPath.Child(item.Name())
			item, err := fs.fileToMove(ctx, item)
			if errors.Is(err, filer_pb.ErrNotFound) {
				continue // another filer has removed it since it was listed
			}
			if err != nil {
				return err
			}
			if again && item.IsDirectory() && !item.ToProtoEntry().IsDirectoryKeyObject() {
				if moved, findErr := fs.filer.FindEntry(ctx, newChildPath); findErr == nil && moved.IsDirectory() {
					if err := fs.moveIntoMovedFolder(ctx, stream, currentDirPath, item, newDirPath, signatures, metadataEvents, pendingChunkDeletes, pendingRemoteCopies); err != nil {
						return err
					}
					continue
				}
			}
			skipTarget := !again && fs.filer.Store.SameActualStore(newDirPath, newChildPath)
			err = fs.moveEntry(ctx, stream, currentDirPath, item, newDirPath, item.Name(), signatures, skipTarget, metadataEvents, pendingChunkDeletes, pendingRemoteCopies)
			if err != nil {
				return err
			}
		}
		if !hasMore {
			break
		}
	}
	return nil
}

// fileToMove returns the file entry as it is when its turn comes to be moved.
// Filers on one store each have their own path locks, so another one can have
// written the file since it was read, and what it wrote would be lost with the old
// name. From here on the file stays as it is, on a store that can lock it. One
// that refuses conflicting commits has the rename run again instead.
func (fs *FilerServer) fileToMove(ctx context.Context, entry *filer.Entry) (*filer.Entry, error) {
	if entry.IsDirectory() || fs.filer.RefusesConflictingCommits(ctx, entry.FullPath) {
		return entry, nil
	}
	// The store's word: a lookup of the filer would delete a file that has expired.
	return fs.filer.Store.FindEntry(filer.WithLockedRead(ctx), entry.FullPath)
}

// moveIntoMovedFolder moves what is in the folder entry into the one that has moved
// from there already. Without a transaction that hides the move, another filer makes
// the old one again for what it writes to it. An S3 object that it has written at the
// name of the folder itself is not for this. One that comes only while the entries move
// goes with the folder, as at the first delete of it: no store deletes conditionally.
func (fs *FilerServer) moveIntoMovedFolder(ctx context.Context, stream filer_pb.SeaweedFiler_StreamRenameEntryServer, oldParent util.FullPath, entry *filer.Entry, newParent util.FullPath, signatures []int32, metadataEvents *[]metadataEvent, pendingChunkDeletes *[]*filer_pb.FileChunk, pendingRemoteCopies *[]*pendingRemoteCopy) error {
	moveEntries := func() error {
		return fs.moveFolderSubEntries(ctx, stream, oldParent, entry, newParent, entry.Name(), true, signatures, metadataEvents, pendingChunkDeletes, pendingRemoteCopies)
	}
	if err := moveEntries(); err != nil {
		return err
	}
	oldPath := oldParent.Child(entry.Name())
	deleteCtx := filer.WithKeepRemoteObject(filer.WithSuppressedMetadataEvents(context.WithValue(ctx, "OP", "MV")))
	if err := fs.deleteMovedName(deleteCtx, oldPath, signatures, moveEntries); err != nil {
		return err
	}
	gone := filer.MarkedForEvent(filer.MarkedForEvent(entry, filer.ExtKeepRemoteObjectKey), filer.ExtEmptyFolderDeleteKey)
	*metadataEvents = append(*metadataEvents, metadataEvent{oldEntry: gone})
	return fs.sendOldNameGone(stream, oldPath)
}

// deleteMovedName deletes the old name of what has moved. Another filer on this
// store has its own path locks, and can write to a folder after its entries have
// moved: moveEntries moves what has come since.
func (fs *FilerServer) deleteMovedName(ctx context.Context, oldPath util.FullPath, signatures []int32, moveEntries func() error) error {
	for n := 1; ; n++ {
		err := fs.filer.DeleteEntryMetaAndData(ctx, oldPath, false, false, false, false, signatures, time.Time{})
		if !errors.Is(err, filer.ErrNonEmptyFolder) || n == folderMoveAttempts {
			return err
		}
		if err := moveEntries(); err != nil {
			return err
		}
	}
}

// sendOldNameGone tells the client of a rename that oldPath is deleted.
func (fs *FilerServer) sendOldNameGone(stream filer_pb.SeaweedFiler_StreamRenameEntryServer, oldPath util.FullPath) error {
	if stream == nil {
		return nil
	}
	dir, name := oldPath.DirAndName()
	return stream.Send(&filer_pb.StreamRenameEntryResponse{
		Directory: dir,
		EventNotification: &filer_pb.EventNotification{
			OldEntry: &filer_pb.Entry{
				Name: name,
			},
			NewEntry:           nil,
			DeleteChunks:       false,
			NewParentPath:      "",
			IsFromOtherCluster: false,
			Signatures:         nil,
		},
		TsNs: fs.filer.LogFenceTsNs(),
	})
}

func (fs *FilerServer) moveSelfEntry(ctx context.Context, stream filer_pb.SeaweedFiler_StreamRenameEntryServer, oldParent util.FullPath, entry *filer.Entry, newParent util.FullPath, newName string, moveFolderSubEntries func(again bool) error, signatures []int32, skipTargetLookup bool, metadataEvents *[]metadataEvent, pendingChunkDeletes *[]*filer_pb.FileChunk, pendingRemoteCopies *[]*pendingRemoteCopy) (retErr error) {

	oldPath, newPath := oldParent.Child(entry.Name()), newParent.Child(newName)

	glog.V(1).Infof("moving entry %s => %s", oldPath, newPath)

	if oldPath == newPath {
		glog.V(1).Infof("skip moving entry %s => %s", oldPath, newPath)
		return nil
	}

	// The target of the rename has passed checkRenameTarget, and what a moved
	// folder holds keeps names the filer took once, so no name limit applies
	// here: one would stop the move halfway.
	const maxNameLength = 0

	sourceEntry := entry.ShallowClone()
	sourceEntry.FullPath = oldPath

	var existingTarget *filer.Entry
	if !skipTargetLookup {
		if targetEntry, findErr := fs.filer.FindEntryForOverwrite(ctx, newPath); findErr == nil {
			existingTarget = targetEntry.ShallowClone()
		} else if findErr != filer_pb.ErrNotFound {
			return findErr
		}
	}
	if existingTarget != nil {
		switch {
		case existingTarget.IsDirectory() && !entry.IsDirectory():
			return fmt.Errorf("%s: %w", existingTarget.FullPath, filer_pb.ErrExistingIsDirectory)
		case !existingTarget.IsDirectory() && entry.IsDirectory():
			return fmt.Errorf("%s: %w", existingTarget.FullPath, filer_pb.ErrExistingIsFile)
		}
	}
	checked := sourceEntry
	if len(entry.HardLinkId) > 0 && !fs.filer.TransactionCovers(ctx, oldPath, newPath) {
		// The moved name takes the file's record, which a write through another
		// name may have marked since. The store would refuse it after the target
		// is gone, and no transaction brings that back: check the record now, and
		// no write here marks it until the move is stored.
		held, unlock, err := fs.lockLinkWrite(ctx, "AtomicRenameEntry", entry.HardLinkId)
		if err != nil {
			return err
		}
		unlock = sync.OnceFunc(unlock)
		defer unlock()
		if checked, err = fs.filer.FindEntry(held, oldPath); err != nil {
			return err
		}
		if !bytes.Equal(checked.HardLinkId, entry.HardLinkId) {
			// Another filer has put another file there since entry was read, and
			// has taken the name off entry's file: move that one.
			unlock()
			return fs.moveEntry(ctx, stream, oldParent, checked, newParent, newName, signatures, skipTargetLookup, metadataEvents, pendingChunkDeletes, pendingRemoteCopies)
		}
		ctx = held
	}
	if err := filer.CheckLockMark(ctx, checked, nil); err != nil {
		return err
	}
	if err := filer.CheckLockMark(ctx, existingTarget, entry); err != nil {
		return err
	}

	// a remote-only entry is copied on the remote before anything changes:
	// deleting the old entry deletes the old object. Over a remote-only
	// target the copy runs after the commit instead — it overwrites the
	// target's only content, which a rolled-back commit cannot restore —
	// and the new entry reads the old key until the copy stamps it.
	deferredCopy := false
	var copiedRemote *filer_pb.RemoteEntry
	if existingTarget != nil && existingTarget.IsInRemoteOnly() && entry.IsInRemoteOnly() {
		if _, _, copier, copyErr := fs.filer.RemoteCopyLocations(ctx, entry, oldPath, newPath); copyErr != nil {
			return copyErr
		} else if copier != nil {
			deferredCopy = true
			*pendingRemoteCopies = append(*pendingRemoteCopies, &pendingRemoteCopy{source: sourceEntry, oldPath: oldPath, newPath: newPath})
		}
	}
	if !deferredCopy {
		var copyErr error
		copiedRemote, copyErr = fs.filer.CopyRemoteOnlyEntry(ctx, entry, oldPath, newPath)
		if copyErr != nil {
			return copyErr
		}
	}
	remoteEntry := entry.Remote
	if copiedRemote != nil {
		remoteEntry = copiedRemote
	} else if !deferredCopy && remoteEntry.GetLastLocalSyncTsNs() > 0 && len(entry.GetChunks()) > 0 {
		// no remote key holds the local copy until remote.sync uploads it to the new one
		remoteEntry = proto.Clone(remoteEntry).(*filer_pb.RemoteEntry)
		remoteEntry.LastLocalSyncTsNs = 0
	}

	// A file renamed over a file is written over the target with one store
	// write when the store says that its insert replaces an entry at once and
	// whole (the Redis stores). Deleting the target first leaves its path empty
	// there for anyone reading it through another filer until the new entry
	// lands, since the rename's path locks fence this filer only. Everything
	// else keeps delete-then-create: any other store, among them those with
	// transactions, which hide the gap and fail cleanly if the target went
	// meanwhile; a target in a path-specific store; directories; and entries
	// with a remote object.
	inPlace := existingTarget != nil && !entry.IsDirectory() && !existingTarget.IsDirectory() &&
		entry.Remote == nil && existingTarget.Remote == nil && fs.filer.OverwritesAtOnce(newPath)

	// Each event is queued once the store has the change: a move that fails on
	// the way leaves those of what it has done (endFailedRename).
	targetGone := func() {
		*metadataEvents = append(*metadataEvents, metadataEvent{
			oldEntry:        existingTarget,
			deleteChunks:    true,
			deleteOldRemote: existingTarget.Remote != nil && copiedRemote == nil && !deferredCopy && !existingTarget.IsDirectory(),
			// no event is sent of a rename out of the folder of the metadata log
			replaced: !existingTarget.IsDirectory() && !strings.HasPrefix(string(oldPath), filer.SystemLogDir),
		})
	}

	if existingTarget != nil && !inPlace {
		targetCtx := filer.WithSuppressedMetadataEvents(ctx)
		// A remote delete cannot be rolled back with the target's metadata.
		// The queued target event performs it after commit unless a remote
		// copy replaces that object (in which case it must be kept).
		if existingTarget.Remote != nil {
			targetCtx = filer.WithKeepRemoteObject(targetCtx)
		}
		if copiedRemote != nil || deferredCopy || existingTarget.IsDirectory() && fs.filer.IsUnderRemoteMount(newPath) {
			// The copy has replaced or still needs the target's object; keep it.
			// Removing a folder there would take the children copied into it.
			targetCtx = filer.WithKeepRemoteObject(targetCtx)
			existingTarget.Extended = maps.Clone(existingTarget.Extended)
			if existingTarget.Extended == nil {
				existingTarget.Extended = map[string][]byte{}
			}
			existingTarget.Extended[filer.ExtKeepRemoteObjectKey] = []byte("true")
		}
		// without the locks the store refuses the new name, and the target's count
		// is left as it is, after the target is gone
		if err := filer.CheckFirstLinksHeld(ctx); err != nil {
			return err
		}
		for _, id := range []filer.HardLinkId{entry.HardLinkId, existingTarget.HardLinkId} {
			if err := filer.CheckLinkHeld(ctx, id); err != nil {
				return err
			}
		}
		if deleteErr := fs.filer.DeleteEntryMetaAndData(
			targetCtx,
			newPath,
			false,
			false,
			false,
			false,
			signatures,
			time.Time{}); deleteErr != nil {
			if fs.deletedAnyway(ctx, newPath) {
				targetGone()
			}
			return deleteErr
		}
		targetGone()
	}

	// add to new directory
	newEntry := &filer.Entry{
		FullPath:           newPath,
		Attr:               entry.Attr,
		Chunks:             entry.GetChunks(),
		Extended:           entry.Extended,
		Content:            entry.Content,
		HardLinkCounter:    entry.HardLinkCounter,
		HardLinkId:         entry.HardLinkId,
		Remote:             remoteEntry,
		Quota:              entry.Quota,
		WORMEnforcedAtTsNs: entry.WORMEnforcedAtTsNs,
	}
	newEntry.Attr.Inode = sourceEntry.ShownInode()
	selfEvent := -1
	defer func() {
		// On failure no covering event adopts the insert's stamp.
		if retErr != nil && selfEvent < 0 {
			fs.filer.ReleaseEntryCommitTsNs(newEntry.CommitTsNs)
		}
	}()

	if deferredCopy {
		// a pending entry renamed again still reads its original source
		newEntry.Extended = maps.Clone(newEntry.Extended)
		if newEntry.Extended == nil {
			newEntry.Extended = map[string][]byte{}
		}
		newEntry.Extended[filer.ExtRemoteRenameSourceKey] = []byte(fs.filer.RemoteSourcePath(entry, oldPath))
	} else if copiedRemote != nil && len(newEntry.Extended[filer.ExtRemoteRenameSourceKey]) > 0 {
		// the copy came from the pending source; the new key holds it now.
		// The source itself is left to remote.sync, which deletes it only
		// while it is still the object the rename event recorded
		newEntry.Extended = maps.Clone(newEntry.Extended)
		delete(newEntry.Extended, filer.ExtRemoteRenameSourceKey)
	}
	var writeErr error
	dropsLink := false
	if inPlace {
		var createdParents []*filer.Entry
		var replaced *filer.Entry
		fs.filer.StampEntryCommitTsNs(newEntry)
		replaced, writeErr = fs.filer.ReplaceFileForRename(filer.WithCreatedParents(filer.WithMovedLink(ctx, oldPath), &createdParents), newEntry, maxNameLength)
		// Written over another name of the same file, the file still counts both
		// names: the old one is counted off as it is deleted.
		dropsLink = len(entry.HardLinkId) > 0 && replaced != nil && bytes.Equal(entry.HardLinkId, replaced.HardLinkId)
		// as for a create below: a parent the write had to create again
		// reaches peers through its own event, published before the move
		for _, parent := range createdParents {
			*metadataEvents = append(*metadataEvents, metadataEvent{newEntry: parent})
		}
	} else if skipTargetLookup {
		fs.filer.StampEntryCommitTsNs(newEntry)
		if createErr := fs.filer.Store.InsertEntryKnownAbsent(filer.WithSuppressedMetadataEvents(filer.WithMovedLink(ctx, oldPath)), newEntry); createErr != nil {
			writeErr = fmt.Errorf("insert entry %s: %w", newEntry.FullPath, createErr)
		}
	} else {
		var createdParents []*filer.Entry
		createCtx := filer.WithFailedStampKept(filer.WithCreatedParents(filer.WithMovedLink(ctx, oldPath), &createdParents))
		createErr := fs.filer.CreateEntry(createCtx, newEntry, nil, false, false, signatures, false, maxNameLength)
		// Peers replay events into their own store, so a new parent only
		// reaches them through its own create event, published before the move.
		for _, parent := range createdParents {
			*metadataEvents = append(*metadataEvents, metadataEvent{newEntry: parent, checkParents: fs.filer.TransactionCovers(ctx, parent.FullPath)})
		}
		writeErr = createErr
	}
	if writeErr != nil {
		var createdParents []*filer.Entry
		stored, complete := fs.writtenAnyway(ctx, newEntry, oldPath, &createdParents)
		for _, parent := range createdParents {
			*metadataEvents = append(*metadataEvents, metadataEvent{newEntry: parent})
		}
		if !stored {
			return writeErr
		}
		if !complete {
			// the old name stays, and followers have both as the store does
			*metadataEvents = append(*metadataEvents, metadataEvent{newEntry: newEntry})
			selfEvent = len(*metadataEvents) - 1
			return writeErr
		}
	}
	if inPlace {
		targetGone()
	}
	if dropsLink && newEntry.HardLinkCounter > 1 {
		newEntry.HardLinkCounter-- // what is announced
	}
	*metadataEvents = append(*metadataEvents, metadataEvent{
		oldEntry:        sourceEntry,
		newEntry:        newEntry,
		deleteOldRemote: copiedRemote != nil || deferredCopy,
		checkParents:    !skipTargetLookup && fs.filer.TransactionCovers(ctx, newPath),
		oldStays:        true,
		dropsLink:       dropsLink,
	})
	selfEvent = len(*metadataEvents) - 1
	if writeErr != nil {
		return writeErr
	}
	// Drawn after the write, not the stamp the entry got before it: a listing
	// through another filer can claim a position past that stamp and not have
	// the move. Drawn before the target's chunks are resolved, which can take
	// lookups, so a write that lands meanwhile stays above it. Not the wall
	// clock, which can trail the log's stamps.
	var movedTsNs int64
	if stream != nil {
		movedTsNs = fs.filer.LogFenceTsNs()
	}
	if existingTarget != nil {
		toDelete, err := filer.MinusChunks(ctx, fs.filer.MasterClient.GetLookupFileIdFunction(), existingTarget.GetChunks(), newEntry.GetChunks(), fs.filer.MasterClient)
		if err != nil {
			glog.ErrorfCtx(ctx, "Failed to resolve overwrite target chunks during rename. new: %v, old: %v", filer_pb.FileIdsString(newEntry.GetChunks()), filer_pb.FileIdsString(existingTarget.GetChunks()))
		} else {
			// the target may be one of several hard links to its file: the
			// rename unlinked that name only, and the other names still read
			// the file's chunks
			toDelete = fs.filer.KeepHardLinkedChunks(ctx, existingTarget, newEntry, toDelete)
			if len(toDelete) > 0 {
				// Defer chunk deletion until after CommitTransaction so that a
				// failure in any subsequent step (child moves, oldPath delete,
				// stream send, or the commit itself) leaves the chunks intact for
				// the rolled-back rename.
				*pendingChunkDeletes = append(*pendingChunkDeletes, toDelete...)
			}
		}
	}
	if stream != nil {
		if err := stream.Send(&filer_pb.StreamRenameEntryResponse{
			Directory: string(oldParent),
			EventNotification: &filer_pb.EventNotification{
				// A client tracking a failed empty create needs the revision
				// that actually moved, even if the old name was reused.
				OldEntry: &filer_pb.Entry{
					Name:       entry.Name(),
					CommitTsNs: sourceEntry.CommitTsNs,
				},
				NewEntry:           newEntry.ToProtoEntry(),
				DeleteChunks:       false,
				NewParentPath:      string(newParent),
				IsFromOtherCluster: false,
				Signatures:         nil,
			},
			TsNs: movedTsNs,
		}); err != nil {
			return err
		}
	}
	// Nothing writes a folder's own object to its new key, so the old one stays.
	keepOldRemote := copiedRemote != nil || deferredCopy || entry.IsDirectory()

	if moveFolderSubEntries != nil {
		if moveChildrenErr := moveFolderSubEntries(false); moveChildrenErr != nil {
			return moveChildrenErr
		}
		// removing the old directory on the remote removes every object under
		// its prefix, the copied children's old keys included, which must wait
		// for the commit. Those are deleted one by one after it instead, and
		// nothing else under the prefix is touched.
		for _, event := range (*metadataEvents)[selfEvent+1:] {
			if event.deleteOldRemote {
				keepOldRemote = true
				break
			}
		}
	}

	// delete old entry
	if fs.dropsOldNameLate(ctx, oldPath) {
		(*metadataEvents)[selfEvent].dropOldName, (*metadataEvents)[selfEvent].keepOldRemote = true, keepOldRemote
	} else {
		if !dropsLink {
			ctx = context.WithValue(ctx, "OP", "MV")
		}
		deleteCtx := filer.WithSuppressedMetadataEvents(ctx)
		if keepOldRemote {
			deleteCtx = filer.WithKeepRemoteObject(deleteCtx)
		}
		refuses := fs.filer.RefusesConflictingCommits(ctx, oldPath)
		if !refuses && !entry.IsDirectory() || refuses && len(entry.HardLinkId) == 0 && fs.filer.TransactionCovers(ctx, oldPath) {
			// fileToMove has just read it, or this transaction has, and is refused if
			// another writer changes it.
			deleteCtx = filer.WithKnownEntry(deleteCtx, sourceEntry)
		}
		if deleteErr := fs.deleteMovedName(deleteCtx, oldPath, signatures, func() error { return moveFolderSubEntries(true) }); deleteErr != nil {
			return deleteErr
		}
		(*metadataEvents)[selfEvent].oldStays = false
	}
	return fs.sendOldNameGone(stream, oldPath)
}

// checkedRenameStream marks every response of a rename whose
// fail_if_target_exists this filer checked.
type checkedRenameStream struct {
	filer_pb.SeaweedFiler_StreamRenameEntryServer
}

func (s checkedRenameStream) Send(resp *filer_pb.StreamRenameEntryResponse) error {
	resp.FailIfTargetExistsChecked = true
	return s.SeaweedFiler_StreamRenameEntryServer.Send(resp)
}
