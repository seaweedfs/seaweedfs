package filer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	MsgFailDelNonEmptyFolder = "fail to delete non-empty folder"
)

// ErrNonEmptyFolder is a non-recursive delete refused because the folder still
// has children. The marker leads the message the filer builds for it and is
// never wrapped on the way out, so the path that follows it, which the client
// chose, cannot forge one.
var ErrNonEmptyFolder = errors.New(MsgFailDelNonEmptyFolder)

// DeleteEntryError turns the text of DeleteEntryResponse.Error back into an
// error carrying the condition the filer reported. Call it on the response
// field, before formatting a path around it.
func DeleteEntryError(msg string) error {
	if strings.HasPrefix(msg, MsgFailDelNonEmptyFolder) {
		return &deleteEntryError{msg: msg, cause: ErrNonEmptyFolder}
	}
	return errors.New(msg)
}

// IsNonEmptyFolderError is for callers holding a delete failure that has not
// been wrapped yet: the sentinel when it survived, the leading marker when the
// error only crossed the wire as text.
func IsNonEmptyFolderError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, ErrNonEmptyFolder) || strings.HasPrefix(err.Error(), MsgFailDelNonEmptyFolder)
}

type deleteEntryError struct {
	msg   string
	cause error
}

func (e *deleteEntryError) Error() string { return e.msg }
func (e *deleteEntryError) Unwrap() error { return e.cause }

// ExtKeepRemoteObjectKey marks the entry in the event of a metadata-only
// delete, so the remote write-back daemons leave the remote object alone too.
// It is set on the event only; the store drops it from every write, so a
// client cannot plant it on an entry.
const ExtKeepRemoteObjectKey = "Seaweed-X-Keep-Remote-Object"

// keepsFolderOnly is the value of ExtKeepRemoteObjectKey for a directory that was
// deleted together with the object it held: that object goes, what the remote has
// below the directory stays. Releases without it keep both.
const keepsFolderOnly = "folder"

// IsMetadataOnlyDelete reports a delete event's entry marked by
// WithKeepRemoteObject.
func IsMetadataOnlyDelete(oldEntry *filer_pb.Entry) bool {
	return KeepsRemoteFolder(oldEntry) && string(oldEntry.Extended[ExtKeepRemoteObjectKey]) != keepsFolderOnly
}

// KeepsRemoteFolder reports a delete event's entry, a directory, below which the
// remote objects stay, whether or not the one at its own key does.
func KeepsRemoteFolder(oldEntry *filer_pb.Entry) bool {
	_, marked := oldEntry.GetExtended()[ExtKeepRemoteObjectKey]
	return marked
}

// ExtReplacedByRenameKey marks the entry in the delete event of a file that a
// rename replaced. The event of the rename follows and brings the new file, so a
// filer that applies both to its own store leaves the old one there until then.
// It is set on the event only, like ExtKeepRemoteObjectKey.
const ExtReplacedByRenameKey = "Seaweed-X-Replaced-By-Rename"

// IsReplacedByRename reports a delete event's entry marked with
// ExtReplacedByRenameKey.
func IsReplacedByRename(oldEntry *filer_pb.Entry) bool {
	_, marked := oldEntry.GetExtended()[ExtReplacedByRenameKey]
	return marked
}

// ExtEmptyFolderDeleteKey marks the folder in the event of a delete that was not
// recursive: the folder was empty here. Whoever applies the event elsewhere can
// find entries in it, which the delete was not about. It is set on the event
// only, like ExtKeepRemoteObjectKey.
const ExtEmptyFolderDeleteKey = "Seaweed-X-Empty-Folder-Delete"

// IsEmptyFolderDelete reports a delete event's entry marked with
// ExtEmptyFolderDeleteKey.
func IsEmptyFolderDelete(oldEntry *filer_pb.Entry) bool {
	_, marked := oldEntry.GetExtended()[ExtEmptyFolderDeleteKey]
	return marked
}

// dropEventMarks takes what is set on events only off an entry to store.
func dropEventMarks(entry *Entry) {
	delete(entry.Extended, ExtEndedMountKey)
	delete(entry.Extended, ExtKeepRemoteObjectKey)
	delete(entry.Extended, ExtReplacedByRenameKey)
	delete(entry.Extended, ExtEmptyFolderDeleteKey)
}

type keepRemoteObjectKey struct{}

// WithKeepRemoteObject marks a delete as metadata-only: neither the filer nor
// filer.remote.sync deletes the entry's object on the mounted remote storage.
// Unlike isFromOtherCluster, the metadata event stays an ordinary local
// delete, so replication still carries it.
func WithKeepRemoteObject(ctx context.Context) context.Context {
	return context.WithValue(ctx, keepRemoteObjectKey{}, true)
}

func keepsRemoteObject(ctx context.Context) bool {
	return ctx.Value(keepRemoteObjectKey{}) == true
}

// keepsRemoteFolderOnly reports the delete of a directory that held an object,
// which is deleted on the remote.
func keepsRemoteFolderOnly(ctx context.Context) bool {
	return ctx.Value(keepRemoteObjectKey{}) == keepsFolderOnly
}

// emptyFolderDeleteContext makes deleting a folder that is empty in the filer
// metadata-only when it is under a remote mount. A mount is populated lazily,
// so the folder can still hold remote objects never read, and removing its
// remote directory deletes every object under that prefix.
func (f *Filer) emptyFolderDeleteContext(ctx context.Context, dirPath util.FullPath) context.Context {
	if f.IsUnderRemoteMount(dirPath) {
		return WithKeepRemoteObject(ctx)
	}
	return ctx
}

// folderDeleteContext is emptyFolderDeleteContext for a folder that can hold an
// object at its own key, which is deleted on the remote with it.
func (f *Filer) folderDeleteContext(ctx context.Context, folder *Entry) context.Context {
	if !keepsRemoteObject(ctx) && f.holdsRemotePrefixObject(folder) {
		return context.WithValue(ctx, keepRemoteObjectKey{}, keepsFolderOnly)
	}
	return f.emptyFolderDeleteContext(ctx, folder.FullPath)
}

// IsUnderRemoteMount reports whether p is a remote mount directory or lies under one.
func (f *Filer) IsUnderRemoteMount(p util.FullPath) bool {
	if f.RemoteStorage == nil {
		return false
	}
	// Mount rules are keyed with a trailing slash, so this also matches the mount directory itself.
	_, remoteLoc := f.RemoteStorage.FindMountDirectory(util.FullPath(string(p) + "/"))
	return remoteLoc != nil
}

func deleteEventEntry(ctx context.Context, entry *Entry) *Entry {
	if keepsRemoteFolderOnly(ctx) {
		entry = MarkedForEvent(entry, ExtKeepRemoteObjectKey)
		entry.Extended[ExtKeepRemoteObjectKey] = []byte(keepsFolderOnly)
		return entry
	}
	if !keepsRemoteObject(ctx) {
		return entry
	}
	marked := MarkedForEvent(entry, ExtKeepRemoteObjectKey)
	if ended, ok := ctx.Value(endedMountKey{}).(endedMount); ok && ended.bucket == entry.FullPath {
		marked.Extended[ExtEndedMountKey] = ended.location
	}
	return marked
}

// MarkedForEvent returns a copy of entry with key set, for an event.
func MarkedForEvent(entry *Entry, key string) *Entry {
	marked := entry.ShallowClone()
	marked.Extended = maps.Clone(entry.Extended)
	if marked.Extended == nil {
		marked.Extended = map[string][]byte{}
	}
	marked.Extended[key] = []byte("true")
	return marked
}

type OnChunksFunc func([]*filer_pb.FileChunk) error

func (f *Filer) DeleteEntryMetaAndData(ctx context.Context, p util.FullPath, isRecursive, ignoreRecursiveError, shouldDeleteChunks, isFromOtherCluster bool, signatures []int32, notModifiedAfter time.Time) (err error) {
	return f.deleteEntryMetaAndData(ctx, p, isRecursive, ignoreRecursiveError, shouldDeleteChunks, isFromOtherCluster, signatures, notModifiedAfter, nil)
}

// ParseMultipartPartNumber accepts both numbered and suffixed attempt names.
func ParseMultipartPartNumber(name string) (int, error) {
	prefix, _, _ := strings.Cut(strings.TrimSuffix(name, ".part"), "_")
	return strconv.Atoi(prefix)
}

// ParseSelectedMultipartParts validates selected part attempt names and maps
// each part number to its chosen attempt name.
func ParseSelectedMultipartParts(names []string) (map[int]string, error) {
	selected := make(map[int]string, len(names))
	for _, name := range names {
		if !strings.HasSuffix(name, ".part") || strings.ContainsAny(name, "/\x00") {
			return nil, fmt.Errorf("invalid multipart part name %q", name)
		}
		n, err := ParseMultipartPartNumber(name)
		if err != nil {
			return nil, err
		}
		if _, exists := selected[n]; exists {
			return nil, fmt.Errorf("duplicate multipart part number %d", n)
		}
		selected[n] = name
	}
	return selected, nil
}

type multipartRemoval struct {
	selected map[int]string
	unused   []*Entry
	removed  bool
}

// DeleteMultipartUpload removes upload metadata and returns cleanup for
// superseded attempts of the requested parts. Run it after unlocking,
// even on error: the children can be gone despite a failed parent delete.
func (f *Filer) DeleteMultipartUpload(ctx context.Context, p util.FullPath, names []string, isFromOtherCluster bool, signatures []int32) (func(), error) {
	selected, err := ParseSelectedMultipartParts(names)
	if err != nil {
		return nil, err
	}
	children := &multipartRemoval{selected: selected}
	err = f.deleteEntryMetaAndData(ctx, p, true, false, false, isFromOtherCluster, signatures, time.Time{}, children)
	if !children.removed || len(children.unused) == 0 {
		return nil, err
	}
	return func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), collectionDeleteTimeout)
		defer cancel()
		for _, child := range children.unused {
			f.DeleteChunks(cleanupCtx, child.FullPath, child.GetChunks())
		}
	}, err
}

type knownEntryKey struct{}

// WithKnownEntry has a delete go by entry, which its caller has just read, and not
// read it again.
func WithKnownEntry(ctx context.Context, entry *Entry) context.Context {
	return context.WithValue(ctx, knownEntryKey{}, entry)
}

func (f *Filer) deleteEntryMetaAndData(ctx context.Context, p util.FullPath, isRecursive, ignoreRecursiveError, shouldDeleteChunks, isFromOtherCluster bool, signatures []int32, notModifiedAfter time.Time, children *multipartRemoval) (err error) {
	if p == "/" {
		return nil
	}

	ctx = f.syncWriteContext(ctx, p)

	entry, known := ctx.Value(knownEntryKey{}).(*Entry)
	// The transaction that has found a file goes on to delete it.
	var begun context.Context
	defer func() {
		if begun != nil {
			f.RollbackTransaction(begun)
		}
	}()
	if !known && children == nil && f.deletesFilesInTransaction(ctx, p) {
		if begun, err = f.BeginTransaction(ctx); err != nil {
			return err
		}
		entry, err = f.FindEntry(begun, p)
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) && !errors.Is(err, ErrTransactionConflict) {
			return err
		}
		if known = err == nil; !known || entry.IsDirectory() || entry.Remote != nil || len(entry.HardLinkId) > 0 {
			f.RollbackTransaction(begun)
			begun = nil
		}
	}
	if !known {
		if entry, err = f.FindEntryForOverwrite(ctx, p); err != nil {
			return err
		}
	}
	ctx, entry, release, err := f.Store.(*FilerStoreWrapper).holdLinkOfName(ctx, p, entry)
	if err != nil {
		return err
	}
	defer release()
	if entry == nil {
		return filer_pb.ErrNotFound
	}
	if !isFromOtherCluster {
		if err := CheckLockMark(ctx, entry, nil); err != nil {
			return err
		}
	}
	if !notModifiedAfter.IsZero() && entry.Attr.Mtime.After(notModifiedAfter) {
		return nil
	}
	if !isRecursive && entry.IsDirectory() {
		ctx = f.folderDeleteContext(ctx, entry)
	}
	isDeleteCollection := f.IsBucket(entry)
	collectionName := ""
	releaseBucketName := func(context.Context) {}
	if isDeleteCollection {
		collectionName = f.bucketCollection(ctx, entry.Name())
		releaseBucketName = f.holdBucketName(ctx, entry.Name())
	}
	// A preserved collection outlives the bucket, so its chunks are collected
	// per entry rather than dropped wholesale with it.
	dropsCollection := isDeleteCollection && collectionName != ""
	if isDeleteCollection && isRecursive {
		ctx = context.WithValue(ctx, bucketDeleteKey{}, true)
		if ctx, err = f.endBucketMounts(ctx, p); err != nil {
			return err
		}
	}
	if isRecursive && ctx.Value(storeTransactionKey{}) == nil {
		ctx = context.WithValue(ctx, recursiveDeleteKey{}, &recursiveDelete{slots: make(chan struct{}, foldersAtOnce-1), links: util.NewLockTable[string]()})
	}
	if entry.IsDirectory() {
		// delete the folder children, not including the folder itself
		err = f.doBatchDeleteFolderMetaAndData(ctx, entry, isRecursive, ignoreRecursiveError, shouldDeleteChunks && !dropsCollection, isDeleteCollection && (dropsCollection || !shouldDeleteChunks), isFromOtherCluster, signatures, children)
		if err != nil {
			glog.V(2).InfofCtx(ctx, "delete directory %s: %v", p, err)
			if errors.Is(err, ErrNonEmptyFolder) {
				return err
			}
			return fmt.Errorf("delete directory %s: %w", p, err)
		}
	}

	// delete the file or folder
	if children == nil && f.deletesInTransaction(ctx, entry) {
		// the chunks deleted below are those of the entry the delete's own
		// transaction read and removed, not of the one read above
		goOn := begun
		begun = nil // deleteFileInTransaction ends it
		if entry, err = f.deleteFileInTransaction(ctx, goOn, entry, shouldDeleteChunks, isFromOtherCluster, signatures, notModifiedAfter); err != nil || entry == nil {
			return err
		}
	} else {
		err = f.doDeleteEntryMetaAndData(ctx, entry, shouldDeleteChunks, isFromOtherCluster, signatures)
		// The children are gone even if the directory marker survives.
		// Announce them before the parent, never announce a failed delete.
		if children != nil && entry.IsDirectory() {
			children.removed = true
			for _, child := range children.unused {
				f.NotifyUpdateEvent(ctx, deleteEventEntry(ctx, child), nil, true, isFromOtherCluster, nil)
			}
			if err == nil {
				f.NotifyUpdateEvent(ctx, deleteEventEntry(ctx, entry), nil, false, isFromOtherCluster, signatures)
			}
		}
		if err != nil {
			return fmt.Errorf("delete file %s: %w", p, err)
		}
		// A store that keeps each bucket apart has dropped what the bucket held.
		if entry.IsDirectory() && !isRecursive && !(isDeleteCollection && f.Store.CanDropWholeBucket()) {
			if err = f.keepFolderWrittenTo(ctx, entry, shouldDeleteChunks); err != nil {
				return err
			}
		} else if entry.IsDirectory() && isRecursive && !isDeleteCollection {
			deletedTsNs := f.LogFenceTsNs()
			if f.putBackFoldersWrittenTo(ctx, []*Entry{entry}) {
				f.announceWhatIsIn(withoutMetadataEventSink(WithoutRemoteFetch(context.WithoutCancel(ctx))), entry.FullPath, deletedTsNs)
			}
		}
	}

	if shouldDeleteChunks && !dropsCollection {
		f.deleteUnlinkedChunks(ctx, p, entry)
	}

	if isDeleteCollection {
		if collectionName != "" {
			// the entry is already gone: a caller that hung up must not leave the
			// collection behind, so this cleanup outlives the request -- bounded all
			// the same, or a master that is down parks this handler indefinitely and
			// every client retry behind it parks another
			collectionCtx, cancelCollection := context.WithTimeout(context.WithoutCancel(ctx), collectionDeleteTimeout)
			if err := f.dropBucketCollection(collectionCtx, collectionName); err != nil {
				glog.Warningf("bucket %s is deleted but the deletion of its collection %s is not confirmed: %v", entry.Name(), collectionName, err)
				releaseBucketName = func(context.Context) {} // not while there are volumes of it
			}
			cancelCollection()
		}
		releaseBucketName(context.WithoutCancel(ctx))
		// drop bucket-labeled series held by this process; the S3 gateway
		// only cleans its own registry
		stats.DeleteBucketMetrics(entry.Name())
	}

	return nil
}

// deletesInTransaction reports whether the delete of entry, a file, reads it
// again and deletes it in one store transaction of its own: the store refuses
// a commit over a change made since the transaction began, and its transaction
// covers the entry. A caller's transaction already decides, and a file with a
// remote object or under a remote mount keeps its path: a remote delete cannot
// be rolled back.
func (f *Filer) deletesInTransaction(ctx context.Context, entry *Entry) bool {
	return !entry.IsDirectory() && entry.Remote == nil && f.deletesFilesInTransaction(ctx, entry.FullPath)
}

// deletesFilesInTransaction is deletesInTransaction for a file at p that has no
// remote object.
func (f *Filer) deletesFilesInTransaction(ctx context.Context, p util.FullPath) bool {
	fsw, ok := f.Store.(*FilerStoreWrapper)
	return ok && ctx.Value(storeTransactionKey{}) == nil && fsw.refusesConflictingCommits(ctx, p) && fsw.transactionCovers(p) &&
		!f.IsUnderRemoteMount(p)
}

// deleteFileInTransaction reads the file at read's path again and deletes it
// in one store transaction, run again while the store refuses the commit, and
// returns the entry that transaction deleted: the one whose chunks the caller
// may delete. Another filer may have renamed, replaced or deleted the file
// since read; a file gone by then is filer_pb.ErrNotFound. A nil entry without
// an error means the file was modified after notModifiedAfter and stays. The
// first run goes on with begun, unless that is nil: the transaction that the
// caller has read the file in.
func (f *Filer) deleteFileInTransaction(ctx, begun context.Context, read *Entry, shouldDeleteChunks, isFromOtherCluster bool, signatures []int32, notModifiedAfter time.Time) (deleted *Entry, err error) {
	p := read.FullPath
	if len(read.HardLinkId) > 0 {
		defer f.Store.(*FilerStoreWrapper).holdLinkRecord(read.HardLinkId)()
	}
	for attempt := 1; ; attempt++ {
		txCtx := begun
		if deleted, err = read, nil; attempt > 1 || begun == nil {
			if txCtx, err = f.BeginTransaction(ctx); err != nil {
				return nil, fmt.Errorf("delete file %s: %w", p, err)
			}
			deleted, err = f.Store.FindEntry(txCtx, p)
		}
		var refusal error
		if err == nil {
			if !isFromOtherCluster {
				refusal = CheckLockMark(ctx, deleted, nil)
			}
			switch {
			case refusal != nil:
			case deleted.IsDirectory() || deleted.Remote != nil:
				err = fmt.Errorf("it became a directory or remote-backed while it was deleted")
			case !notModifiedAfter.IsZero() && deleted.Attr.Mtime.After(notModifiedAfter):
				f.RollbackTransaction(txCtx)
				return nil, nil
			default:
				if err = f.deleteStoredEntry(txCtx, deleted); err != nil {
					err = fmt.Errorf("filer store delete: %w", err)
				} else if err = f.CommitTransaction(txCtx); err == nil {
					f.NotifyUpdateEvent(ctx, deleteEventEntry(ctx, deleted), nil, shouldDeleteChunks, isFromOtherCluster, signatures)
					return deleted, nil
				}
			}
		}
		f.RollbackTransaction(txCtx)
		if refusal != nil {
			return nil, refusal
		}
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil, filer_pb.ErrNotFound
		}
		if !errors.Is(err, ErrTransactionConflict) || attempt == ConflictAttempts {
			return nil, fmt.Errorf("delete file %s: %w", p, err)
		}
		glog.V(1).InfofCtx(ctx, "delete %s: running it again (%d of %d) after a concurrent write: %v", p, attempt+1, ConflictAttempts, err)
		f.NoteLinkConflict(read.HardLinkId)
		WaitAfterConflict(attempt)
	}
}

// AnnounceDeletedEntry finishes a delete that ran inside a store transaction
// with its event suppressed and its chunks kept: once the commit is through, it
// announces entry and deletes its chunks unless another hard link reads them.
func (f *Filer) AnnounceDeletedEntry(ctx context.Context, entry *Entry, shouldDeleteChunks, isFromOtherCluster bool, signatures []int32) {
	f.NotifyUpdateEvent(ctx, deleteEventEntry(ctx, entry), nil, shouldDeleteChunks, isFromOtherCluster, signatures)
	if shouldDeleteChunks {
		f.deleteUnlinkedChunks(ctx, entry.FullPath, entry)
	}
}

// deleteUnlinkedChunks deletes the chunks of entry, a name the store has just
// deleted, unless another hard link still reads them.
func (f *Filer) deleteUnlinkedChunks(ctx context.Context, p util.FullPath, entry *Entry) {
	if len(entry.HardLinkId) == 0 || f.lastLinkDropped(ctx, entry) {
		f.DeleteChunks(ctx, p, entry.GetChunks())
	}
}

// chunkOwner is a child of a folder being deleted and the chunks to delete with it.
type chunkOwner struct {
	path   util.FullPath
	chunks []*filer_pb.FileChunk
	fsync  bool
}

// deleteChunksOfRemovedChildren deletes the chunks of the owners that the store
// no longer lists in dir. A store that removes a folder's children in several
// transactions has dropped some of them when it fails, and a retried delete
// lists only the survivors, so nothing else would free these chunks. An owner
// that is still listed keeps its chunks for the delete that is still to come,
// and so does a name written again meanwhile. If dir cannot be listed, nothing
// is deleted: leaking chunks is better than deleting ones still referenced.
//
// The folder is listed again page by page rather than each owner looked up,
// so a folder of many children costs a pass over its pages, not one round trip
// per child.
func (f *Filer) deleteChunksOfRemovedChildren(ctx context.Context, dir util.FullPath, owners []chunkOwner) {
	if len(owners) == 0 {
		return
	}
	// Inside the caller's store transaction the listing would show the
	// transaction's own deletes, and its rollback brings the children back.
	if ctx.Value(storeTransactionKey{}) != nil {
		return
	}
	listed := make(map[util.FullPath]bool, len(owners))
	for _, owner := range owners {
		listed[owner.path] = false
	}
	lastFileName := ""
	listCtx := context.WithValue(ctx, listNamesKey{}, true)
	for {
		count := 0
		_, err := f.Store.ListDirectoryEntries(listCtx, dir, lastFileName, false, PaginationSize, func(entry *Entry) (bool, error) {
			count++
			// the stored name: Name() replaces bytes that are not UTF-8, and a
			// cursor of the replacement would list the same page again
			_, lastFileName = path.Split(string(entry.FullPath))
			if _, ok := listed[entry.FullPath]; ok {
				listed[entry.FullPath] = true
			}
			return true, nil
		})
		if err != nil {
			glog.WarningfCtx(ctx, "list folder %s after a failed delete, keeping the chunks of its removed children: %v", dir, err)
			return
		}
		if count < PaginationSize {
			break
		}
	}
	var chunks, fsyncChunks []*filer_pb.FileChunk
	for _, owner := range owners {
		if listed[owner.path] {
			continue
		}
		if owner.fsync {
			fsyncChunks = append(fsyncChunks, owner.chunks...)
		} else {
			chunks = append(chunks, owner.chunks...)
		}
	}
	f.doDeleteChunks(ctx, dir, chunks, false)
	f.doDeleteChunks(ctx, dir, fsyncChunks, true)
}

// foldersAtOnce is how many folders a recursive delete works on at the same time.
const foldersAtOnce = 16

// recursiveDelete is what the goroutines of one recursive delete share.
type recursiveDelete struct {
	slots chan struct{}           // has room for each goroutine besides the first one
	links *util.LockTable[string] // has two names of one file deleted one after the other
}

// recursiveDeleteKey holds the *recursiveDelete, except in a store transaction, which
// is for one goroutine.
type recursiveDeleteKey struct{}

// severalAtOnce calls do with 0 to n-1, as many at the same time as the recursive
// delete of ctx has room for, and returns what they returned. What finds no room is done
// right here, so a do that calls this again never waits for it. So is the last one: there
// is nothing else to do. With stopAtError no more are begun once one has failed.
func severalAtOnce(ctx context.Context, n int, stopAtError bool, do func(i int) error) (errs []error) {
	var slots chan struct{}
	if shared, ok := ctx.Value(recursiveDeleteKey{}).(*recursiveDelete); ok {
		slots = shared.slots
	}
	errs = make([]error, n)
	var failed atomic.Bool
	doOne := func(i int) {
		if errs[i] = do(i); errs[i] != nil {
			failed.Store(true)
		}
	}
	var others sync.WaitGroup
	defer others.Wait()
	for i := 0; i < n && !(stopAtError && failed.Load()); i++ {
		if i < n-1 {
			select {
			case slots <- struct{}{}:
				others.Add(1)
				go func() {
					defer others.Done()
					defer func() { <-slots }()
					doOne(i)
				}()
				continue
			default:
			}
		}
		doOne(i)
	}
	return errs
}

// doBatchDeleteFolderMetaAndData deletes what the folder entry holds; the
// folder's own entry is left to the caller.
//
// ignoreRecursiveError goes on past a child that fails. A folder below that the
// store failed to empty keeps its entry even so, as does every folder above it:
// without them nothing would list, delete or free what is still in there. None
// of them is swept, and the error reaches the caller, whose next delete finds
// the rest.
func (f *Filer) doBatchDeleteFolderMetaAndData(ctx context.Context, entry *Entry, isRecursive, ignoreRecursiveError, shouldDeleteChunks, isDeletingBucket, isFromOtherCluster bool, signatures []int32, children *multipartRemoval) (err error) {

	var dirTombstoneTs int64
	if isRecursive && !keepsRemoteObject(ctx) {
		// Tombstone the directory before its children: when the store drops
		// the subtree without listing it, or a child error aborts the walk,
		// the ancestor tombstone still covers every descendant.
		dirTombstoneTs = f.LogFenceTsNs()
		f.noteRemoteDeletion(entry.FullPath, true, dirTombstoneTs)
	}

	//collect all the chunks of this layer and delete them together at the end
	var chunksToDelete, fsyncChunksToDelete []*filer_pb.FileChunk
	// the children behind those chunks, for a store that fails half way
	var chunkOwners []chunkOwner
	collectChunks := func(sub *Entry) {
		subRule := f.FilerConf.MatchStorageRule(string(sub.FullPath))
		if !shouldDeleteChunks || subRule.DisableChunkDeletion || len(sub.GetChunks()) == 0 {
			return
		}
		if subRule.GetFsync() {
			fsyncChunksToDelete = append(fsyncChunksToDelete, sub.GetChunks()...)
		} else {
			chunksToDelete = append(chunksToDelete, sub.GetChunks()...)
		}
		chunkOwners = append(chunkOwners, chunkOwner{sub.FullPath, sub.GetChunks(), subRule.GetFsync()})
	}
	// the children whose inode rows the store does not delete with them
	var indexed []*Entry
	noteIndexed := func(sub *Entry) {
		if sub.Indexed {
			indexed = append(indexed, &Entry{FullPath: sub.FullPath, Attr: Attr{Inode: sub.Inode, Indexed: true, IndexedFromRoot: sub.IndexedFromRoot}})
		}
	}
	emptyFolder := func(sub *Entry) (err error) {
		// the sink is for one goroutine, and the event of entry, which comes last
		subCtx, isBucket := withoutMetadataEventSink(ctx), f.IsBucket(sub)
		if isBucket {
			if subCtx, err = f.endBucketMounts(subCtx, sub.FullPath); err != nil {
				return err
			}
		}
		if !keepsRemoteObject(subCtx) {
			f.noteRemoteDeletion(sub.FullPath, true, f.LogFenceTsNs())
		}
		return f.doBatchDeleteFolderMetaAndData(subCtx, sub, isRecursive, ignoreRecursiveError, shouldDeleteChunks, isBucket, isFromOtherCluster, nil, nil)
	}
	// the folders below that were emptied, for another look
	var emptied []*Entry
	looksAgain := isRecursive && ctx.Value(bucketDeleteKey{}) == nil && f.othersWriteToStore(ctx)
	// Another filer can make a folder here while the walk is in those below. The
	// sweep takes only the folder's own entry, so the walk ends when a listing has
	// no new one, or after a few: somebody can go on making them.
	var walked map[util.FullPath]bool
	listings := 0
	// why the first folder below that is not empty yet could not be emptied
	var leftBelow error
	lastFileName := ""
	includeLastFile := false
	// A store that keeps each bucket apart drops a deleted bucket whole, so
	// only a non-recursive delete lists it, to refuse one that has children.
	dropsWholeBucket := isDeletingBucket && f.Store.CanDropWholeBucket()
	listedChildren := !dropsWholeBucket || !isRecursive
	pageSize := PaginationSize
	if !isRecursive {
		pageSize = 1 // is enough to refuse it
	}
	if listedChildren {
		for {
			entries, _, err := f.ListDirectoryEntries(ctx, entry.FullPath, lastFileName, includeLastFile, int64(pageSize), "", "", "")
			if err != nil {
				// nothing was deleted; a leftover tombstone would hide the
				// still-existing remote children
				f.unnoteRemoteDeletion(entry.FullPath, dirTombstoneTs)
				glog.ErrorfCtx(ctx, "list folder %s: %v", entry.FullPath, err)
				return fmt.Errorf("list folder %s: %w", entry.FullPath, err)
			}
			if lastFileName == "" && !isRecursive && len(entries) > 0 {
				// only for first iteration in the loop
				glog.V(2).InfofCtx(ctx, "deleting a folder %s has children: %+v ...", entry.FullPath, entries[0].Name())
				return fmt.Errorf("%w: %s", ErrNonEmptyFolder, entry.FullPath)
			}

			// The folders first: a file is announced as gone before it is, and stays
			// if one of them cannot be emptied.
			var folders []*Entry
			for _, sub := range entries {
				if sub.IsDirectory() && !walked[sub.FullPath] {
					folders = append(folders, sub)
				}
			}
			folderErrs := severalAtOnce(ctx, len(folders), !ignoreRecursiveError, func(i int) error { return emptyFolder(folders[i]) })
			if i := slices.IndexFunc(folderErrs, func(err error) bool { return err != nil }); i >= 0 {
				if !ignoreRecursiveError {
					return folderErrs[i]
				}
				if leftBelow == nil {
					leftBelow = folderErrs[i]
				}
			}

			for _, sub := range entries {
				_, lastFileName = path.Split(string(sub.FullPath))
				if walked != nil && (!sub.IsDirectory() || walked[sub.FullPath]) {
					continue
				}
				if sub.IsDirectory() {
					err, folderErrs = folderErrs[0], folderErrs[1:]
					noteIndexed(sub)
					// An object with keys below it has chunks. With a link id, other
					// names can have the same ones, and no count says so.
					if err == nil && len(sub.HardLinkId) == 0 {
						collectChunks(sub)
					}
					if err == nil && looksAgain {
						emptied = append(emptied, &Entry{FullPath: sub.FullPath, Attr: sub.Attr})
					}
				} else {
					if leftBelow != nil {
						// it stays for the next delete, so nobody is told that it is gone
						continue
					}
					if !keepsRemoteObject(ctx) {
						f.noteRemoteDeletion(sub.FullPath, false, f.LogFenceTsNs())
					}
					if !isFromOtherCluster && !keepsRemoteObject(ctx) {
						if _, remoteErr := f.maybeDeleteFromRemote(ctx, sub); remoteErr != nil {
							glog.Warningf("remote delete child %s: %v", sub.FullPath, remoteErr)
							if !ignoreRecursiveError {
								err = remoteErr
							}
						}
					}
					if err != nil && !ignoreRecursiveError {
						return err
					}
					if children != nil && len(sub.HardLinkId) == 0 {
						// Match the stored name, not its UTF-8 replacement in the listing.
						_, name := path.Split(string(sub.FullPath))
						n, parseErr := ParseMultipartPartNumber(name)
						if keep, ok := children.selected[n]; parseErr == nil && ok && keep != name && strings.HasSuffix(name, ".part") {
							children.unused = append(children.unused, sub)
							// The batch replaces individual deletes; honor a child's fsync rule.
							if !SyncWrite(ctx) {
								ctx = f.syncWriteContext(ctx, sub.FullPath)
							}
							continue
						}
					}
					if len(sub.HardLinkId) == 0 {
						f.NotifyUpdateEvent(ctx, deleteEventEntry(ctx, sub), nil, shouldDeleteChunks, isFromOtherCluster, nil)
					}
					if len(sub.HardLinkId) != 0 {
						// it goes now, the way a single delete takes it;
						// DeleteFolderChildren below takes the other children
						if err = f.deleteLinkedName(ctx, sub, shouldDeleteChunks, isFromOtherCluster); err != nil && ignoreRecursiveError {
							// it goes with the others after all; without the count,
							// a mount takes the file for gone and drops its writes
							f.NotifyUpdateEvent(ctx, deleteEventEntry(ctx, sub), nil, shouldDeleteChunks, isFromOtherCluster, nil)
						}
					} else {
						noteIndexed(sub)
						collectChunks(sub)
					}
				}
				if err != nil && !ignoreRecursiveError {
					return err
				}
			}

			if len(entries) < pageSize {
				listings++
				// an upload has no folders
				if !looksAgain || children != nil || leftBelow != nil || len(walked) == len(emptied) || listings > 3 {
					break
				}
				walked = make(map[util.FullPath]bool, len(emptied))
				for _, sub := range emptied {
					walked[sub.FullPath] = true
				}
				lastFileName = ""
			}
		}
	}

	glog.V(3).InfofCtx(ctx, "deleting directory %v delete chunks: %v", entry.FullPath, shouldDeleteChunks)

	if leftBelow != nil {
		return leftBelow
	}

	// A bucket that is not empty stays mounted. Nobody is told of the deletion yet.
	if !isRecursive && f.IsBucket(entry) {
		if ctx, err = f.endBucketMounts(ctx, entry.FullPath); err != nil {
			return err
		}
	}

	// a non-recursive delete proved the folder empty above and sweeps only to
	// free an empty bucket the store keeps apart
	if isRecursive || dropsWholeBucket {
		if storeDeletionErr := f.Store.DeleteFolderChildren(ctx, entry.FullPath); storeDeletionErr != nil {
			if !f.FilerConf.MatchStorageRule(string(entry.FullPath)).DisableChunkDeletion {
				f.deleteChunksOfRemovedChildren(ctx, entry.FullPath, chunkOwners)
			}
			return fmt.Errorf("filer store delete: %w", storeDeletionErr)
		}
		f.Store.DropInodeRows(ctx, indexed)
		f.putBackFoldersWrittenTo(ctx, emptied)
	}

	var remoteErr error
	if !isFromOtherCluster && !keepsRemoteObject(ctx) {
		// a folder below that keeps its entry for this is found by the next delete
		remoteErr = f.deletePrefixObjectFromRemote(ctx, entry)
	}
	if keepsRemoteFolderOnly(ctx) && remoteErr == nil {
		f.noteRemoteDeletion(entry.FullPath, false, f.LogFenceTsNs())
	}

	if children == nil && remoteErr == nil {
		deleted := deleteEventEntry(ctx, entry)
		if !isRecursive {
			deleted = MarkedForEvent(deleted, ExtEmptyFolderDeleteKey)
		}
		f.NotifyUpdateEvent(ctx, deleted, nil, shouldDeleteChunks, isFromOtherCluster, signatures)
	}
	if !f.FilerConf.MatchStorageRule(string(entry.FullPath)).DisableChunkDeletion {
		// a child's own path decides fsync, as when it is deleted alone
		f.doDeleteChunks(ctx, entry.FullPath, chunksToDelete, false)
		f.doDeleteChunks(ctx, entry.FullPath, fsyncChunksToDelete, true)
	}

	return remoteErr
}

func (f *Filer) doDeleteEntryMetaAndData(ctx context.Context, entry *Entry, shouldDeleteChunks bool, isFromOtherCluster bool, signatures []int32) (err error) {

	glog.V(3).InfofCtx(ctx, "deleting entry %v, delete chunks: %v", entry.FullPath, shouldDeleteChunks)

	// doBatchDeleteFolderMetaAndData has dealt with the object of a folder.
	keepsRemote := keepsRemoteObject(ctx) || keepsRemoteFolderOnly(ctx)
	if !isFromOtherCluster && !keepsRemote {
		if _, remoteDeletionErr := f.maybeDeleteFromRemote(ctx, entry); remoteDeletionErr != nil {
			return remoteDeletionErr
		}
	}

	// A metadata-only delete owes the remote nothing, so lazy reads stay open.
	if !keepsRemote {
		f.noteRemoteDeletion(entry.FullPath, entry.IsDirectory(), f.LogFenceTsNs())
	}

	if storeDeletionErr := f.deleteStoredEntry(ctx, entry); storeDeletionErr != nil {
		return fmt.Errorf("filer store delete: %w", storeDeletionErr)
	}

	if !entry.IsDirectory() {
		f.NotifyUpdateEvent(ctx, deleteEventEntry(ctx, entry), nil, shouldDeleteChunks, isFromOtherCluster, signatures)
	}

	return nil
}

// bucketDeleteKey marks the delete of a bucket with all that is in it. What is written to
// it meanwhile goes with its collection, and must not bring the bucket back.
type bucketDeleteKey struct{}

// SetStoreShared has shared tell whether other filers run on this filer's store.
func (f *Filer) SetStoreShared(shared func() bool) {
	f.storeShared = shared
}

// othersWriteToStore reports whether another filer can write to the store during a delete.
func (f *Filer) othersWriteToStore(ctx context.Context) bool {
	return f.storeShared != nil && ctx.Value(storeTransactionKey{}) == nil && f.storeShared()
}

// putBackFoldersWrittenTo is keepFolderWrittenTo for the folders that a recursive delete
// has removed. Another filer on the store can have written an entry to one of them after it
// was emptied and before it was gone, and found the folder still there. The folder is made
// again for such an entry, without the object that it may have been. When the folder above
// goes next, that is put back in turn, as it is not empty then.
func (f *Filer) putBackFoldersWrittenTo(ctx context.Context, folders []*Entry) (putBack bool) {
	if len(folders) == 0 || !f.othersWriteToStore(ctx) {
		return false
	}
	var written atomic.Bool
	ctx = withoutMetadataEventSink(WithoutRemoteFetch(context.WithoutCancel(ctx)))
	severalAtOnce(ctx, len(folders), false, func(i int) error {
		folder := folders[i]
		stored, err := f.FirstStoredIn(ctx, folder.FullPath)
		if stored != nil {
			written.Store(true)
			attr := folder.Attr
			attr.Mime, attr.Md5, attr.FileSize = "", nil, 0
			// no limit on the name: the folder was stored under it
			err = f.CreateEntry(ctx, &Entry{FullPath: folder.FullPath, Attr: attr}, nil, true, false, nil, false, 0)
		}
		if err != nil && !errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
			glog.WarningfCtx(ctx, "look into folder %s again after its delete: %v", folder.FullPath, err)
		}
		return nil
	})
	return written.Load()
}

// announceWhatIsIn sends the events of what was written below folder once more. Whoever
// follows the events has deleted it again with the folder. An event has the stamp of what it
// shows, or deletedTsNs if the folder was deleted after that. So every later write or delete
// is newer, whichever is sent first.
func (f *Filer) announceWhatIsIn(ctx context.Context, folder util.FullPath, deletedTsNs int64) {
	for lastFileName := ""; ; {
		entries, hasMore, err := f.ListDirectoryEntries(ctx, folder, lastFileName, false, PaginationSize, "", "", "")
		if err != nil {
			glog.WarningfCtx(ctx, "list folder %s, written to while it was deleted: %v", folder, err)
			return
		}
		for _, entry := range entries {
			_, lastFileName = path.Split(string(entry.FullPath))
			f.announceStored(ctx, entry, deletedTsNs)
			if entry.IsDirectory() {
				f.announceWhatIsIn(ctx, entry.FullPath, deletedTsNs)
			}
		}
		if !hasMore {
			return
		}
	}
}

// announceStored sends the create event of entry, which was just listed. Another filer can
// have changed or deleted it since, and sent the event of that first. Who applies
// the events as they come, like filer.sync, does not go by their stamps, so the entry is read
// once more and followed until it is as announced.
func (f *Filer) announceStored(ctx context.Context, entry *Entry, deletedTsNs int64) {
	for {
		tsNs := max(entry.CommitTsNs, deletedTsNs)
		f.NotifyUpdateEvent(withMutationTsNs(ctx, tsNs), nil, entry, false, false, nil)
		stored, err := f.Store.FindEntry(ctx, entry.FullPath)
		gone := errors.Is(err, filer_pb.ErrNotFound)
		if gone {
			f.NotifyUpdateEvent(withMutationTsNs(ctx, tsNs+1), entry, nil, false, false, nil)
			if stored, err = f.Store.FindEntry(ctx, entry.FullPath); errors.Is(err, filer_pb.ErrNotFound) {
				return
			}
		}
		if err != nil {
			glog.WarningfCtx(ctx, "read %s again after its event: %v", entry.FullPath, err)
			return
		}
		if !gone && stored.CommitTsNs == entry.CommitTsNs {
			return
		}
		entry = stored
	}
}

// keepFolderWrittenTo looks at folder again after a delete that found it empty
// has removed it. The path locks are per filer, so another filer on the same
// store can have written an entry there between the two steps, and no listing
// shows an entry whose folder is gone. If the folder holds something now, it is
// put back as it was, unless the writer has made it again already, and the
// delete is refused as for any folder that is not empty.
//
// A writer looks for the folder after its write (see CreateEntry), so whichever
// of the two acts second sees what the other did. A folder that cannot be
// listed stays deleted.
//
// The delete's event went out before the removal, so it comes before the event
// of whoever makes the folder again, here or on another filer.
func (f *Filer) keepFolderWrittenTo(ctx context.Context, folder *Entry, shouldDeleteChunks bool) error {
	if ctx.Value(storeTransactionKey{}) != nil {
		// A rename deletes the folder it has moved, or the empty one it is about
		// to replace.
		return nil
	}
	// The folder is gone, so a caller that hung up does not end this.
	ctx = WithoutRemoteFetch(context.WithoutCancel(ctx))
	written, err := f.FirstStoredIn(ctx, folder.FullPath)
	if err != nil {
		glog.WarningfCtx(ctx, "list folder %s again after its delete: %v", folder.FullPath, err)
		return nil
	}
	if written == nil {
		return nil
	}
	kept := folder.ShallowClone()
	if keepsRemoteFolderOnly(ctx) {
		kept.dropRemoteObject()
	}
	// no limit on the name: the folder was stored under it
	err = f.CreateEntry(ctx, kept, nil, true, false, nil, false, 0)
	if errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
		// Nothing reads the deleted folder's chunks now, unless another delete
		// of the same folder has put it back.
		if shouldDeleteChunks && len(folder.GetChunks()) > 0 && !f.FilerConf.MatchStorageRule(string(folder.FullPath)).DisableChunkDeletion {
			if stored, findErr := f.FindEntry(ctx, folder.FullPath); findErr == nil {
				f.DeleteChunksIfNotNew(ctx, folder, stored)
			} else {
				glog.WarningfCtx(ctx, "keep chunks %v of deleted folder %s: %v", filer_pb.FileIdsString(folder.GetChunks()), folder.FullPath, findErr)
			}
		}
	} else if err != nil {
		return fmt.Errorf("put back folder %s, written to while it was deleted: %w", folder.FullPath, err)
	}
	return fmt.Errorf("%w: %s", ErrNonEmptyFolder, folder.FullPath)
}

// FirstStoredIn returns the first entry the store has in folder, or nil. It passes
// over expired ones, as a listing does, and leaves them there.
func (f *Filer) FirstStoredIn(ctx context.Context, folder util.FullPath) (first *Entry, err error) {
	for lastFileName := ""; ; {
		count := 0
		_, err = f.Store.ListDirectoryPrefixedEntries(ctx, folder, lastFileName, false, PaginationSize, "", func(entry *Entry) (bool, error) {
			count++
			// the stored name: Name() replaces bytes that are not UTF-8
			_, lastFileName = path.Split(string(entry.FullPath))
			if listingExpired(entry) {
				return true, nil
			}
			first = entry
			return false, nil
		})
		if err != nil || first != nil || count < PaginationSize {
			return first, err
		}
	}
}

// collectionDeleteTimeout bounds the collection delete a bucket entry's own
// delete leaves behind, which carries no deadline of its own. It bounds the wait
// and not the work: the master keeps deleting on its own fan-out once asked, so
// giving up costs the confirmation. Short enough that the S3 client waiting on
// the bucket delete, which pays this and then the gateway's own follow-up
// DeleteCollection, still has retry budget left.
const collectionDeleteTimeout = 15 * time.Second

// bucketCollection resolves the collection a bucket's objects land in
// through the same chain the write path uses -- a grouped gateway's explicit
// collection, then the storage rules, then the bucket name -- and reports it
// only when nothing outside the bucket can still route into it. A shared
// collection must survive the bucket delete: dropping it removes volumes
// other paths still write to. A listing failure keeps the collection, the
// safe side of an unknown.
func (f *Filer) bucketCollection(ctx context.Context, bucket string) (collection string) {
	rules := f.FilerConf.Snapshot()
	collection = f.collectionOfBucket(rules, bucket)

	// Rule-less writes outside buckets fall back to the filer's default
	// collection, so a bucket resolving there shares it with them. The
	// metadata-log collections back internal log volumes, and the default one
	// can serve other filers even when this one logs elsewhere.
	if _, isMetaLog := MetaLogCollectionGroup(collection); isMetaLog || collection == f.metaLogCollection {
		return ""
	}
	if f.metaLogTargetCollection != "" && collection == f.metaLogTargetCollection {
		return ""
	}

	if shared, err := f.isSharedCollection(ctx, rules, bucket, collection); err != nil {
		glog.ErrorfCtx(ctx, "find other users of collection %s: %v", collection, err)
		return ""
	} else if shared {
		return ""
	}
	return collection
}

// isSharedCollection reports whether a rule, a mark or another bucket says that
// others than bucket use its collection.
func (f *Filer) isSharedCollection(ctx context.Context, rules StorageRules, bucket, collection string) (bool, error) {
	bucketDir := f.DirBucketsPath + "/" + bucket + "/"
	// A rule whose prefix escapes the bucket can route other paths into the
	// same collection, including prefixes nested under surviving buckets.
	for _, rule := range rules.toProto().Locations {
		prefix := strings.TrimSuffix(rule.LocationPrefix, "/") + "/"
		if strings.HasPrefix(prefix, bucketDir) {
			continue
		}
		if rules.MatchStorageRule(prefix).Collection == collection {
			return true, nil
		}
	}

	// Clients can name a collection that no rule shows.
	if marked, err := f.isMarkedShared(ctx, collection); err != nil {
		return false, fmt.Errorf("find its mark: %w", err)
	} else if marked {
		glog.V(1).InfofCtx(ctx, "collection %s of bucket %s is used by others, as %s says", collection, bucket, sharedCollectionMark(collection))
		return true, nil
	}

	siblings, err := f.listBuckets(ctx)
	if err != nil {
		return false, fmt.Errorf("list buckets: %w", err)
	}
	for _, sibling := range siblings {
		if sibling != bucket && f.collectionOfBucket(rules, sibling) == collection {
			return true, nil
		}
	}
	return false, nil
}

func (f *Filer) listBuckets(ctx context.Context) (buckets []string, err error) {
	lastFileName := ""
	for {
		entries, _, listErr := f.ListDirectoryEntries(ctx, util.FullPath(f.DirBucketsPath), lastFileName, false, PaginationSize, "", "", "")
		if listErr != nil {
			return nil, listErr
		}
		for _, entry := range entries {
			lastFileName = entry.Name()
			if f.IsBucket(entry) {
				buckets = append(buckets, entry.Name())
			}
		}
		if len(entries) < PaginationSize {
			return buckets, nil
		}
	}
}

func (f *Filer) DoDeleteCollection(ctx context.Context, collectionName string) (err error) {

	if f.assignPool != nil {
		// uploads into the collection go to the master until its delete
		// returned
		defer f.assignPool.deletingCollection(collectionName)()
	}
	return f.MasterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
		_, err := client.CollectionDelete(ctx, &master_pb.CollectionDeleteRequest{
			Name: collectionName,
		})
		if err != nil {
			glog.Infof("delete collection %s: %v", collectionName, err)
		}
		return err
	})

}

// hardLinkIsOrphaned reports whether the shared inode record of entry, a
// removed link, is gone, meaning the removed link was the last owner of its chunks.
func (f *Filer) hardLinkIsOrphaned(ctx context.Context, entry *Entry) bool {
	_, err := f.Store.KvGet(WithKvPath(ctx, entry.FullPath), entry.HardLinkId)
	return errors.Is(err, ErrKvNotFound)
}

// deleteLinkedName deletes sub, a hard-linked name a recursive delete has
// listed, the way a single delete does: the store deletes the name, its link
// is dropped after that (dropLink), and its file's chunks are deleted only when
// that was the file's last link (lastLinkDropped). Left to DeleteFolderChildren,
// the name would go without its link dropped, and a store that deletes in
// batches and fails part way would leave the names it did delete counted.
//
// It announces the name with the count of now: another name in the folder can
// have gone since the listing.
func (f *Filer) deleteLinkedName(ctx context.Context, sub *Entry, shouldDeleteChunks, isFromOtherCluster bool) error {
	if shared, ok := ctx.Value(recursiveDeleteKey{}).(*recursiveDelete); ok {
		// another folder can have the last other name, and each would see the other one
		link := string(sub.HardLinkId)
		lock := shared.links.AcquireLock("deleteLinkedName", link, util.ExclusiveLock)
		defer shared.links.ReleaseLock(link, lock)
	}
	// the count listed with sub may be a page old
	entry, err := f.Store.FindEntry(ctx, sub.FullPath)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := f.deleteStoredEntry(ctx, entry); err != nil {
		return err
	}
	f.NotifyUpdateEvent(ctx, deleteEventEntry(ctx, entry), nil, shouldDeleteChunks, isFromOtherCluster, nil)
	if shouldDeleteChunks && (len(entry.HardLinkId) == 0 || f.lastLinkDropped(ctx, entry)) {
		// now, not with the folder's other chunks: the name and the record
		// are gone, so nothing would find these chunks again if the rest
		// of the folder's delete failed
		f.DeleteChunks(ctx, entry.FullPath, entry.GetChunks())
	}
	return nil
}

// deleteStoredEntry deletes entry from the store. A hard-linked name is looked
// up again (DeleteEntry): when another delete took it, link and all, after entry
// was read, its link must not come off a second time.
func (f *Filer) deleteStoredEntry(ctx context.Context, entry *Entry) error {
	if len(entry.HardLinkId) == 0 {
		return f.Store.DeleteOneEntry(ctx, entry)
	}
	return f.Store.DeleteEntry(ctx, entry.FullPath)
}

// lastLinkDropped reports whether deleting entry, a hard-linked name the
// store has just deleted, dropped its file's last link, so that no other name
// reads its chunks: the link count read before the delete left no other name,
// and the file's shared record is gone after it.
//
// Either one alone can be wrong while another filer works on the same file.
// The count misses a link added after it was read; the record then outlives
// this delete. The record goes early when one name is deleted twice at once,
// each delete taking a link off; the count read before still shows the other
// name. When the two disagree the chunks stay, leaked rather than lost.
func (f *Filer) lastLinkDropped(ctx context.Context, entry *Entry) bool {
	return entry.HardLinkCounter <= 1 && f.hardLinkIsOrphaned(ctx, entry)
}
