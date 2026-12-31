package meta_cache

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"math"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"

	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// need to have logic similar to FilerStoreWrapper
// e.g. fill fileId field for chunks

// metaBatchStore takes the batched writes of a directory build: the inserts of
// the listing and the wipe before them. It is the leveldb store; tests stand
// in for it to fill the cache disk.
type metaBatchStore interface {
	BatchInsertEntries(ctx context.Context, entries []*filer.Entry) error
	BatchDeleteEntries(ctx context.Context, paths []util.FullPath) error
}

type MetaCache struct {
	root         util.FullPath
	localStore   filer.VirtualFilerStore
	leveldbStore *leveldb.LevelDBStore // direct reference for batch operations
	batchStore   metaBatchStore
	sync.RWMutex
	uidGidMapper         *UidGidMapper
	markCachedFn         func(fullpath util.FullPath)
	isCachedFn           func(fullpath util.FullPath) bool
	invalidateFunc       func(EntryInvalidation)
	onDirectoryUpdate    func(dir util.FullPath)
	subscriptionEpoch    atomic.Int64            // first client epoch of the subscription, 0 for 1; see SetSubscriptionEpoch
	subscribedTsNs       atomic.Int64            // log position a successor resumes the subscription from; see SubscribedTsNs
	pinnedChildFn        func(*filer.Entry) bool // a child a rebuild must not drop (local-only, not yet on the filer); nil disables
	dropListingFn        func(dir util.FullPath) // drops a directory's cached listing; see dropListingsOf. nil disables
	uncacheFn            func(dir util.FullPath) // drops it as if it had never been cached; see PublishNewDirectory. nil disables
	visitGroup           singleflight.Group      // deduplicates concurrent EnsureVisited calls for the same path
	removedDirFn         func(dir util.FullPath, entry *filer_pb.Entry, tsNs int64)
	dirLeftFn            func(ctx context.Context, dir util.FullPath) bool // see SetDirLeftFn
	applyCh              chan metadataApplyRequest
	applyDone            chan struct{}
	applyStateMu         sync.Mutex
	applyClosed          bool
	buildingDirs         map[util.FullPath]*directoryBuildState
	dedupRing            dedupRingBuffer
	renameHalves         renameHalves
	includeSystemEntries bool

	// oversizedDirs are directories the mount refused to cache for their size.
	// Their listings read through to the filer, and a later visit fails fast
	// instead of streaming to the limit again to rediscover them.
	oversizedDirs map[util.FullPath]struct{}

	// storeRefusedUntil is when, in unix nanoseconds, builds are tried again
	// after the store refused one: until then directories read through. Zero
	// when no build was refused.
	storeRefusedUntil atomic.Int64

	// rebuildWipeInserts holds the children inserted into each directory
	// while its rebuild wipe runs; the wipe keeps them.
	rebuildWipeInserts map[util.FullPath]map[string]struct{}

	// buildLookupAnswers holds, by name, the entries the filer answered
	// lookups with in each directory while it is being built; the build's
	// completion stores them. See CacheLookupAnswer.
	buildLookupAnswers map[util.FullPath]map[string]*filer_pb.Entry

	// dirVersionFloors is each cached directory's listing snapshot: the
	// version of every child the listing covered, present or absent, unless
	// a later event gave that child its own record. One map write per build
	// instead of a record per child.
	dirVersionFloors map[util.FullPath]int64

	// renameHolds are the new names of the directories this mount is renaming,
	// heldEvents the events that wait for that, and heldNames what else those
	// are about: true, and false for the directories above. See
	// HoldEventsOfRename.
	renameHoldsMu sync.Mutex
	renameHolds   []util.FullPath
	heldEvents    []metadataApplyRequest
	heldNames     map[util.FullPath]bool

	// newDirs are the directories this mount is making.
	newDirs map[util.FullPath]newDirectory

	// madeDirs are the directories this mount made and has cached since. See
	// PublishNewDirectory.
	madeDirs map[util.FullPath]madeDirectory

	// distrustedBuilds are the directories whose listing in flight must not
	// publish: it may be of an earlier directory of the name, or lack a file
	// stored since. See DropListing.
	distrustedBuilds map[util.FullPath]struct{}

	// dirSections is each cached directory's listing split into name-range
	// sections, so a churn burst invalidates one section instead of the
	// whole listing. See meta_cache_sections.go.
	dirSections map[util.FullPath]*sectionList

	// listedHardLinks holds the names of the hard-linked files the build of
	// each directory has listed so far; see refreshListedHardLinks.
	listedHardLinks map[util.FullPath][]string

	// Entry invalidations run on a worker, not inline on the apply loop:
	// invalidateFunc takes the fh lock, which a flush can hold while waiting on
	// the apply loop (flushMetadataToFiler -> applyLocalMetadataEvent), so inline
	// invalidation deadlocks the mount.
	invalidateWorker *util.AsyncBatchWorker[EntryInvalidation]
}

// ErrClosed reports that the metadata cache is shut down, so no event can be
// applied to it any more. Consumers distinguish it from a storage failure:
// retrying an event against a closed cache cannot succeed.
var ErrClosed = errors.New("metadata cache is shut down")

type MetadataResponseApplyOptions struct {
	NotifyDirectories bool
	InvalidateEntries bool
	// OldEntryIs, when set, has the event vacate its old path only while the
	// entry cached there passes it, checked under the lock the removal runs
	// under: a removal no log position gates would otherwise take a file
	// another event put at the path since.
	OldEntryIs func(cached *filer_pb.Entry) bool
	// renamedTo is where a rename moved its file when the event is the delete
	// half split off it, here (see splitRenameDestination) or by an older filer
	// (see renameHalves): alone, the half reads as an unlink.
	renamedTo util.FullPath
}

var (
	LocalMetadataResponseApplyOptions = MetadataResponseApplyOptions{
		NotifyDirectories: true,
	}
	SubscriberMetadataResponseApplyOptions = MetadataResponseApplyOptions{
		NotifyDirectories: true,
		InvalidateEntries: true,
	}
)

type directoryBuildState struct {
	bufferedEvents []*filer_pb.SubscribeMetadataResponse
	// removals the rebuild wipe declined as being of another file than the
	// one cached; the replay checks them again against what it finds
	declinedRemovals map[*filer_pb.SubscribeMetadataResponse]struct{}
	// what a buffered event's replay keeps of the options it came with: the
	// check of the entry it vacates, and where the rename went of a delete
	// half split off one
	replayOptions map[*filer_pb.SubscribeMetadataResponse]MetadataResponseApplyOptions
	// discarded is set when the listing can no longer be trusted, for example
	// after the mount's filer grant narrowed: the build must not publish it
	discarded bool
}

const recentEventDedupWindow = 4096

type metadataApplyRequestKind int

const (
	metadataApplyEvent metadataApplyRequestKind = iota
	metadataBeginBuild
	metadataCompleteBuild
	metadataAbortBuild
	metadataPurgeDir
	metadataDiscardBuilds
	metadataSectionRefresh
	metadataReleaseRename
	metadataShutdown
)

type metadataApplyRequest struct {
	ctx          context.Context
	kind         metadataApplyRequestKind
	resp         *filer_pb.SubscribeMetadataResponse
	options      MetadataResponseApplyOptions
	buildPath    util.FullPath
	snapshotTsNs int64
	sections     *sectionList    // the completed build's section table
	refresh      *sectionRefresh // one section re-listing to reconcile
	renamedTo    util.FullPath   // of the ended rename whose held events are applied
	resetFn      func()
	done         chan error
}

func NewMetaCache(dbFolder string, uidGidMapper *UidGidMapper, root util.FullPath, includeSystemEntries bool,
	markCachedFn func(path util.FullPath), isCachedFn func(path util.FullPath) bool, invalidateFunc func(EntryInvalidation), onDirectoryUpdate func(dir util.FullPath)) *MetaCache {
	leveldbStore, virtualStore := openMetaStore(dbFolder)
	mc := &MetaCache{
		root:                 root,
		localStore:           virtualStore,
		leveldbStore:         leveldbStore,
		batchStore:           leveldbStore,
		markCachedFn:         markCachedFn,
		isCachedFn:           isCachedFn,
		uidGidMapper:         uidGidMapper,
		onDirectoryUpdate:    onDirectoryUpdate,
		includeSystemEntries: includeSystemEntries,
		invalidateFunc:       invalidateFunc,
		applyCh:              make(chan metadataApplyRequest, 128),
		applyDone:            make(chan struct{}),
		buildingDirs:         make(map[util.FullPath]*directoryBuildState),
		dedupRing:            newDedupRingBuffer(),
		renameHalves:         newRenameHalves(),
		dirVersionFloors:     make(map[util.FullPath]int64),
		newDirs:              make(map[util.FullPath]newDirectory),
		madeDirs:             make(map[util.FullPath]madeDirectory),
		distrustedBuilds:     make(map[util.FullPath]struct{}),
		dirSections:          make(map[util.FullPath]*sectionList),
		listedHardLinks:      make(map[util.FullPath][]string),
		oversizedDirs:        make(map[util.FullPath]struct{}),
		rebuildWipeInserts:   make(map[util.FullPath]map[string]struct{}),
		buildLookupAnswers:   make(map[util.FullPath]map[string]*filer_pb.Entry),
	}
	mc.invalidateWorker = util.NewAsyncBatchWorker(func(batch []EntryInvalidation) {
		for _, invalidation := range batch {
			mc.invalidateFunc(invalidation)
		}
	})
	go mc.runApplyLoop()
	return mc
}

func openMetaStore(dbFolder string) (*leveldb.LevelDBStore, filer.VirtualFilerStore) {

	os.RemoveAll(dbFolder)
	os.MkdirAll(dbFolder, 0755)

	store := &leveldb.LevelDBStore{}
	config := &cacheConfig{
		dir: dbFolder,
	}

	if err := store.Initialize(config, ""); err != nil {
		glog.Fatalf("Failed to initialize metadata cache store for %s: %+v", store.GetName(), err)
	}

	return store, filer.NewFilerStoreWrapper(store)

}

// InsertEntry stores an entry at the filer log position it reflects. Zero means
// local content no log position describes, which records that explicitly so the
// entry does not inherit its directory's listing floor.
func (mc *MetaCache) InsertEntry(ctx context.Context, entry *filer.Entry, versionTsNs int64) error {
	mc.Lock()
	defer mc.Unlock()
	return mc.doInsertEntry(ctx, entry, versionTsNs)
}

func (mc *MetaCache) doInsertEntry(ctx context.Context, entry *filer.Entry, versionTsNs int64) error {
	if err := mc.localStore.InsertEntry(ctx, entry); err != nil {
		return err
	}
	dir, name := entry.FullPath.DirAndName()
	if inserted, wiping := mc.rebuildWipeInserts[util.FullPath(dir)]; wiping {
		inserted[name] = struct{}{}
	}
	mc.setEntryVersionLocked(ctx, entry.FullPath, versionTsNs)
	mc.noteHardLinkVersionLocked(ctx, entry.HardLinkId, versionTsNs)
	return nil
}

// doBatchInsertEntries inserts multiple entries using LevelDB's batch write.
// This is more efficient than inserting entries one by one. A link count is
// read and written back under the lock, so a row that has one must not land in
// between. Other rows do not make the readers of the cache wait.
func (mc *MetaCache) doBatchInsertEntries(ctx context.Context, entries []*filer.Entry) error {
	var linked []string
	for _, entry := range entries {
		if len(entry.HardLinkId) != 0 {
			linked = append(linked, entry.Name())
		}
	}
	if len(linked) == 0 {
		return mc.batchStore.BatchInsertEntries(ctx, entries)
	}
	mc.Lock()
	defer mc.Unlock()
	if err := mc.batchStore.BatchInsertEntries(ctx, entries); err != nil {
		return err
	}
	dir, _ := entries[0].DirAndName()
	mc.listedHardLinks[util.FullPath(dir)] = append(mc.listedHardLinks[util.FullPath(dir)], linked...)
	return nil
}

func (mc *MetaCache) AtomicUpdateEntryFromFiler(ctx context.Context, oldPath util.FullPath, newEntry *filer.Entry) error {
	mc.Lock()
	defer mc.Unlock()
	return mc.atomicUpdateEntryFromFilerLocked(ctx, oldPath, newEntry, false, 0, EntryInvalidation{})
}

// removal is what the event reports about vacating oldPath, which its
// tombstone keeps.
func (mc *MetaCache) atomicUpdateEntryFromFilerLocked(ctx context.Context, oldPath util.FullPath, newEntry *filer.Entry, allowUncachedInsert bool, versionTsNs int64, removal EntryInvalidation) error {
	entry, err := mc.localStore.FindEntry(ctx, oldPath)
	if err != nil && err != filer_pb.ErrNotFound {
		glog.Errorf("Metacache: find entry error: %v", err)
		return err
	}
	vacatingOldPath := oldPath != "" && !(newEntry != nil && oldPath == newEntry.FullPath)
	if entry != nil && vacatingOldPath {
		ctx = context.WithValue(ctx, "OP", "MV")
		glog.V(3).Infof("DeleteEntry %s", oldPath)
		if err := mc.localStore.DeleteEntry(ctx, oldPath); err != nil {
			return err
		}
	}
	if vacatingOldPath {
		// A deletion is a fact about the path with no entry left to carry it:
		// without a tombstone a delayed older event resurrects it, and the
		// deletion's own redelivery is dedup-suppressed. Only for cached
		// parents — an uncached one gates its own inserts, so a tombstone
		// there would just accumulate.
		oldDir, _ := oldPath.DirAndName()
		if versionTsNs != 0 && (allowUncachedInsert || mc.isCachedFn(util.FullPath(oldDir))) {
			if entry == nil && removal.Inode == 0 && len(removal.HardLinkId) == 0 && removal.RenamedTo == "" {
				// The second response of a rename has only the name, and the
				// first vacated it: keep what that one said of the file.
				if recorded, found := mc.recordedRemovalLocked(ctx, oldPath); found {
					removal = recorded
				}
			}
			mc.setEntryTombstoneLocked(ctx, oldPath, versionTsNs, removal)
		} else {
			mc.clearEntryVersionLocked(ctx, oldPath)
		}
	}

	if newEntry != nil {
		newDir, _ := newEntry.DirAndName()
		if allowUncachedInsert || mc.isCachedFn(util.FullPath(newDir)) {
			glog.V(3).Infof("InsertEntry %s/%s", newDir, newEntry.Name())
			if err := mc.replaceEntryLocked(ctx, newEntry, versionTsNs); err != nil {
				return err
			}
			mc.setEntryVersionLocked(ctx, newEntry.FullPath, versionTsNs)
			mc.noteHardLinkVersionLocked(ctx, newEntry.HardLinkId, versionTsNs)
		} else if len(newEntry.HardLinkId) != 0 {
			// The file's names in cached directories read its content from the
			// shared record. Without a record, none of them is cached.
			if _, err := mc.localStore.KvGet(ctx, newEntry.HardLinkId); err == nil {
				if err := mc.refreshHardLinkRecordLocked(ctx, newEntry, versionTsNs); err != nil {
					return err
				}
			} else if !errors.Is(err, filer.ErrKvNotFound) {
				return err
			}
		}
	}
	return nil
}

// newDirectory is the number a directory is being stored with, and whether the
// event of an entry in it came meanwhile.
type newDirectory struct {
	inode   uint64
	entered bool
}

// BeginNewDirectory tells the cache that this mount is making a directory, to be
// stored with the number inode. It is followed by PublishNewDirectory, or by
// AbortNewDirectory if none was made.
func (mc *MetaCache) BeginNewDirectory(dirPath util.FullPath, inode uint64) {
	mc.Lock()
	defer mc.Unlock()
	mc.newDirs[dirPath] = newDirectory{inode: inode}
}

func (mc *MetaCache) AbortNewDirectory(dirPath util.FullPath) {
	mc.Lock()
	defer mc.Unlock()
	delete(mc.newDirs, dirPath)
}

// MakingDirectory reports whether this mount is making a directory at dirPath, and
// the number of that one.
func (mc *MetaCache) MakingDirectory(dirPath util.FullPath) (inode uint64, making bool) {
	mc.RLock()
	defer mc.RUnlock()
	dir, making := mc.newDirs[dirPath]
	return dir.inode, making
}

// madeDirectory is the number a directory was stored with, the stamp of the
// mkdir, and whether the event of an entry in it came since.
type madeDirectory struct {
	inode   uint64
	tsNs    int64
	entered bool
}

// PublishNewDirectory marks a directory this mount made at tsNs as cached: it
// is empty. Entries the cache still has at the path, of an earlier directory of
// the name whose removal is not here yet, or of a listing in flight, leave it
// not cached: the next listing replaces them.
//
// An event can also be of an entry that another mount was quick to make in the
// new directory. If one came before the directory was made here, or one comes
// that is not newer than the directory, which a filer whose clock is behind
// sends too, the cache cannot tell the two apart. The directory is then not
// cached, and lookups in it ask the filer.
//
// A listing of the path that published meanwhile, or is still in flight, can
// be of the earlier directory. The directory is then not cached either, and
// the listing in flight starts over.
func (mc *MetaCache) PublishNewDirectory(ctx context.Context, dirPath util.FullPath, inode uint64, tsNs int64, empty bool) {
	mc.Lock()
	defer mc.Unlock()
	unsure := !empty || mc.newDirs[dirPath].entered || mc.holdsChildrenLocked(ctx, dirPath)
	delete(mc.newDirs, dirPath)
	if _, building := mc.buildLookupAnswers[dirPath]; building {
		mc.distrustedBuilds[dirPath] = struct{}{}
		unsure = true
	}
	if unsure {
		mc.uncacheLocked(dirPath)
		return
	}
	// The versions an earlier directory's listing left are not of its entries.
	delete(mc.dirVersionFloors, dirPath)
	delete(mc.dirSections, dirPath)
	if !mc.deleteChildVersionRecordsLocked(ctx, dirPath) {
		mc.uncacheLocked(dirPath)
		return
	}
	mc.markCachedFn(dirPath)
	mc.madeDirs[dirPath] = madeDirectory{inode: inode, tsNs: tsNs}
}

func (mc *MetaCache) holdsChildrenLocked(ctx context.Context, dirPath util.FullPath) bool {
	held := false
	_, err := mc.localStore.ListDirectoryEntries(ctx, dirPath, "", false, 1, func(*filer.Entry) (bool, error) {
		held = true
		return false, nil
	})
	return held || err != nil
}

func (mc *MetaCache) uncacheLocked(dirPath util.FullPath) {
	delete(mc.madeDirs, dirPath)
	if mc.uncacheFn != nil {
		mc.uncacheFn(dirPath)
	}
}

// noteEntryOfNewDirectoryLocked looks at the event of an entry of dirPath for
// PublishNewDirectory.
func (mc *MetaCache) noteEntryOfNewDirectoryLocked(dirPath util.FullPath, tsNs int64) {
	made, found := mc.madeDirs[dirPath]
	if !found {
		return
	}
	if tsNs != 0 && tsNs <= made.tsNs {
		mc.uncacheLocked(dirPath)
		return
	}
	made.entered = true
	mc.madeDirs[dirPath] = made
}

// dropDirectoryLocked takes out of the cache what it has of the directory old,
// which an event removed or renamed away from dirPath. The event can be late,
// with another directory there by now. One this mount made is told by its
// number, and stays. It is not cached if the event of an entry came in it
// since, which a filer whose clock is ahead sends of the earlier directory too.
// Any other is not cached from here on: what is dropped can be of the
// directory there now, and the next listing asks the filer.
func (mc *MetaCache) dropDirectoryLocked(ctx context.Context, dirPath util.FullPath, old *filer_pb.Entry) {
	made := mc.madeDirs[dirPath]
	if inode := old.GetAttributes().GetInode(); made.inode != 0 && inode != 0 && inode != made.inode {
		if made.entered {
			mc.uncacheLocked(dirPath)
		}
		return
	}
	mc.uncacheLocked(dirPath)
	delete(mc.dirVersionFloors, dirPath)
	delete(mc.dirSections, dirPath)
	if err := mc.localStore.DeleteFolderChildren(ctx, dirPath); err != nil {
		glog.V(2).Infof("delete descendants of %s: %v", dirPath, err)
	}
	if state := mc.buildingDirs[dirPath]; state != nil {
		state.discarded = true // it has lost what it inserted so far
	}
}

// replaceEntryLocked stores entry, which is at its name as of tsNs. The insert
// counts the name off the links of another file that had it. Where the count of
// that file is not older than tsNs, it is without the name already,
// and counting it off again could remove the record the other names read. The
// name is then vacated first, like a rename does.
func (mc *MetaCache) replaceEntryLocked(ctx context.Context, entry *filer.Entry, tsNs int64) error {
	if tsNs != 0 {
		replaced, err := mc.leveldbStore.FindEntry(ctx, entry.FullPath)
		if err == nil && !bytes.Equal(replaced.HardLinkId, entry.HardLinkId) && mc.linksCountedSinceLocked(ctx, replaced.HardLinkId, tsNs) {
			if err := mc.localStore.DeleteEntry(context.WithValue(ctx, "OP", "MV"), entry.FullPath); err != nil {
				return err
			}
		}
	}
	mc.keepHardLinkCountLocked(ctx, entry, tsNs)
	return mc.localStore.InsertEntry(ctx, entry)
}

// linksCountedSinceLocked reports whether the shared record of hardLinkId has
// the link count of tsNs or later.
func (mc *MetaCache) linksCountedSinceLocked(ctx context.Context, hardLinkId filer.HardLinkId, tsNs int64) bool {
	return max(mc.hardLinkVersionFloorLocked(ctx, hardLinkId), mc.hardLinkCountTsNsLocked(ctx, hardLinkId)) >= tsNs
}

func (mc *MetaCache) shouldHideEntry(fullpath util.FullPath) bool {
	if mc.includeSystemEntries {
		return false
	}
	dir, name := fullpath.DirAndName()
	return IsHiddenSystemEntry(dir, name)
}

func (mc *MetaCache) purgeEntryLocked(ctx context.Context, fullpath util.FullPath, isDirectory bool) error {
	if fullpath == "" {
		return nil
	}
	if err := mc.localStore.DeleteEntry(ctx, fullpath); err != nil {
		return err
	}
	if isDirectory {
		if err := mc.localStore.DeleteFolderChildren(ctx, fullpath); err != nil {
			return err
		}
	}
	return nil
}

func (mc *MetaCache) ApplyMetadataResponse(ctx context.Context, resp *filer_pb.SubscribeMetadataResponse, options MetadataResponseApplyOptions) error {
	if resp == nil || resp.EventNotification == nil {
		return nil
	}
	clonedResp := proto.Clone(resp).(*filer_pb.SubscribeMetadataResponse)
	return mc.applyMetadataResponseEnqueue(ctx, clonedResp, options)
}

// ApplyMetadataResponseOwned is like ApplyMetadataResponse but takes ownership
// of resp without cloning. The caller must not use resp after this call.
func (mc *MetaCache) ApplyMetadataResponseOwned(ctx context.Context, resp *filer_pb.SubscribeMetadataResponse, options MetadataResponseApplyOptions) error {
	if resp == nil || resp.EventNotification == nil {
		return nil
	}
	return mc.applyMetadataResponseEnqueue(ctx, resp, options)
}

// ApplyMetadataResponseOwnedAsync enqueues resp without waiting, for callers holding a
// lock the apply loop's invalidateFunc also needs. Best-effort: the subscription re-delivers.
func (mc *MetaCache) ApplyMetadataResponseOwnedAsync(resp *filer_pb.SubscribeMetadataResponse, options MetadataResponseApplyOptions) {
	if resp == nil || resp.EventNotification == nil {
		return
	}
	req := metadataApplyRequest{
		ctx:     context.Background(),
		kind:    metadataApplyEvent,
		resp:    resp,
		options: options,
		done:    make(chan error, 1),
	}
	select {
	case mc.applyCh <- req:
	default:
	}
}

func (mc *MetaCache) applyMetadataResponseEnqueue(ctx context.Context, resp *filer_pb.SubscribeMetadataResponse, options MetadataResponseApplyOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	req := metadataApplyRequest{
		// Use a non-cancellable context for the queued mutation so a
		// cancelled caller doesn't abort the apply loop mid-write.
		ctx:     context.Background(),
		kind:    metadataApplyEvent,
		resp:    resp,
		options: options,
		done:    make(chan error, 1),
	}

	if err := mc.enqueueApplyRequest(req); err != nil {
		return err
	}

	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (mc *MetaCache) BeginDirectoryBuild(ctx context.Context, dirPath util.FullPath) error {
	return mc.enqueueAndWait(ctx, metadataApplyRequest{
		kind:      metadataBeginBuild,
		buildPath: dirPath,
	})
}

func (mc *MetaCache) CompleteDirectoryBuild(ctx context.Context, dirPath util.FullPath, snapshotTsNs int64, sectionBounds []string) error {
	return mc.enqueueAndWait(ctx, metadataApplyRequest{
		kind:         metadataCompleteBuild,
		buildPath:    dirPath,
		snapshotTsNs: snapshotTsNs,
		sections:     newSectionTable(sectionBounds),
	})
}

func (mc *MetaCache) AbortDirectoryBuild(ctx context.Context, dirPath util.FullPath) error {
	return mc.enqueueAndWait(ctx, metadataApplyRequest{
		kind:      metadataAbortBuild,
		buildPath: dirPath,
	})
}

// PurgeDirectoryChildren asynchronously clears a directory's cached children and
// resets its cached flag (resetFn) via the apply loop. Asynchronous so callers
// like kernel Forget don't block; see purgeDirectoryChildrenNow for why off-loop
// callers must route through here rather than wiping the store directly.
func (mc *MetaCache) PurgeDirectoryChildren(dirPath util.FullPath, resetFn func()) {
	_ = mc.enqueueApplyRequest(metadataApplyRequest{
		ctx:       context.Background(),
		kind:      metadataPurgeDir,
		buildPath: dirPath,
		resetFn:   resetFn,
		done:      make(chan error, 1),
	})
}

// ErrDirectoryBuildDiscarded ends a directory build that DiscardDirectoryBuilds
// marked: the build publishes nothing, and its caller wipes what it inserted and
// lists the directory again.
var ErrDirectoryBuildDiscarded = errors.New("directory build discarded")

// DiscardDirectoryBuilds asynchronously makes every directory build in flight
// end without publishing, then runs resetFn, so a listing read before a
// distrust is never cached after it: a build that completed earlier is reset
// by resetFn, and one still running is discarded. Both happen in the apply
// loop, serialized with completeDirectoryBuildNow's markCachedFn. A build that
// begins later is unaffected.
func (mc *MetaCache) DiscardDirectoryBuilds(resetFn func()) {
	_ = mc.enqueueApplyRequest(metadataApplyRequest{
		ctx:     context.Background(),
		kind:    metadataDiscardBuilds,
		resetFn: resetFn,
		done:    make(chan error, 1),
	})
}

// UpdateHardLinkCount gives the file hardLinkId, cached under path, the link
// count and ctime that a change at versionTsNs (zero if unknown) left it with.
// Its content and versions stay as they are cached: they can be newer than what
// the caller has seen. A file cached at a newer version has its count from
// there.
//
// The name's own row gets the count too. During a build it holds what was
// listed, and the end of the build puts that in the shared record. When the
// store refuses the write, the listing of the name's directory is dropped (see
// dropListingOfRefusedUpdate).
func (mc *MetaCache) UpdateHardLinkCount(ctx context.Context, path util.FullPath, hardLinkId filer.HardLinkId, count int32, ctime time.Time, versionTsNs int64) error {
	ctx = context.WithoutCancel(ctx) // the caller can have run out of time
	mc.Lock()
	err := mc.updateHardLinkCountLocked(ctx, path, hardLinkId, count, ctime, versionTsNs)
	mc.Unlock()
	if err != nil {
		mc.dropListingOfRefusedUpdate(path)
	}
	return err
}

// LinkCountState tells whether a link count has been set since it was taken.
type LinkCountState struct {
	tsNs, commitTsNs int64
	count            int32
}

// LinkCountState returns the state of the link count of the file hardLinkId,
// cached under path.
func (mc *MetaCache) LinkCountState(ctx context.Context, path util.FullPath, hardLinkId filer.HardLinkId) LinkCountState {
	mc.Lock()
	defer mc.Unlock()
	return mc.linkCountStateLocked(ctx, path, hardLinkId)
}

func (mc *MetaCache) linkCountStateLocked(ctx context.Context, path util.FullPath, hardLinkId filer.HardLinkId) LinkCountState {
	state := LinkCountState{tsNs: max(mc.hardLinkVersionFloorLocked(ctx, hardLinkId), mc.hardLinkCountTsNsLocked(ctx, hardLinkId))}
	// a build lists into the row, and its position comes at the end
	if row, err := mc.leveldbStore.FindEntry(ctx, path); err == nil {
		state.commitTsNs, state.count = row.CommitTsNs, row.HardLinkCounter
	}
	return state
}

// TakeHardLinkCount is UpdateHardLinkCount with a count that a filer answered,
// for a change whose position is not known. before is the LinkCountState from
// before the filer was asked: a count set since then stays, and it returns false.
func (mc *MetaCache) TakeHardLinkCount(ctx context.Context, path util.FullPath, hardLinkId filer.HardLinkId, count int32, ctime time.Time, before LinkCountState) (bool, error) {
	ctx = context.WithoutCancel(ctx)
	mc.Lock()
	if mc.linkCountStateLocked(ctx, path, hardLinkId) != before {
		mc.Unlock()
		return false, nil
	}
	err := mc.updateHardLinkCountLocked(ctx, path, hardLinkId, count, ctime, 0)
	mc.Unlock()
	if err != nil {
		mc.dropListingOfRefusedUpdate(path)
	}
	return true, err
}

func (mc *MetaCache) updateHardLinkCountLocked(ctx context.Context, path util.FullPath, hardLinkId filer.HardLinkId, count int32, ctime time.Time, versionTsNs int64) error {
	if versionTsNs != 0 && mc.linksCountedSinceLocked(ctx, hardLinkId, versionTsNs+1) {
		return nil
	}
	row, err := mc.leveldbStore.FindEntry(ctx, path)
	if errors.Is(err, filer_pb.ErrNotFound) || err == nil && !bytes.Equal(row.HardLinkId, hardLinkId) {
		return nil
	}
	if err != nil {
		return err
	}
	// a build can have listed the name after the change
	if versionTsNs != 0 && row.CommitTsNs > versionTsNs {
		return nil
	}
	setLinkCount(row, count, ctime)
	if err := mc.leveldbStore.UpdateEntry(ctx, row); err != nil {
		return err
	}
	return mc.setHardLinkCountLocked(ctx, hardLinkId, count, ctime, versionTsNs)
}

// UpdateEntryChecked stores an entry read from the filer. versionTsNs is the
// filer log position the read restates — a section refresh listed before it
// must not roll the content back — or zero when no position describes it,
// which marks the content unversioned. The write is gated under the cache
// lock: when the path or its hard-link group already reflects a newer change —
// a subscription event, a delete or a build's listing that raced the read — it
// is skipped instead of restoring old contents or a removed name. When the
// store refuses the write, the listing of the entry's directory is dropped
// (see dropListingOfRefusedUpdate).
func (mc *MetaCache) UpdateEntryChecked(ctx context.Context, entry *filer.Entry, versionTsNs int64) error {
	mc.Lock()
	// The writer can have read content newer than versionTsNs.
	contentTsNs := max(versionTsNs, entry.CommitTsNs)
	if mc.entryVersionBlocksLocked(ctx, entry.FullPath, versionTsNs, false) ||
		mc.hardLinkVersionFloorLocked(ctx, entry.HardLinkId) > contentTsNs ||
		mc.listedCommitLocked(ctx, entry.FullPath) > contentTsNs {
		mc.Unlock()
		return nil
	}
	mc.keepHardLinkCountLocked(ctx, entry, versionTsNs)
	err := mc.localStore.UpdateEntry(ctx, entry)
	if err == nil {
		mc.setEntryVersionLocked(ctx, entry.FullPath, versionTsNs)
		err = mc.noteHardLinkVersionLocked(ctx, entry.HardLinkId, contentTsNs)
	}
	mc.Unlock()
	if err != nil {
		mc.dropListingOfRefusedUpdate(entry.FullPath)
	}
	return err
}

// listedCommitLocked returns the commit stamp of the name's own row, zero if
// there is none. For a hard-linked name it is newer than the file's version
// while a build that listed the name goes on.
func (mc *MetaCache) listedCommitLocked(ctx context.Context, path util.FullPath) int64 {
	row, err := mc.leveldbStore.FindEntry(ctx, path)
	if err != nil {
		return 0
	}
	return row.CommitTsNs
}

// maxBuildLookupAnswers bounds the lookup answers one directory build holds
// for its completion (see CacheLookupAnswer). Past it an answer is dropped, and
// its name is served from the build's listing as it was before answers were
// kept at all.
const maxBuildLookupAnswers = 4096

// CacheLookupAnswer takes the entry the filer answered a lookup of a name in
// dirPath with, as the filer sent it (its ids not mapped), and makes the cache
// answer no older than that from then on. When the cache holds a newer entry by
// now, that entry is returned with its version, as FindEntry returns it, and
// the lookup answers with it; otherwise current is nil and the lookup answers
// with the filer's entry.
//
// A filer answers from its store, and the events of another filer on the same
// store reach this mount a batch at a time, behind the store. A lookup that
// reads through therefore gets an entry ahead of every event applied here.
// Returned and not kept, it was followed by the older entry the batch ended
// at, or one from a listing taken before the answer.
//
// So the answer is stored at the version it carries, the commit stamp of the
// write that produced it: events and listings at or below that stamp are held
// back (entryVersionBlocksLocked), the events after it apply. It is not stored
// when
//   - it carries no commit stamp (a filer from before entries had one), so
//     nothing orders it;
//   - it is, or the cache holds at the path, a name of a hard-linked file: the
//     stamp is that of the content the file's names share, and does not order
//     the name;
//   - the path's record or its listing's floor is at or above its stamp: a
//     removal applied since the filer read the name must not be undone;
//   - the entry cached at the path is this mount's own and not on the filer
//     yet: unversioned local content, or a file with a dirty handle or a
//     flush pending (pinnedChildFn);
//   - the directory is not cached: its entries are not served.
//
// All of that is checked under the lock the write is made under: the state
// before the lookup's RPC says nothing about it.
//
// The store of a directory being built is wiped and filled outside the lock,
// and its listing may have been taken before this answer, so the answer waits
// with the build and is stored once the listing is published
// (publishDirectoryBuild).
func (mc *MetaCache) CacheLookupAnswer(ctx context.Context, dirPath util.FullPath, answer *filer_pb.Entry) (current *filer.Entry, currentVersionTsNs int64) {
	if answer == nil || answer.CommitTsNs == 0 || len(answer.HardLinkId) != 0 || mc.shouldHideEntry(dirPath.Child(answer.Name)) {
		return nil, 0
	}
	// A directory that reads through has nothing to keep the answer for, and
	// its lookups must not queue for the write lock. One that starts to be
	// built after this look lists after the answer.
	mc.RLock()
	_, building := mc.buildLookupAnswers[dirPath]
	held := building || mc.isCachedFn(dirPath)
	mc.RUnlock()
	if !held {
		return nil, 0
	}
	mc.Lock()
	if answers, building := mc.buildLookupAnswers[dirPath]; building {
		// The newest answer of a name stands for the earlier ones.
		if held := answers[answer.Name]; held != nil {
			if held.CommitTsNs < answer.CommitTsNs {
				answers[answer.Name] = proto.Clone(answer).(*filer_pb.Entry)
			}
		} else if len(answers) < maxBuildLookupAnswers {
			answers[answer.Name] = proto.Clone(answer).(*filer_pb.Entry)
		}
		mc.Unlock()
		return nil, 0
	}
	if !mc.isCachedFn(dirPath) {
		mc.Unlock()
		return nil, 0
	}
	// The store refuses a write for a request interrupted by now. The filer has
	// answered it, and that is no reason to drop the listing below.
	current, currentVersionTsNs, err := mc.cacheLookupAnswerLocked(context.WithoutCancel(ctx), dirPath, answer)
	mc.Unlock()
	if err != nil {
		// The store still holds what it had, older than what the lookup is
		// about to answer with.
		glog.V(1).Infof("cache the filer's answer for %s: %v", dirPath.Child(answer.Name), err)
		mc.dropListingOfRefusedUpdate(dirPath.Child(answer.Name))
	}
	return current, currentVersionTsNs
}

// cacheLookupAnswerLocked is CacheLookupAnswer for a directory whose entries
// the store holds, under the cache lock.
func (mc *MetaCache) cacheLookupAnswerLocked(ctx context.Context, dirPath util.FullPath, answer *filer_pb.Entry) (current *filer.Entry, currentVersionTsNs int64, err error) {
	fp := dirPath.Child(answer.Name)
	tsNs := answer.CommitTsNs
	cached, findErr := mc.localStore.FindEntry(ctx, fp)
	if findErr != nil && findErr != filer_pb.ErrNotFound {
		return nil, 0, findErr
	}
	if cached != nil && len(cached.HardLinkId) != 0 {
		return nil, 0, nil
	}
	recordTsNs, tombstone, unversioned := mc.entryVersionRecordLocked(ctx, fp)
	if findErr == nil && cached != nil && !isTtlExpired(cached) {
		if unversioned || (mc.pinnedChildFn != nil && mc.pinnedChildFn(cached)) {
			return nil, 0, nil
		}
		// By its own version, not its listing's floor: a listing that claims a
		// later position than the answer's and yet holds an older entry is
		// wrong about this name, and the filer's answer is the better one.
		if cachedTsNs := max(recordTsNs, cached.CommitTsNs); cachedTsNs >= tsNs {
			mc.mapIdFromFilerToLocal(cached)
			return cached, mc.entryVersionFloorLocked(fp, cachedTsNs), nil
		}
	} else if !tombstone {
		// As entryVersionBlocksLocked: a record without its entry says nothing.
		recordTsNs = 0
	}
	if mc.entryVersionFloorLocked(fp, recordTsNs) >= tsNs {
		return nil, 0, nil
	}
	// A copy: the store rewrites the chunks of what it is given, and the
	// lookup hands the answer on.
	entry := filer.FromPbEntry(string(dirPath), proto.Clone(answer).(*filer_pb.Entry))
	if err := mc.localStore.InsertEntry(ctx, entry); err != nil {
		return nil, 0, err
	}
	mc.setEntryVersionLocked(ctx, fp, tsNs)
	return nil, 0, nil
}

// dropListingOfRefusedUpdate answers an update the local store could not
// take, as when the cache disk is full: the store still holds the entry as it
// was, so the listing of its directory is dropped and read from the filer
// again, as dropListingsOf does for an event. It runs after the cache lock is
// released, like dropListingsOf.
func (mc *MetaCache) dropListingOfRefusedUpdate(path util.FullPath) {
	if mc.dropListingFn != nil {
		dir, _ := path.DirAndName()
		mc.dropListingFn(util.FullPath(dir))
	}
}

// TouchDirMtimeCtime updates the mtime and ctime of a directory entry
// directly in the local metadata cache store. This avoids a filer RPC
// round-trip and the associated metadata event that would invalidate
// recently cached child entries.
func (mc *MetaCache) TouchDirMtimeCtime(ctx context.Context, dirPath util.FullPath, now time.Time) error {
	mc.Lock()
	defer mc.Unlock()
	entry, err := mc.localStore.FindEntry(ctx, dirPath)
	if err != nil {
		return err
	}
	if entry == nil {
		return nil
	}
	entry.Attr.Mtime = now
	entry.Attr.Ctime = now
	if err := mc.localStore.UpdateEntry(ctx, entry); err != nil {
		return err
	}
	mc.markEntryUnversionedLocked(ctx, dirPath)
	return nil
}

// FindEntry returns the entry together with the filer log position it
// reflects: the position of the write that produced it, its directory's
// listing snapshot when the listing covered it, or zero for local content no
// log position describes.
func (mc *MetaCache) FindEntry(ctx context.Context, fp util.FullPath) (entry *filer.Entry, versionTsNs int64, err error) {
	mc.RLock()
	defer mc.RUnlock()
	return mc.findEntryLocked(ctx, fp)
}

func (mc *MetaCache) findEntryLocked(ctx context.Context, fp util.FullPath) (entry *filer.Entry, versionTsNs int64, err error) {
	entry, err = mc.localStore.FindEntry(ctx, fp)
	if err != nil {
		return nil, 0, err
	}
	if isTtlExpired(entry) {
		return nil, 0, filer_pb.ErrNotFound
	}
	mc.mapIdFromFilerToLocal(entry)
	recordTsNs, _, unversioned := mc.entryVersionRecordLocked(ctx, fp)
	if unversioned {
		return entry, 0, nil
	}
	return entry, mc.entryVersionFloorLocked(fp, max(recordTsNs, entry.CommitTsNs)), nil
}

// RemovedSince returns the removal the cache records at fp, as its event
// reported it, when no entry is there and that removal is at tsNs or later.
func (mc *MetaCache) RemovedSince(ctx context.Context, fp util.FullPath, tsNs int64) (EntryInvalidation, bool) {
	mc.RLock()
	defer mc.RUnlock()
	if mc.entryExistsLocked(ctx, fp) {
		return EntryInvalidation{}, false
	}
	removal, found := mc.recordedRemovalLocked(ctx, fp)
	return removal, found && removal.TsNs >= tsNs
}

// recordedRemovalLocked returns the removal the tombstone at fp describes.
func (mc *MetaCache) recordedRemovalLocked(ctx context.Context, fp util.FullPath) (EntryInvalidation, bool) {
	value, err := mc.localStore.KvGet(ctx, entryVersionKey(fp))
	if err != nil || len(value) < 17 || !isTombstoneRecord(value) {
		return EntryInvalidation{}, false
	}
	removal := EntryInvalidation{
		Path:      fp,
		TsNs:      int64(util.BytesToUint64(value[:8])),
		Inode:     util.BytesToUint64(value[9:17]),
		RenamedTo: util.FullPath(value[17:]),
	}
	removal.Deleted = removal.RenamedTo == ""
	return removal, true
}

// FindEntryOrRemoval is FindEntry for a caller that takes a miss to mean the
// name does not exist. When the cache has no entry at fp, it also reports
// whether that is on the word of an event alone, with the log position of that
// event.
//
// An event that removes a name does not say whether the name is gone. A rename
// over an existing file is logged as two events, the removal of the file that
// had the name and then the rename that puts the new one there, while the
// filer holds the name throughout. Until the second event arrives, the
// tombstone of the first is all the cache has. So a lookup asks the filer
// about such a name instead of answering that it does not exist, and reports
// a miss there with ConfirmRemoval, after which the cache answers again.
//
// The entry and its record are read under one hold of the lock, and an event
// is applied under one hold too. Read apart, the second event of the rename
// can land between the two reads: the entry is missed, the record found is the
// new entry's and no longer a tombstone, and the two together pass for a name
// that does not exist.
func (mc *MetaCache) FindEntryOrRemoval(ctx context.Context, fp util.FullPath) (entry *filer.Entry, versionTsNs int64, removedTsNs int64, removalToConfirm bool, err error) {
	mc.RLock()
	defer mc.RUnlock()
	entry, versionTsNs, err = mc.findEntryLocked(ctx, fp)
	if entry != nil || (err != nil && err != filer_pb.ErrNotFound) {
		return entry, versionTsNs, 0, false, err
	}
	value, kvErr := mc.localStore.KvGet(ctx, entryVersionKey(fp))
	if kvErr != nil || len(value) < 9 || value[8] != entryVersionTombstone {
		return nil, 0, 0, false, err
	}
	return nil, 0, int64(util.BytesToUint64(value[:8])), true, err
}

// entryVersionKeyPrefix namespaces per-entry version records apart from entry
// keys. Keys encode parent-NUL-name, so a directory's direct children form one
// contiguous range: pruning scans exactly them, never a subtree.
const (
	entryVersionTombstone   = 1 // the path was deleted at the recorded position
	entryVersionUnversioned = 2 // local content no log position describes
	// a tombstone, and the filer has since answered that it holds no entry
	// at the path; see FindEntryOrRemoval
	entryVersionConfirmedTombstone = 3
)

// isTombstoneRecord reports whether a version record is a tombstone,
// confirmed or not.
func isTombstoneRecord(value []byte) bool {
	return len(value) >= 9 && (value[8] == entryVersionTombstone || value[8] == entryVersionConfirmedTombstone)
}

// ConfirmRemoval records that the filer held no entry at fp after the removal
// at tsNs was applied here, so the name is absent and not being replaced. It
// does nothing if the path's record has changed since FindEntryOrRemoval read
// it: an event applied in between is newer than the filer's answer.
func (mc *MetaCache) ConfirmRemoval(ctx context.Context, fp util.FullPath, tsNs int64) {
	mc.Lock()
	defer mc.Unlock()
	value, err := mc.localStore.KvGet(ctx, entryVersionKey(fp))
	if err != nil || len(value) < 9 || value[8] != entryVersionTombstone || int64(util.BytesToUint64(value[:8])) != tsNs {
		return
	}
	// Keep the rest of the record (the removed file's inode, where it went):
	// RemovedSince reports it whether or not the removal is confirmed.
	confirmed := append([]byte(nil), value...)
	confirmed[8] = entryVersionConfirmedTombstone
	if err := mc.localStore.KvPut(ctx, entryVersionKey(fp), confirmed); err != nil {
		glog.V(1).Infof("confirm removal of %s: %v", fp, err)
	}
}

const entryVersionKeyPrefix = "\x00mount.entry.ver\x00"

func entryVersionKey(fp util.FullPath) []byte {
	dir, name := fp.DirAndName()
	return []byte(entryVersionKeyPrefix + dir + "\x00" + name)
}

func entryVersionChildPrefix(dirPath util.FullPath) []byte {
	return []byte(entryVersionKeyPrefix + string(dirPath) + "\x00")
}

// entryVersionHardLinkPrefix namespaces per-group version records: every
// path of a hard-link group reads the same content blob, so the newest write
// position any sibling produced fences writes to them all — including
// cached siblings inodeToPath no longer tracks.
const entryVersionHardLinkPrefix = "\x00mount.entry.hlver\x00"

func entryVersionHardLinkKey(hardLinkId []byte) []byte {
	return []byte(entryVersionHardLinkPrefix + hex.EncodeToString(hardLinkId))
}

// hardLinkVersionFloorLocked returns the newest log position recorded for a
// hard-link group's shared content, or zero when none is known.
func (mc *MetaCache) hardLinkVersionFloorLocked(ctx context.Context, hardLinkId filer.HardLinkId) int64 {
	if len(hardLinkId) == 0 {
		return 0
	}
	value, err := mc.localStore.KvGet(ctx, entryVersionHardLinkKey(hardLinkId))
	if err != nil || len(value) < 8 {
		return 0
	}
	return int64(util.BytesToUint64(value[:8]))
}

// noteHardLinkVersionLocked raises a hard-link group's version floor to
// tsNs. It never lowers the floor, so a slow event cannot drag the fence
// backwards, and a write with no position claims nothing.
func (mc *MetaCache) noteHardLinkVersionLocked(ctx context.Context, hardLinkId filer.HardLinkId, tsNs int64) error {
	if len(hardLinkId) == 0 || tsNs <= mc.hardLinkVersionFloorLocked(ctx, hardLinkId) {
		return nil
	}
	value := make([]byte, 8)
	util.Uint64toBytes(value, uint64(tsNs))
	err := mc.localStore.KvPut(ctx, entryVersionHardLinkKey(hardLinkId), value)
	if err != nil {
		glog.V(1).Infof("set hardlink version %x: %v", []byte(hardLinkId), err)
	}
	return err
}

// refreshHardLinkRecordLocked stores the content of entry, listed or written
// at tsNs, in the shared record of its hard link. A newer record stays.
//
// Without a record one is made. Each name would read its own entry, and an
// older event for another cached name would make its older copy the record;
// with the record, such an event finds the listed content to give the name.
func (mc *MetaCache) refreshHardLinkRecordLocked(ctx context.Context, entry *filer.Entry, tsNs int64) error {
	if len(entry.HardLinkId) == 0 {
		return nil
	}
	// The content can be newer than the snapshot.
	versionTsNs := max(tsNs, entry.CommitTsNs)
	if versionTsNs != 0 && mc.hardLinkVersionFloorLocked(ctx, entry.HardLinkId) > versionTsNs {
		return nil
	}
	mc.keepHardLinkCountLocked(ctx, entry, versionTsNs)
	record, err := mc.localStore.KvGet(ctx, entry.HardLinkId)
	if err != nil && !errors.Is(err, filer.ErrKvNotFound) {
		return err
	}
	content, err := entry.EncodeAttributesAndChunks()
	if err != nil {
		return err
	}
	if !bytes.Equal(record, content) {
		if err := mc.localStore.KvPut(ctx, entry.HardLinkId, content); err != nil {
			return err
		}
	}
	return mc.noteHardLinkVersionLocked(ctx, entry.HardLinkId, versionTsNs)
}

// hardLinkCountKeyPrefix namespaces the log position a file's link count was
// set at apart from its content, which stays at the version it has: a write
// from before can still be on its way.
const hardLinkCountKeyPrefix = "\x00mount.entry.hlcount\x00"

func hardLinkCountKey(hardLinkId []byte) []byte {
	return []byte(hardLinkCountKeyPrefix + hex.EncodeToString(hardLinkId))
}

// hardLinkCountTsNsLocked returns the newest log position the link count alone
// was set at, or zero.
func (mc *MetaCache) hardLinkCountTsNsLocked(ctx context.Context, hardLinkId filer.HardLinkId) int64 {
	if len(hardLinkId) == 0 {
		return 0
	}
	value, err := mc.localStore.KvGet(ctx, hardLinkCountKey(hardLinkId))
	if err != nil || len(value) < 8 {
		return 0
	}
	return int64(util.BytesToUint64(value[:8]))
}

// setHardLinkCountLocked gives the shared record of hardLinkId, if there is
// one, the link count and ctime a change at tsNs (zero if unknown) left the
// file with. A count set at tsNs or later stays.
func (mc *MetaCache) setHardLinkCountLocked(ctx context.Context, hardLinkId filer.HardLinkId, count int32, ctime time.Time, tsNs int64) error {
	if tsNs != 0 && mc.hardLinkCountTsNsLocked(ctx, hardLinkId) >= tsNs {
		return nil
	}
	record, err := mc.hardLinkRecordLocked(ctx, hardLinkId)
	if record == nil || err != nil {
		return err
	}
	setLinkCount(record, count, ctime)
	content, err := record.EncodeAttributesAndChunks()
	if err != nil {
		return err
	}
	if err := mc.localStore.KvPut(ctx, hardLinkId, content); err != nil || tsNs == 0 {
		return err
	}
	value := make([]byte, 8)
	util.Uint64toBytes(value, uint64(tsNs))
	return mc.localStore.KvPut(ctx, hardLinkCountKey(hardLinkId), value)
}

// keepHardLinkCountLocked gives entry, about to be stored as of tsNs, the link
// count of the shared record if that was set later.
func (mc *MetaCache) keepHardLinkCountLocked(ctx context.Context, entry *filer.Entry, tsNs int64) {
	if tsNs == 0 || mc.hardLinkCountTsNsLocked(ctx, entry.HardLinkId) <= max(tsNs, entry.CommitTsNs) {
		return
	}
	if record, err := mc.hardLinkRecordLocked(ctx, entry.HardLinkId); err == nil && record != nil {
		setLinkCount(entry, record.HardLinkCounter, record.Attr.Ctime)
	}
}

// hardLinkRecordLocked returns the shared record of hardLinkId, nil if there is none.
func (mc *MetaCache) hardLinkRecordLocked(ctx context.Context, hardLinkId filer.HardLinkId) (*filer.Entry, error) {
	content, err := mc.localStore.KvGet(ctx, hardLinkId)
	if errors.Is(err, filer.ErrKvNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	record := &filer.Entry{}
	if err := record.DecodeAttributesAndChunks(content); err != nil {
		return nil, err
	}
	return record, nil
}

func setLinkCount(entry *filer.Entry, count int32, ctime time.Time) {
	entry.HardLinkCounter = count
	if ctime.After(entry.Attr.Ctime) {
		entry.Attr.Ctime = ctime
	}
}

// refreshListedHardLinks brings the shared records of the hard-linked files a
// build listed in dirPath up to the listing. The build stores the entries
// alone, and a read takes the content from the record: one kept from an
// earlier time the file was cached would hide what was listed for good.
//
// A filer that sends no snapshot leaves nothing to order the two by. The
// listing is then taken as the newer one, as it is for the entries.
func (mc *MetaCache) refreshListedHardLinks(ctx context.Context, dirPath util.FullPath, snapshotTsNs int64) error {
	mc.Lock()
	listed := mc.listedHardLinks[dirPath]
	delete(mc.listedHardLinks, dirPath)
	mc.Unlock()

	refresh := func(names []string) error {
		mc.Lock()
		defer mc.Unlock()
		for _, name := range names {
			// from under the record, as it was listed
			entry, err := mc.leveldbStore.FindEntry(ctx, dirPath.Child(name))
			if errors.Is(err, filer_pb.ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if err := mc.refreshHardLinkRecordLocked(ctx, entry, snapshotTsNs); err != nil {
				return err
			}
		}
		return nil
	}
	for names := range slices.Chunk(listed, batchInsertSize) {
		if err := refresh(names); err != nil {
			return err
		}
	}
	return nil
}

// rebaseHardLinkEntryLocked returns the hard-link group's current cached
// content parked at the event's new path — a rename or delayed write whose
// shared blob is newer than the event must not roll that content back, but
// the name still lands. Returns nil when no cached sibling carries the
// group.
func (mc *MetaCache) rebaseHardLinkEntryLocked(ctx context.Context, newEntry *filer.Entry, oldPath util.FullPath) *filer.Entry {
	for _, p := range []util.FullPath{newEntry.FullPath, oldPath} {
		if p == "" {
			continue
		}
		if donor, err := mc.localStore.FindEntry(ctx, p); err == nil && donor != nil && string(donor.HardLinkId) == string(newEntry.HardLinkId) {
			rebased := *donor
			rebased.FullPath = newEntry.FullPath
			return &rebased
		}
	}
	// No sibling path is cached: the shared blob itself holds the group's
	// current content, so park it under the new name.
	if blob, err := mc.localStore.KvGet(ctx, newEntry.HardLinkId); err == nil && len(blob) > 0 {
		rebased := *newEntry
		if err := rebased.DecodeAttributesAndChunks(blob); err == nil {
			rebased.FullPath = newEntry.FullPath
			return &rebased
		}
	}
	return nil
}

// setEntryVersionLocked records the log position an entry write reflects.
// Zero (an unversioned local write) clears the claim: the new content is not
// proven at the old position.
func (mc *MetaCache) setEntryVersionLocked(ctx context.Context, fp util.FullPath, tsNs int64) {
	if tsNs == 0 {
		mc.markEntryUnversionedLocked(ctx, fp)
		return
	}
	value := make([]byte, 8)
	util.Uint64toBytes(value, uint64(tsNs))
	if err := mc.localStore.KvPut(ctx, entryVersionKey(fp), value); err != nil {
		glog.V(1).Infof("set entry version %s: %v", fp, err)
	}
}

// markEntryUnversionedLocked records that a local write replaced an entry's
// content with state no log position describes. Distinct from having no
// record at all: a path with no record is one the directory listing covered,
// so the listing snapshot is its version, while this content is not covered
// by anything and must not inherit that floor.
func (mc *MetaCache) markEntryUnversionedLocked(ctx context.Context, fp util.FullPath) {
	value := make([]byte, 9)
	value[8] = entryVersionUnversioned
	if err := mc.localStore.KvPut(ctx, entryVersionKey(fp), value); err != nil {
		glog.V(1).Infof("mark entry unversioned %s: %v", fp, err)
	}
}

// setEntryTombstoneLocked records a versioned removal. The ninth byte marks
// a tombstone, which fences even with no entry present. After it come the
// inode number of the file removed, zero if unknown, and for a rename away
// the name the file went to (see RemovedSince).
//
// Lifetime: a recreate at the same name overwrites the key, so repeating names
// are self-limiting; distinct names (unique temp files, rotated logs) each keep
// a record until the directory is rebuilt or evicted, which prunes everything
// at or below the new snapshot. The ceiling is therefore the number of
// distinct names deleted in a cached directory since its last listing.
func (mc *MetaCache) setEntryTombstoneLocked(ctx context.Context, fp util.FullPath, tsNs int64, removal EntryInvalidation) error {
	value := make([]byte, 17, 17+len(removal.RenamedTo))
	util.Uint64toBytes(value, uint64(tsNs))
	value[8] = entryVersionTombstone
	util.Uint64toBytes(value[9:], removal.FileInode())
	value = append(value, removal.RenamedTo...)
	err := mc.localStore.KvPut(ctx, entryVersionKey(fp), value)
	if err != nil {
		glog.V(1).Infof("set entry tombstone %s: %v", fp, err)
	}
	return err
}

func (mc *MetaCache) clearEntryVersionLocked(ctx context.Context, fp util.FullPath) {
	if err := mc.localStore.KvDelete(ctx, entryVersionKey(fp)); err != nil {
		glog.V(4).Infof("clear entry version %s: %v", fp, err)
	}
}

func (mc *MetaCache) getEntryVersionRecordLocked(ctx context.Context, fp util.FullPath) (tsNs int64, tombstone bool) {
	tsNs, tombstone, _ = mc.entryVersionRecordLocked(ctx, fp)
	return
}

func (mc *MetaCache) entryVersionRecordLocked(ctx context.Context, fp util.FullPath) (tsNs int64, tombstone, unversioned bool) {
	value, err := mc.localStore.KvGet(ctx, entryVersionKey(fp))
	if err != nil || len(value) < 8 {
		return 0, false, false
	}
	if len(value) >= 9 {
		tombstone = isTombstoneRecord(value)
		unversioned = value[8] == entryVersionUnversioned
	}
	return int64(util.BytesToUint64(value[:8])), tombstone, unversioned
}

// entryVersionBlocksLocked reports whether a change at tsNs is already
// reflected at fp. The path's version is its own record or, lacking one, the
// listing floors — which cover names a listing saw present and absent alike.
// A tombstone fences with no entry present, and a later floor outranks it; a
// plain record only counts while its entry exists: records linger after a
// bulk folder wipe and must not fence a recreate.
//
// removal asks a different question from a write. An entry still present at
// exactly tsNs has the write at that version reflected but not its removal --
// a rename stamps the source and takes the name away at the same version --
// so only a strictly newer record fences one out. A tombstone is the removal
// already reflected, and fences at tsNs like any other write.
func (mc *MetaCache) entryVersionBlocksLocked(ctx context.Context, fp util.FullPath, tsNs int64, removal bool) bool {
	recordTsNs, tombstone, unversioned := mc.entryVersionRecordLocked(ctx, fp)
	if unversioned {
		// Local content no log position describes: fence nothing, so any
		// event can correct it.
		return false
	}
	entry, err := mc.localStore.FindEntry(ctx, fp)
	live := err == nil && entry != nil && !isTtlExpired(entry)
	if !tombstone && !live {
		recordTsNs = 0
	}
	// A live entry reflects its own commit, even under an older listing floor.
	// The stamp of a hard-linked one is that of the content its names share,
	// which a later write through another name leaves here too: that content is
	// fenced by the file's version (hardLinkVersionFloorLocked), not the name.
	if live && len(entry.HardLinkId) == 0 && entry.CommitTsNs > recordTsNs {
		recordTsNs = entry.CommitTsNs
	}
	floorTsNs := mc.entryVersionFloorLocked(fp, recordTsNs)
	if removal && !tombstone {
		return floorTsNs > tsNs
	}
	return floorTsNs >= tsNs
}

// entryExistsLocked reports whether fp has a live entry, applying the same TTL
// expiry the read path does so both agree on what "exists" means.
func (mc *MetaCache) entryExistsLocked(ctx context.Context, fp util.FullPath) bool {
	entry, err := mc.localStore.FindEntry(ctx, fp)
	if err != nil || entry == nil {
		return false
	}
	return !isTtlExpired(entry)
}

// entryVersionFloorLocked raises a path's own version record to its
// directory's listing floor or its section's refresh floor: each listing
// covered every name in its range at its snapshot, so a name without a later
// record of its own is versioned at the snapshot.
func (mc *MetaCache) entryVersionFloorLocked(fp util.FullPath, recordTsNs int64) int64 {
	dir, name := fp.DirAndName()
	if floor := mc.dirVersionFloors[util.FullPath(dir)]; floor > recordTsNs {
		recordTsNs = floor
	}
	if sl := mc.dirSections[util.FullPath(dir)]; sl != nil {
		if floor := sl.floorOf(name); floor > recordTsNs {
			recordTsNs = floor
		}
	}
	return recordTsNs
}

func isTtlExpired(entry *filer.Entry) bool {
	return entry.TtlSec > 0 && entry.Crtime.Add(time.Duration(entry.TtlSec)*time.Second).Before(time.Now())
}

// pruneSupersededTombstonesLocked drops direct-child tombstones at or below
// the listing snapshot: the absence floor now fences what they fenced.
// Tombstones above it (deletions the listing has not seen) survive; deeper
// descendants answer to their own directory's floor.
func (mc *MetaCache) pruneSupersededTombstonesLocked(ctx context.Context, dirPath util.FullPath, snapshotTsNs int64) {
	var superseded [][]byte
	if err := mc.leveldbStore.VisitKvPrefix(ctx, entryVersionChildPrefix(dirPath), func(key, value []byte) error {
		if !isTombstoneRecord(value) {
			return nil
		}
		if int64(util.BytesToUint64(value[:8])) <= snapshotTsNs {
			superseded = append(superseded, key)
		}
		return nil
	}); err != nil {
		glog.V(1).Infof("prune tombstones %s: %v", dirPath, err)
		return
	}
	for _, key := range superseded {
		if err := mc.localStore.KvDelete(ctx, key); err != nil {
			glog.V(1).Infof("prune tombstone %s: %v", string(key), err)
		}
	}
}

// restoreTombstonesLocked gives the names of dirPath that an event removed
// before its build began their tombstones, where the removal is later than the
// listing's snapshot. None was recorded while the directory was not cached, and
// evicting it dropped those it had.
//
// This mount applies its own changes from the filer's answers, ahead of the
// subscription, and a snapshot trails the listing. So an event older than the
// removal, a peer's create of the file, can still arrive after the build. It
// brought the name back, and the name stayed: when the removal arrives as well,
// it is a duplicate.
//
// The listing was read after the removal: a name it has is another file's. A
// removal among buffered, the events that arrived during the build, is left to
// its replay, which also takes a removed directory's children out of the cache.
func (mc *MetaCache) restoreTombstonesLocked(ctx context.Context, dirPath util.FullPath, snapshotTsNs int64, buffered []*filer_pb.SubscribeMetadataResponse) {
	type replayedRemoval struct {
		path util.FullPath
		tsNs int64
	}
	toReplay := make(map[replayedRemoval]struct{}, len(buffered))
	for _, event := range buffered {
		if removal := removalBy(event); removal.Path != "" {
			toReplay[replayedRemoval{removal.Path, event.TsNs}] = struct{}{}
		}
	}
	for i := range mc.dedupRing.size {
		removal := &mc.dedupRing.removals[i]
		if removal.TsNs <= snapshotTsNs {
			continue
		}
		if _, found := toReplay[replayedRemoval{removal.Path, removal.TsNs}]; found {
			continue
		}
		if dir, _ := removal.Path.DirAndName(); util.FullPath(dir) != dirPath || mc.entryExistsLocked(ctx, removal.Path) {
			continue
		}
		if tsNs, tombstone := mc.getEntryVersionRecordLocked(ctx, removal.Path); !tombstone || tsNs < removal.TsNs {
			mc.setEntryTombstoneLocked(ctx, removal.Path, removal.TsNs, *removal)
		}
	}
}

// deleteChildVersionRecordsLocked drops a directory's direct-child version
// records when it is evicted. An uncached directory reads through to the filer
// and gates its own inserts, so its records fence nothing — keeping them only
// grows the store. A rebuild re-derives the floor and tombstones. It reports
// whether every record went.
func (mc *MetaCache) deleteChildVersionRecordsLocked(ctx context.Context, dirPath util.FullPath) bool {
	var keys [][]byte
	if err := mc.leveldbStore.VisitKvPrefix(ctx, entryVersionChildPrefix(dirPath), func(key, value []byte) error {
		keys = append(keys, key)
		return nil
	}); err != nil {
		glog.V(1).Infof("collect version records %s: %v", dirPath, err)
		return false
	}
	deleted := true
	for _, key := range keys {
		if err := mc.localStore.KvDelete(ctx, key); err != nil {
			glog.V(1).Infof("delete version record %s: %v", string(key), err)
			deleted = false
		}
	}
	return deleted
}

func (mc *MetaCache) DeleteEntry(ctx context.Context, fp util.FullPath) (err error) {
	mc.Lock()
	defer mc.Unlock()
	if err = mc.localStore.DeleteEntry(ctx, fp); err != nil {
		return err
	}
	mc.clearEntryVersionLocked(ctx, fp)
	return nil
}

// DropUnstored removes the entry at fp if it is still the one a deferred create
// put there for the file with this inode number: one no filer acknowledged, and
// so without a version. It reports whether it was. The filer may have stored the
// file all the same, its answer lost, so the next lookup asks it before the name
// counts as free (see FindEntryOrRemoval). If the local store takes that no more,
// as on a full cache disk, the listing of the directory goes instead.
func (mc *MetaCache) DropUnstored(ctx context.Context, fp util.FullPath, inode uint64) bool {
	mc.Lock()
	defer mc.Unlock()
	return mc.dropUnstoredLocked(ctx, fp, inode)
}

// MoveUnstored puts entry at its path, for a file that only this mount has yet: another
// client renamed the directory it is in, and no event tells of a file that no filer has.
// What its create put at from goes, if that is there still. An entry that is at the new
// path already is another file's, and stays.
func (mc *MetaCache) MoveUnstored(ctx context.Context, from util.FullPath, entry *filer.Entry) error {
	mc.Lock()
	defer mc.Unlock()
	mc.dropUnstoredLocked(ctx, from, entry.Attr.Inode)
	if there, err := mc.localStore.FindEntry(ctx, entry.FullPath); err == nil && there != nil {
		return nil
	}
	return mc.doInsertEntry(ctx, entry, 0)
}

// dropUnstoredLocked is DropUnstored for a caller that holds the lock.
func (mc *MetaCache) dropUnstoredLocked(ctx context.Context, fp util.FullPath, inode uint64) bool {
	entry, err := mc.localStore.FindEntry(ctx, fp)
	if err != nil || entry == nil || entry.Attr.Inode != inode {
		return false
	}
	if _, _, unversioned := mc.entryVersionRecordLocked(ctx, fp); !unversioned {
		return false
	}
	name, _ := fp.DirAndName()
	dir := util.FullPath(name)
	if err = mc.localStore.DeleteEntry(ctx, fp); err != nil {
		glog.V(1).Infof("drop unstored %s: %v", fp, err)
	} else {
		mc.clearEntryVersionLocked(ctx, fp)
		if mc.isCachedFn(dir) {
			err = mc.setEntryTombstoneLocked(ctx, fp, 0, EntryInvalidation{Inode: inode})
		}
	}
	if err != nil {
		mc.dropListingLocked(dir)
	}
	return true
}

// DropListing has a directory read from the filer again on its next use. A
// listing of it in flight can be older than what makes the caller ask, and
// starts over.
func (mc *MetaCache) DropListing(dir util.FullPath) {
	mc.Lock()
	defer mc.Unlock()
	mc.dropListingLocked(dir)
}

func (mc *MetaCache) dropListingLocked(dir util.FullPath) {
	if _, building := mc.buildLookupAnswers[dir]; building {
		mc.distrustedBuilds[dir] = struct{}{}
	}
	if mc.dropListingFn != nil {
		mc.dropListingFn(dir)
	}
}

func (mc *MetaCache) DeleteFolderChildren(ctx context.Context, fp util.FullPath) (err error) {
	mc.Lock()
	defer mc.Unlock()
	delete(mc.dirVersionFloors, fp)
	delete(mc.madeDirs, fp)
	delete(mc.dirSections, fp)
	mc.deleteChildVersionRecordsLocked(ctx, fp)
	return mc.localStore.DeleteFolderChildren(ctx, fp)
}

// SetPinnedChildFn installs a predicate reporting whether a child holds
// local-only state a rebuild must not discard. See deleteFolderChildrenForRebuild.
func (mc *MetaCache) SetPinnedChildFn(fn func(*filer.Entry) bool) {
	mc.pinnedChildFn = fn
}

// SetDropListingFn installs how a directory's cached listing is dropped, so the
// directory is read from the filer again on its next use. See dropListingsOf.
func (mc *MetaCache) SetDropListingFn(fn func(dir util.FullPath)) {
	mc.dropListingFn = fn
}

// SetUncacheFn installs how a directory's cached listing is dropped for good:
// no lookup builds it anew, only a listing does. See PublishNewDirectory.
func (mc *MetaCache) SetUncacheFn(fn func(dir util.FullPath)) {
	mc.uncacheFn = fn
}

// SetDirLeftFn installs what tells whether the filer no longer has the directory
// this mount knows at a path there. Another client renames it with all that is in
// it, and the event comes later: a listing that the filer gives in between ends
// early, and is not to be cached as the directory's.
func (mc *MetaCache) SetDirLeftFn(fn func(ctx context.Context, dir util.FullPath) bool) {
	mc.dirLeftFn = fn
}

// SetRemovedDirFn installs what is told of each directory the filer reports as
// removed, with the entry it had, before the cache stops having it. It runs in
// the apply loop.
func (mc *MetaCache) SetRemovedDirFn(fn func(dir util.FullPath, entry *filer_pb.Entry, tsNs int64)) {
	mc.removedDirFn = fn
}

// dropListingsOf answers an event the local store could not take, as when the
// cache disk is full: the cached listings the event changes no longer match
// the filer, so each one is dropped and read from the filer again, the way a
// local change whose apply failed drops its directory's listing. The event's
// kernel invalidations and directory notifications still go out, as for an
// event the store took. It runs in the apply loop, in the step that failed, so
// no later request is applied before the event's invalidations: a later
// create of the same name must not be moved by this event's rename.
func (mc *MetaCache) dropListingsOf(resp *filer_pb.SubscribeMetadataResponse, options MetadataResponseApplyOptions) {
	if mc.dropListingFn != nil {
		for _, dir := range listingsChangedBy(resp) {
			mc.dropListingFn(dir)
		}
	}
	// A directory being built is not notified: its build replays the event's
	// part for it, which applyMetadataResponseNow kept, and invalidates its
	// entries again.
	mc.applyMetadataSideEffectsSkippingBuildingDirs(resp, options)
}

// listingsChangedBy lists the directories whose cached listings an event
// changes: the parents it leaves and enters, and a directory it creates, moves
// or deletes.
func listingsChangedBy(resp *filer_pb.SubscribeMetadataResponse) []util.FullPath {
	dirs := collectDirectoryNotifications(resp)
	if old := resp.GetEventNotification().GetOldEntry(); old != nil && old.IsDirectory {
		oldPath := util.NewFullPath(resp.Directory, old.Name)
		for _, dir := range dirs {
			if dir == oldPath {
				return dirs
			}
		}
		dirs = append(dirs, oldPath)
	}
	return dirs
}

// rebuildWipeBatchSize caps how many cached children one locked step of a
// rebuild's wipe visits. Every metadata read in the mount takes mc's read lock,
// and a pending writer blocks new readers, so a wipe that held the write lock
// across a whole directory stalled lookups in unrelated directories for as long
// as the scan took — longer still while leveldb carries the deletion markers of
// earlier wipes of the same directory.
const rebuildWipeBatchSize = 1024

// deleteFolderChildrenForRebuild clears a directory's cached children ahead of a
// rebuild, but keeps any child flagged pinned by pinnedChildFn — a local-only
// create not yet flushed to the filer. A rebuild refills from a filer listing
// that does not include such a create; a blind wipe would drop it and then
// markCachedFn publishes the directory authoritatively cached without a file the
// client created, so it vanishes from the mount.
//
// The wipe runs in batches and lets go of the lock between them, so what the
// single-lock wipe made wait now lands while it runs: a create's placeholder,
// which keepInsertsDuringWipe keeps, and the unlink or rename that ends such a
// file before the listing starts, which vacateDuringWipe applies.
func (mc *MetaCache) deleteFolderChildrenForRebuild(ctx context.Context, dirPath util.FullPath) error {
	defer mc.keepInsertsDuringWipe(dirPath)()
	startFrom := ""
	for {
		last, err := mc.deleteFolderChildrenBatch(ctx, dirPath, startFrom)
		if err != nil {
			return err
		}
		if last == "" {
			return nil
		}
		startFrom = last
	}
}

// keepInsertsDuringWipe makes a wipe of dirPath keep the children inserted
// until the returned func runs. A deferred create inserts its placeholder
// before its handle pins it; the single-lock wipe kept such an insert by
// making it wait, and a batch running in that gap must not drop it either.
func (mc *MetaCache) keepInsertsDuringWipe(dirPath util.FullPath) func() {
	mc.Lock()
	mc.rebuildWipeInserts[dirPath] = make(map[string]struct{})
	delete(mc.listedHardLinks, dirPath) // the listing starts over
	mc.Unlock()
	return func() {
		mc.Lock()
		delete(mc.rebuildWipeInserts, dirPath)
		mc.Unlock()
	}
}

// deleteFolderChildrenBatch deletes the unpinned ones among the next
// rebuildWipeBatchSize children of dirPath that sort after startFrom. It
// returns the name to resume from, or "" once the directory is exhausted. A
// child is judged pinned under the same lock that deletes it, so a create
// pinned between batches survives as surely as one pinned before the wipe
// began.
func (mc *MetaCache) deleteFolderChildrenBatch(ctx context.Context, dirPath util.FullPath, startFrom string) (string, error) {
	mc.Lock()
	defer mc.Unlock()
	visited := 0
	var doomed []util.FullPath
	inserted := mc.rebuildWipeInserts[dirPath]
	last, err := mc.localStore.ListDirectoryEntries(ctx, dirPath, startFrom, false, rebuildWipeBatchSize, func(entry *filer.Entry) (bool, error) {
		visited++
		if _, kept := inserted[entry.Name()]; kept {
			return true, nil
		}
		if mc.pinnedChildFn == nil || !mc.pinnedChildFn(entry) {
			doomed = append(doomed, entry.FullPath)
		}
		return true, nil
	})
	if err != nil {
		return "", err
	}
	if err := mc.batchStore.BatchDeleteEntries(ctx, doomed); err != nil {
		return "", err
	}
	if visited < rebuildWipeBatchSize {
		return "", nil
	}
	return last, nil
}

// ErrDirectoryNotCached is what ListDirectoryEntries returns when the cache does
// not hold all children of the directory. The caller has visited it, but since
// then it has expired, or was dropped, and may be wiped or half rebuilt.
var ErrDirectoryNotCached = errors.New("directory is not cached any more")

// ListDirectoryEntries reports the last name the store reached, which is not
// the last name handed to eachEntryFunc: an expired child is dropped here after
// the store has already spent it against limit. A caller paginating by count
// would read a short batch as the end of the directory, and one resuming from
// the last name it saw would re-read the dropped ones forever.
func (mc *MetaCache) ListDirectoryEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, eachEntryFunc filer.ListEachEntryFunc) (lastFileName string, err error) {
	mc.RLock()
	defer mc.RUnlock()

	if !mc.isCachedFn(dirPath) {
		return "", ErrDirectoryNotCached
	}

	return mc.localStore.ListDirectoryEntries(ctx, dirPath, startFileName, includeStartFile, limit, func(entry *filer.Entry) (bool, error) {
		if entry.TtlSec > 0 && entry.Crtime.Add(time.Duration(entry.TtlSec)*time.Second).Before(time.Now()) {
			return true, nil
		}
		mc.mapIdFromFilerToLocal(entry)
		return eachEntryFunc(entry)
	})
}

// LocalOnlyChildren returns, in name order, the children of dirPath that the
// local store holds and a rebuild keeps (see SetPinnedChildFn): files this
// mount created that are not on the filer yet. It covers the names after
// startFileName and, unless stopFileName is empty, up to it. A listing read
// through from the filer leaves them out; whether the directory is cached does
// not matter.
func (mc *MetaCache) LocalOnlyChildren(ctx context.Context, dirPath util.FullPath, startFileName, stopFileName string) ([]*filer.Entry, error) {
	if mc.pinnedChildFn == nil {
		return nil, nil
	}
	mc.RLock()
	defer mc.RUnlock()
	var children []*filer.Entry
	_, err := mc.localStore.ListDirectoryEntries(ctx, dirPath, startFileName, false, math.MaxInt64, func(entry *filer.Entry) (bool, error) {
		if stopFileName != "" && entry.Name() > stopFileName {
			return false, nil
		}
		if entry.TtlSec > 0 && entry.Crtime.Add(time.Duration(entry.TtlSec)*time.Second).Before(time.Now()) {
			return true, nil
		}
		if mc.pinnedChildFn(entry) {
			mc.mapIdFromFilerToLocal(entry)
			children = append(children, entry)
		}
		return true, nil
	})
	return children, err
}

func (mc *MetaCache) markOversized(dirPath util.FullPath) {
	mc.Lock()
	defer mc.Unlock()
	mc.oversizedDirs[dirPath] = struct{}{}
}

func (mc *MetaCache) isOversized(dirPath util.FullPath) bool {
	mc.RLock()
	defer mc.RUnlock()
	_, found := mc.oversizedDirs[dirPath]
	return found
}

func (mc *MetaCache) Shutdown() {
	done := make(chan error, 1)

	mc.applyStateMu.Lock()
	if !mc.applyClosed {
		mc.applyClosed = true
		mc.applyCh <- metadataApplyRequest{
			kind: metadataShutdown,
			done: done,
		}
	}
	mc.applyStateMu.Unlock()

	select {
	case <-done:
	case <-mc.applyDone:
	}

	<-mc.applyDone

	// The apply loop is the only dispatcher of entry invalidations; with it
	// stopped, drain and stop the invalidate worker before closing the store.
	mc.invalidateWorker.Shutdown()

	mc.Lock()
	defer mc.Unlock()
	mc.localStore.Shutdown()
}

func (mc *MetaCache) mapIdFromFilerToLocal(entry *filer.Entry) {
	entry.Attr.Uid, entry.Attr.Gid = mc.uidGidMapper.FilerToLocal(entry.Attr.Uid, entry.Attr.Gid)
}

func (mc *MetaCache) Debug() {
	if debuggable, ok := mc.localStore.(filer.Debuggable); ok {
		println("start debugging")
		debuggable.Debug(os.Stderr)
	}
}

// IsDirectoryCached returns true if the directory has been fully cached
// (i.e., all entries have been loaded via EnsureVisited or ReadDir).
func (mc *MetaCache) IsDirectoryCached(dirPath util.FullPath) bool {
	return mc.isCachedFn(dirPath)
}

func (mc *MetaCache) noteDirectoryUpdate(dirPath util.FullPath) {
	if mc.onDirectoryUpdate != nil {
		mc.onDirectoryUpdate(dirPath)
	}
}

func (mc *MetaCache) enqueueAndWait(ctx context.Context, req metadataApplyRequest) error {
	if ctx == nil {
		ctx = context.Background()
	}
	// Use a non-cancellable context for the queued operation so a
	// cancelled caller doesn't abort a build/complete mid-way.
	req.ctx = context.Background()
	req.done = make(chan error, 1)
	if err := mc.enqueueApplyRequest(req); err != nil {
		return err
	}
	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-mc.applyDone:
		// The loop ended. It answered what it found in the queue, not a
		// request that came after.
		select {
		case err := <-req.done:
			return err
		default:
			return ErrClosed
		}
	}
}

func (mc *MetaCache) enqueueApplyRequest(req metadataApplyRequest) error {
	mc.applyStateMu.Lock()
	if mc.applyClosed {
		mc.applyStateMu.Unlock()
		return ErrClosed
	}
	// Release the mutex before the potentially-blocking channel send so that
	// Shutdown can still acquire it to set applyClosed when the channel is full.
	mc.applyStateMu.Unlock()
	select {
	case mc.applyCh <- req:
		return nil
	case <-mc.applyDone:
		return ErrClosed
	}
}

func (mc *MetaCache) runApplyLoop() {
	defer close(mc.applyDone)

	for req := range mc.applyCh {
		req.done <- mc.handleApplyRequest(req)
		close(req.done)
		if req.kind == metadataShutdown {
			mc.drainApplyCh()
			return
		}
	}
}

// drainApplyCh non-blockingly drains any remaining requests from applyCh
// after a shutdown sentinel, signalling each caller so they don't block.
func (mc *MetaCache) drainApplyCh() {
	for {
		select {
		case req := <-mc.applyCh:
			req.done <- ErrClosed
			close(req.done)
		default:
			return
		}
	}
}

func (mc *MetaCache) handleApplyRequest(req metadataApplyRequest) error {
	switch req.kind {
	case metadataApplyEvent:
		if mc.holdForRename(req) {
			return nil
		}
		return mc.applyMetadataResponseNow(req.ctx, req.resp, req.options)
	case metadataBeginBuild:
		return mc.beginDirectoryBuildNow(req.buildPath)
	case metadataCompleteBuild:
		return mc.completeDirectoryBuildNow(req.ctx, req.buildPath, req.snapshotTsNs, req.sections)
	case metadataAbortBuild:
		return mc.abortDirectoryBuildNow(req.buildPath)
	case metadataPurgeDir:
		return mc.purgeDirectoryChildrenNow(req.ctx, req.buildPath, req.resetFn)
	case metadataDiscardBuilds:
		for _, state := range mc.buildingDirs {
			state.discarded = true
		}
		if req.resetFn != nil {
			req.resetFn()
		}
		return nil
	case metadataSectionRefresh:
		return mc.applySectionRefreshNow(req.ctx, req.buildPath, req.refresh)
	case metadataReleaseRename:
		mc.releaseRenameNow(req.renamedTo)
		return nil
	case metadataShutdown:
		return nil
	default:
		return nil
	}
}

// EntryInvalidation describes one path's metadata change for an open-handle
// refresh.
type EntryInvalidation struct {
	Path    util.FullPath
	Entry   *filer_pb.Entry // entry now at path per the event; nil when the path was vacated
	TsNs    int64           // the event's filer log position; 0 for locally built events
	Deleted bool            // vacated by a delete, not a rename away — the file lives on elsewhere
	// RenamedTo is the destination when a rename vacated this path: the file
	// lives on there, so an open handle follows it rather than being orphaned.
	RenamedTo util.FullPath
	// RenamedNs is the commit stamp of the entry at RenamedTo, 0 from a filer that
	// stamps none.
	RenamedNs int64
	// RenamedFrom is the source when a rename brought Entry to this path:
	// whatever file had the name before is not the one that has it now.
	RenamedFrom util.FullPath
	// Replaced is the entry that Entry was written over at the path. A create
	// has none, and neither has a rename: the filer tells of a file that one
	// replaced by an event of its own, the removal of that file.
	Replaced *filer_pb.Entry
	// Signatures from the event. The filer that logged it appends its own, so
	// this identifies the clock domain TsNs belongs to.
	Signatures []int32
	// MutationTsNs is the commit stamp of the change, which the entry it stored
	// has as well. TsNs is later if the log was past that place already. It is
	// TsNs for an event without a stamp, and 0 for locally built ones.
	MutationTsNs int64
	// WasDirectory records what used to be at a vacated path. Entry is nil
	// once the path is empty, so this is the only thing left saying whether a
	// directory or a file went away.
	WasDirectory bool
	// LiveHardLinkId is set when a delete, or a write of another file over the
	// name, left other names holding the hard-linked file, by the count the
	// filer kept its chunks on.
	LiveHardLinkId []byte
	// Inode and Crtime say which file the event is about, from the entry it
	// carries (for a vacated path, the entry that left it): the inode number
	// the file's creator stored and its creation time in seconds, zero where
	// unknown. HardLinkId names an entry known by its link record instead. A
	// writer that renames tmp files into place recreates the same name every
	// few seconds, so a delayed event can find a later file at its path.
	Inode      uint64
	Crtime     int64
	HardLinkId []byte
}

// identifiedBy fills in which file the invalidation is about from entry.
func (inv EntryInvalidation) identifiedBy(entry *filer_pb.Entry) EntryInvalidation {
	if attributes := entry.GetAttributes(); attributes != nil {
		inv.Inode, inv.Crtime = attributes.Inode, attributes.Crtime
	}
	inv.HardLinkId = entry.GetHardLinkId()
	return inv
}

// movedTo makes the unlink a rename's split-off delete half reports into the
// rename away to dest it was; with no dest it is unchanged.
func (inv EntryInvalidation) movedTo(dest util.FullPath) EntryInvalidation {
	if dest != "" && inv.Deleted {
		inv.Deleted, inv.RenamedTo, inv.LiveHardLinkId = false, dest, nil
	}
	return inv
}

// FileInode is the inode number of the file the event is about, or zero when
// the event cannot tell it: no number recorded, or a hard link.
func (inv EntryInvalidation) FileInode() uint64 {
	if len(inv.HardLinkId) > 0 {
		return 0
	}
	return inv.Inode
}

type metadataResponseSideEffects struct {
	dirsToNotify  []util.FullPath
	invalidations []EntryInvalidation
}

func (mc *MetaCache) applyMetadataResponseNow(ctx context.Context, resp *filer_pb.SubscribeMetadataResponse, options MetadataResponseApplyOptions) error {
	if mc.shouldSkipDuplicateEvent(resp) {
		return nil
	}
	if to := mc.renameHalves.movedTo(resp, !options.InvalidateEntries); to != "" {
		options.renamedTo = to
	}
	if message := resp.GetEventNotification(); mc.removedDirFn != nil && options.InvalidateEntries && options.renamedTo == "" &&
		message.GetOldEntry().GetIsDirectory() && message.GetNewEntry() == nil {
		mc.removedDirFn(util.NewFullPath(resp.Directory, message.OldEntry.Name), message.OldEntry, resp.TsNs)
	}

	immediateEvents, bufferedEvents := mc.routeMetadataResponse(resp)
	if len(bufferedEvents) == 0 {
		_, err := mc.applyMetadataResponseDirect(ctx, resp, options, false)
		if err != nil {
			mc.dropListingsOf(resp, options)
		}
		return err
	}

	var immediateErr error
	for _, immediateEvent := range immediateEvents {
		if _, immediateErr = mc.applyMetadataResponseDirect(ctx, immediateEvent, replayOptionsOf(resp, immediateEvent, options), false); immediateErr != nil {
			break
		}
	}
	if immediateErr == nil {
		// Apply side effects but skip directory notifications for dirs that are
		// currently being built. Notifying a building dir can trigger
		// markDirectoryReadThrough → DeleteFolderChildren, wiping entries that
		// EnsureVisited already inserted, leaving an incomplete cache.
		mc.applyMetadataSideEffectsSkippingBuildingDirs(resp, options)
	}
	// A building directory's part is kept for its replay even when the part
	// applied now failed: a build that published its listing without it would
	// hide a file renamed into the directory.
	for buildDir, events := range bufferedEvents {
		state := mc.buildingDirs[buildDir]
		if state == nil {
			continue
		}
		state.bufferedEvents = append(state.bufferedEvents, events...)
		for _, event := range events {
			if replayOptions := replayOptionsOf(resp, event, options); replayOptions.OldEntryIs != nil || replayOptions.renamedTo != "" {
				if state.replayOptions == nil {
					state.replayOptions = make(map[*filer_pb.SubscribeMetadataResponse]MetadataResponseApplyOptions)
				}
				state.replayOptions[event] = replayOptions
			}
		}
		for _, declined := range mc.vacateDuringWipe(ctx, events, options.OldEntryIs) {
			if state.declinedRemovals == nil {
				state.declinedRemovals = make(map[*filer_pb.SubscribeMetadataResponse]struct{})
			}
			state.declinedRemovals[declined] = struct{}{}
		}
	}
	if immediateErr != nil {
		mc.dropListingsOf(resp, options)
	}
	return immediateErr
}

// vacateDuringWipe takes out of the store, at once, the paths that events
// buffered for a directory vacate while its rebuild wipe runs. The build
// replays only the events later than its listing's snapshot and leaves the
// earlier ones to the listing, which starts after the wipe. A listing shows
// that a file is gone only by not having it, and that removes nothing: an
// entry the wipe kept, a deferred create's placeholder, would stay cached
// after its file was flushed and then unlinked or renamed away before the
// wipe ended. Once the wipe is over the store holds what the listing put
// there, and a removal earlier than the snapshot may still arrive, so the
// event is left to the replay again.
//
// It returns the removals it declined as being of another file, by the entry
// they name or by oldEntryIs, which an unversioned listing would otherwise
// replay over the entry the wipe kept.
func (mc *MetaCache) vacateDuringWipe(ctx context.Context, events []*filer_pb.SubscribeMetadataResponse, oldEntryIs func(cached *filer_pb.Entry) bool) (declined []*filer_pb.SubscribeMetadataResponse) {
	mc.Lock()
	defer mc.Unlock()
	for _, event := range events {
		oldDir, hasOld := metadataOldParentDir(event)
		if !hasOld {
			continue
		}
		if _, wiping := mc.rebuildWipeInserts[oldDir]; !wiping {
			continue
		}
		old := event.EventNotification.OldEntry
		oldPath := oldDir.Child(old.Name)
		if newDir, hasNew := metadataNewParentDir(event); hasNew && newDir.Child(event.EventNotification.NewEntry.Name) == oldPath {
			continue // rewritten in place
		}
		if event.TsNs != 0 && mc.entryVersionBlocksLocked(ctx, oldPath, event.TsNs, true) {
			continue // older than what is cached there
		}
		// A placeholder is unversioned and fenced against nothing, so a late
		// removal of an earlier file of the same name is told apart by the
		// file it took away.
		cached, err := mc.localStore.FindEntry(ctx, oldPath)
		if err != nil || cached == nil {
			continue
		}
		if !isCachedFile(old, cached) || (oldEntryIs != nil && !oldEntryIs(cached.ToProtoEntry())) {
			declined = append(declined, event)
			continue
		}
		// OP=MV, as where a replayed event vacates a path: taking a name out
		// of the cache is not an unlink of a hard link's shared record.
		if err := mc.localStore.DeleteEntry(context.WithValue(ctx, "OP", "MV"), oldPath); err != nil {
			glog.V(1).Infof("vacate %s while its directory is wiped: %v", oldPath, err)
			continue
		}
		// The placeholder's record goes with it, or the name would stay
		// unversioned.
		mc.clearEntryVersionLocked(ctx, oldPath)
	}
	return declined
}

// declinedRemovalForReplay returns the removal the wipe declined, or only the
// name it puts in place if the entry the replay finds there is still another
// file. Earlier buffered events may have replaced the one the wipe saw, and
// the listing may have put another file there since. A removal checked by
// oldEntryIs also gives up a path that holds nothing: there is no file of its
// own left there to report gone.
func (mc *MetaCache) declinedRemovalForReplay(ctx context.Context, event *filer_pb.SubscribeMetadataResponse, oldEntryIs func(cached *filer_pb.Entry) bool) *filer_pb.SubscribeMetadataResponse {
	mc.Lock()
	defer mc.Unlock()
	oldDir, _ := metadataOldParentDir(event)
	old := event.EventNotification.OldEntry
	cached, err := mc.localStore.FindEntry(ctx, oldDir.Child(old.Name))
	if oldEntryIs != nil {
		if err != nil || cached == nil || !oldEntryIs(cached.ToProtoEntry()) {
			return metadataCreateFragment(event)
		}
		return event
	}
	if err != nil || cached == nil || isCachedFile(old, cached) {
		return event
	}
	return metadataCreateFragment(event)
}

// isCachedFile reports whether old, the entry an event took away, is the file
// cached at its path: the same inode, or with no inode to compare, the same
// creation time. An event that only names the file cannot tell, and is taken
// at its word.
func isCachedFile(old *filer_pb.Entry, cached *filer.Entry) bool {
	attributes := old.GetAttributes()
	if attributes == nil {
		return true
	}
	if attributes.Inode != 0 && cached.Attr.Inode != 0 {
		return attributes.Inode == cached.Attr.Inode
	}
	return attributes.Crtime == 0 || attributes.Crtime == cached.Attr.Crtime.Unix()
}

// applyMetadataResponseDirect returns the event as it applied: resp, or what
// is left of it once the store refused its removal.
func (mc *MetaCache) applyMetadataResponseDirect(ctx context.Context, resp *filer_pb.SubscribeMetadataResponse, options MetadataResponseApplyOptions, allowUncachedInsert bool) (*filer_pb.SubscribeMetadataResponse, error) {
	applied, err := mc.applyMetadataResponseLocked(ctx, resp, options, allowUncachedInsert)
	if err != nil {
		return nil, err
	}
	if applied != nil {
		mc.applyMetadataSideEffects(applied, options)
	}
	return applied, nil
}

func (mc *MetaCache) applyMetadataSideEffects(resp *filer_pb.SubscribeMetadataResponse, options MetadataResponseApplyOptions) {
	sideEffects := metadataResponseSideEffects{}
	if options.NotifyDirectories {
		sideEffects.dirsToNotify = collectDirectoryNotifications(resp)
	}
	if options.InvalidateEntries {
		for _, invalidation := range collectEntryInvalidations(resp) {
			sideEffects.invalidations = append(sideEffects.invalidations, invalidation.movedTo(options.renamedTo))
		}
	}
	for _, dirPath := range sideEffects.dirsToNotify {
		mc.noteDirectoryUpdate(dirPath)
	}
	mc.invalidateWorker.Enqueue(sideEffects.invalidations...)
}

// applyMetadataSideEffectsSkippingBuildingDirs is like applyMetadataSideEffects
// but suppresses directory notifications for dirs currently in buildingDirs.
// This prevents markDirectoryReadThrough from wiping entries mid-build.
func (mc *MetaCache) applyMetadataSideEffectsSkippingBuildingDirs(resp *filer_pb.SubscribeMetadataResponse, options MetadataResponseApplyOptions) {
	sideEffects := metadataResponseSideEffects{}
	if options.NotifyDirectories {
		sideEffects.dirsToNotify = collectDirectoryNotifications(resp)
	}
	if options.InvalidateEntries {
		for _, invalidation := range collectEntryInvalidations(resp) {
			sideEffects.invalidations = append(sideEffects.invalidations, invalidation.movedTo(options.renamedTo))
		}
	}
	for _, dirPath := range sideEffects.dirsToNotify {
		if _, building := mc.buildingDirs[dirPath]; !building {
			mc.noteDirectoryUpdate(dirPath)
		}
	}
	mc.invalidateWorker.Enqueue(sideEffects.invalidations...)
}

// WaitForEntryInvalidations blocks until every invalidation enqueued so far
// has been processed by the invalidate worker. Intended for tests and
// shutdown paths that need the previously-synchronous behavior.
func (mc *MetaCache) WaitForEntryInvalidations() {
	mc.invalidateWorker.Drain()
}

// WaitForEntryInvalidationsWithin is WaitForEntryInvalidations with a bound:
// it reports whether every invalidation enqueued before the call was
// processed in time. One can wait long, for a handle lock or for the kernel to
// take a notification.
func (mc *MetaCache) WaitForEntryInvalidationsWithin(timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		mc.invalidateWorker.Drain()
		close(done)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

func (mc *MetaCache) applyMetadataResponseLocked(ctx context.Context, resp *filer_pb.SubscribeMetadataResponse, options MetadataResponseApplyOptions, allowUncachedInsert bool) (*filer_pb.SubscribeMetadataResponse, error) {
	message := resp.GetEventNotification()
	if message == nil {
		return resp, nil
	}
	applied := resp

	var oldPath util.FullPath
	var newPath util.FullPath
	var newEntry *filer.Entry
	hideNewPath := false
	if message.OldEntry != nil {
		oldPath = util.NewFullPath(resp.Directory, message.OldEntry.Name)
	}

	if message.NewEntry != nil {
		dir := resp.Directory
		if message.NewParentPath != "" {
			dir = message.NewParentPath
		}
		newPath = util.NewFullPath(dir, message.NewEntry.Name)
		hideNewPath = mc.shouldHideEntry(newPath)
		if !hideNewPath {
			newEntry = filer.FromPbEntry(dir, message.NewEntry)
		}
	}

	mc.Lock()
	if options.InvalidateEntries && newEntry != nil {
		dir, _ := newEntry.DirAndName()
		if made, making := mc.newDirs[util.FullPath(dir)]; making {
			made.entered = true
			mc.newDirs[util.FullPath(dir)] = made
		}
	}
	// Last-writer-wins per entry: an event at or below an entry's version is
	// already reflected in it, and applying it would roll the entry back while
	// the version keeps the newer claim. Each half is gated independently,
	// except an in-place update: a reflected one must not remove its entry.
	if resp.TsNs != 0 {
		if oldPath != "" && mc.entryVersionBlocksLocked(ctx, oldPath, resp.TsNs, true) {
			oldPath = ""
		}
		if newEntry != nil {
			if mc.entryVersionBlocksLocked(ctx, newEntry.FullPath, resp.TsNs, false) {
				if oldPath == newEntry.FullPath {
					oldPath = ""
				}
				newEntry = nil
			} else if mc.hardLinkVersionFloorLocked(ctx, newEntry.HardLinkId) > resp.TsNs {
				// The group's shared content is newer than this event — the
				// stale copy must not overwrite it, but a rename's new name
				// still lands: rebase the group's current content onto the
				// new path when a cached sibling carries it.
				droppedPath := newEntry.FullPath
				newEntry = mc.rebaseHardLinkEntryLocked(ctx, newEntry, oldPath)
				if newEntry == nil {
					// No donor carries the group, so the name cannot land:
					// stale its section and let the next lookup refresh it in.
					mc.noteSectionChangeLocked(droppedPath, time.Now())
				}
			}
		}
	}
	if oldPath != "" && options.OldEntryIs != nil {
		if cached, err := mc.localStore.FindEntry(ctx, oldPath); err != nil || cached == nil || !options.OldEntryIs(cached.ToProtoEntry()) {
			oldPath = ""
			applied = metadataCreateFragment(resp)
		}
	}
	// Only foreign churn counts toward section invalidation: this mount's own
	// writes are ground truth for its cache.
	if options.InvalidateEntries {
		now := time.Now()
		if oldPath != "" {
			mc.noteSectionChangeLocked(oldPath, now)
		}
		if newEntry != nil && newEntry.FullPath != oldPath {
			mc.noteSectionChangeLocked(newEntry.FullPath, now)
		}
	}
	if options.InvalidateEntries && newEntry != nil {
		dir, _ := newEntry.DirAndName()
		mc.noteEntryOfNewDirectoryLocked(util.FullPath(dir), resp.TsNs)
	}
	var removal EntryInvalidation
	if oldPath != "" {
		removal = removalBy(resp).movedTo(options.renamedTo)
	}
	err := mc.atomicUpdateEntryFromFilerLocked(ctx, oldPath, newEntry, allowUncachedInsert, resp.TsNs, removal)
	if err == nil && message.OldEntry != nil && message.NewEntry == nil && options.renamedTo == "" {
		// The file's other names read their count from the shared record, and no
		// event tells of each. The filer counted before it took the name off.
		if old := message.OldEntry; len(old.HardLinkId) != 0 && old.HardLinkCounter > 1 && mc.hardLinkVersionFloorLocked(ctx, old.HardLinkId) < resp.TsNs {
			err = mc.setHardLinkCountLocked(ctx, old.HardLinkId, old.HardLinkCounter-1, time.Unix(0, resp.TsNs), resp.TsNs)
		}
	}
	if err == nil && hideNewPath {
		if purgeErr := mc.purgeEntryLocked(ctx, newPath, message.NewEntry.IsDirectory); purgeErr != nil {
			err = purgeErr
		}
	}
	// When a directory is deleted or moved, remove its cached descendants
	// so stale children cannot be served from the local cache.
	if err == nil && oldPath != "" && message.OldEntry != nil && message.OldEntry.IsDirectory {
		isDelete := message.NewEntry == nil
		isMove := message.NewEntry != nil && (message.NewParentPath != resp.Directory || message.NewEntry.Name != message.OldEntry.Name)
		if isDelete || isMove {
			mc.dropDirectoryLocked(ctx, oldPath, message.OldEntry)
		}
	}
	mc.Unlock()
	if err != nil {
		return nil, err
	}
	return applied, nil
}

func (mc *MetaCache) beginDirectoryBuildNow(dirPath util.FullPath) error {
	if _, found := mc.buildingDirs[dirPath]; found {
		return nil
	}
	mc.buildingDirs[dirPath] = &directoryBuildState{}
	// From here the lookups answered by the filer wait for the build: its
	// listing is not taken yet. A build that failed to complete leaves its
	// answers until its abort; they are older than this build's listing.
	mc.Lock()
	mc.buildLookupAnswers[dirPath] = make(map[string]*filer_pb.Entry)
	mc.Unlock()
	return nil
}

func (mc *MetaCache) abortDirectoryBuildNow(dirPath util.FullPath) error {
	delete(mc.buildingDirs, dirPath)
	mc.Lock()
	delete(mc.buildLookupAnswers, dirPath)
	delete(mc.distrustedBuilds, dirPath)
	mc.Unlock()
	return nil
}

// publishDirectoryBuild stores the entries the filer answered lookups with
// while a directory was being built, each through the check CacheLookupAnswer
// makes: over the listing's floor and the replayed events, an answer newer than
// what they left at its name replaces it. Then it marks the directory cached,
// unless the store refused an answer. Both under one hold of the lock: a lookup
// answered meanwhile finds the directory either building or cached, and its
// answer kept either way.
//
// A listing without a snapshot does not order the answers, and they are dropped:
// a name it does not have can have been removed since the filer answered.
func (mc *MetaCache) publishDirectoryBuild(ctx context.Context, dirPath util.FullPath, snapshotTsNs int64) error {
	mc.Lock()
	defer mc.Unlock()
	answers := mc.buildLookupAnswers[dirPath]
	delete(mc.buildLookupAnswers, dirPath)
	if made, making := mc.newDirs[dirPath]; making {
		made.entered = true // it can be of the earlier directory
		mc.newDirs[dirPath] = made
	}
	if _, distrusted := mc.distrustedBuilds[dirPath]; distrusted {
		delete(mc.distrustedBuilds, dirPath)
		return ErrDirectoryBuildDiscarded
	}
	if snapshotTsNs == 0 {
		answers = nil
	}
	for _, answer := range answers {
		if _, _, err := mc.cacheLookupAnswerLocked(ctx, dirPath, answer); err != nil {
			return err
		}
	}
	delete(mc.madeDirs, dirPath) // the directory listed can be a later one
	mc.markCachedFn(dirPath)
	return nil
}

// purgeDirectoryChildrenNow runs in the apply loop, serialized with
// completeDirectoryBuildNow's markCachedFn, so no build publish interleaves
// between resetFn (clears the cached flag) and the store wipe. Skipping a
// building directory avoids deleting entries the build inserted but hasn't yet
// published. Together these keep a directory from ending up flagged cached over
// an empty store — which hides every file in it though they remain on the filer.
func (mc *MetaCache) purgeDirectoryChildrenNow(ctx context.Context, dirPath util.FullPath, resetFn func()) error {
	if mc.isBuildingDir(dirPath) {
		return nil
	}
	mc.Lock()
	defer mc.Unlock()
	if resetFn != nil {
		resetFn() // under the lock: a mkdir marks its directory cached off the loop
	}
	delete(mc.dirVersionFloors, dirPath)
	delete(mc.madeDirs, dirPath)
	delete(mc.dirSections, dirPath)
	mc.deleteChildVersionRecordsLocked(ctx, dirPath)
	return mc.localStore.DeleteFolderChildren(ctx, dirPath)
}

func (mc *MetaCache) completeDirectoryBuildNow(ctx context.Context, dirPath util.FullPath, snapshotTsNs int64, sections *sectionList) error {
	state := mc.buildingDirs[dirPath]
	delete(mc.buildingDirs, dirPath)

	if state == nil {
		return nil
	}
	if state.discarded {
		return ErrDirectoryBuildDiscarded
	}

	// The listing covered every child at its snapshot, so one directory floor
	// versions them all — a child only needs its own record once a later event
	// touches it. An unversioned listing (pre-upgrade filer) instead clears the
	// children's records, or a re-inserted entry would inherit a stale one.
	mc.Lock()
	mc.dirSections[dirPath] = sections
	if snapshotTsNs != 0 {
		mc.dirVersionFloors[dirPath] = snapshotTsNs
		mc.pruneSupersededTombstonesLocked(ctx, dirPath, snapshotTsNs)
		mc.restoreTombstonesLocked(ctx, dirPath, snapshotTsNs, state.bufferedEvents)
	} else {
		delete(mc.dirVersionFloors, dirPath)
		if !mc.deleteChildVersionRecordsLocked(ctx, dirPath) {
			// A record that stays would filter the events of its child.
			mc.Unlock()
			return fmt.Errorf("delete version records of %s", dirPath)
		}
	}
	mc.Unlock()
	if err := mc.refreshListedHardLinks(ctx, dirPath, snapshotTsNs); err != nil {
		return err
	}

	for i, event := range state.bufferedEvents {
		replayOptions := state.replayOptions[event]
		// Decided here for the invalidations below too, including for an
		// event the listing already covers.
		_, declined := state.declinedRemovals[event]
		if declined || (replayOptions.OldEntryIs != nil && event.GetEventNotification().GetOldEntry() != nil) {
			event = mc.declinedRemovalForReplay(ctx, event, replayOptions.OldEntryIs)
			state.bufferedEvents[i] = event
			if event == nil {
				continue
			}
		}
		// When the server provided a snapshot timestamp, skip events that
		// the listing already included. When snapshotTsNs == 0 (empty
		// directory — server returned no entries and no snapshot), replay
		// ALL buffered events to avoid dropping mutations due to
		// client/server clock skew.
		if snapshotTsNs != 0 && event.TsNs != 0 && event.TsNs <= snapshotTsNs {
			continue
		}
		applied, err := mc.applyMetadataResponseDirect(ctx, event, replayOptions, true)
		if err != nil {
			return err
		}
		state.bufferedEvents[i] = applied
	}

	publishErr := mc.publishDirectoryBuild(ctx, dirPath, snapshotTsNs)

	// Re-invalidate every buffered event: each ran against a mid-build store,
	// so a handle can hold older state than the completed directory. After
	// markCachedFn, versioned at the snapshot to outrank the mid-build install.
	// Also when an answer could not be stored: the events are all applied.
	for _, event := range state.bufferedEvents {
		if event == nil {
			continue
		}
		if event.TsNs < snapshotTsNs {
			event.TsNs = snapshotTsNs
		}
		mc.applyMetadataSideEffects(event, MetadataResponseApplyOptions{InvalidateEntries: true, renamedTo: state.replayOptions[event].renamedTo})
	}
	return publishErr
}

func (mc *MetaCache) routeMetadataResponse(resp *filer_pb.SubscribeMetadataResponse) ([]*filer_pb.SubscribeMetadataResponse, map[util.FullPath][]*filer_pb.SubscribeMetadataResponse) {
	message := resp.GetEventNotification()
	if message == nil {
		return []*filer_pb.SubscribeMetadataResponse{resp}, nil
	}

	oldDir, hasOld := metadataOldParentDir(resp)
	newDir, hasNew := metadataNewParentDir(resp)
	oldBuilding := hasOld && mc.isBuildingDir(oldDir)
	newBuilding := hasNew && mc.isBuildingDir(newDir)
	if !oldBuilding && !newBuilding {
		return []*filer_pb.SubscribeMetadataResponse{resp}, nil
	}

	bufferedEvents := make(map[util.FullPath][]*filer_pb.SubscribeMetadataResponse)
	var immediateEvents []*filer_pb.SubscribeMetadataResponse

	if hasOld && hasNew && oldDir != newDir {
		deleteEvent := metadataDeleteFragment(resp)
		createEvent := metadataCreateFragment(resp)
		if oldBuilding {
			bufferedEvents[oldDir] = append(bufferedEvents[oldDir], deleteEvent)
		} else {
			immediateEvents = append(immediateEvents, deleteEvent)
		}
		if newBuilding {
			bufferedEvents[newDir] = append(bufferedEvents[newDir], createEvent)
		} else {
			immediateEvents = append(immediateEvents, createEvent)
		}
		return immediateEvents, bufferedEvents
	}

	targetDir := newDir
	if hasOld {
		targetDir = oldDir
	}
	if mc.isBuildingDir(targetDir) {
		bufferedEvents[targetDir] = append(bufferedEvents[targetDir], resp)
		return nil, bufferedEvents
	}
	return []*filer_pb.SubscribeMetadataResponse{resp}, nil
}

func (mc *MetaCache) isBuildingDir(dirPath util.FullPath) bool {
	_, found := mc.buildingDirs[dirPath]
	return found
}

func metadataOldParentDir(resp *filer_pb.SubscribeMetadataResponse) (util.FullPath, bool) {
	if resp.GetEventNotification() == nil || resp.EventNotification.OldEntry == nil {
		return "", false
	}
	return util.FullPath(resp.Directory), true
}

func metadataNewParentDir(resp *filer_pb.SubscribeMetadataResponse) (util.FullPath, bool) {
	if resp.GetEventNotification() == nil || resp.EventNotification.NewEntry == nil {
		return "", false
	}
	newDir := resp.Directory
	if resp.EventNotification.NewParentPath != "" {
		newDir = resp.EventNotification.NewParentPath
	}
	return util.FullPath(newDir), true
}

func metadataDeleteFragment(resp *filer_pb.SubscribeMetadataResponse) *filer_pb.SubscribeMetadataResponse {
	if resp.GetEventNotification() == nil || resp.EventNotification.OldEntry == nil {
		return nil
	}
	oldEntry := proto.Clone(resp.EventNotification.OldEntry).(*filer_pb.Entry)
	// A rename's own answer names only the entry that left; the moved one
	// keeps its attributes, so it says which file the half removes, as it
	// does for the whole event (see collectEntryInvalidations).
	if moved := resp.EventNotification.NewEntry; oldEntry.Attributes == nil && moved.GetAttributes() != nil {
		oldEntry.Attributes = proto.Clone(moved.Attributes).(*filer_pb.FuseAttributes)
		oldEntry.HardLinkId = moved.HardLinkId
	}
	return &filer_pb.SubscribeMetadataResponse{
		Directory: resp.Directory,
		EventNotification: &filer_pb.EventNotification{
			OldEntry:   oldEntry,
			Signatures: resp.EventNotification.Signatures,
		},
		TsNs:         resp.TsNs,
		MutationTsNs: resp.MutationTsNs,
	}
}

// splitRenameDestination returns where resp, a rename, moved its file when
// half is the delete half routeMetadataResponse split off it; empty for any
// other event.
func splitRenameDestination(resp, half *filer_pb.SubscribeMetadataResponse) util.FullPath {
	if half == resp || half.GetEventNotification().GetNewEntry() != nil {
		return ""
	}
	newDir, hasNew := metadataNewParentDir(resp)
	if !hasNew {
		return ""
	}
	return newDir.Child(resp.EventNotification.NewEntry.Name)
}

// replayOptionsOf returns what of options applies to part, resp itself or a
// half routeMetadataResponse split off it, when it is applied apart from
// resp's side effects: the check of the entry it vacates, and where a split
// delete half's rename went.
func replayOptionsOf(resp, part *filer_pb.SubscribeMetadataResponse, options MetadataResponseApplyOptions) MetadataResponseApplyOptions {
	var replayOptions MetadataResponseApplyOptions
	if part.GetEventNotification().GetOldEntry() != nil {
		replayOptions.OldEntryIs = options.OldEntryIs
	}
	replayOptions.renamedTo = cmp.Or(splitRenameDestination(resp, part), options.renamedTo)
	return replayOptions
}

func metadataCreateFragment(resp *filer_pb.SubscribeMetadataResponse) *filer_pb.SubscribeMetadataResponse {
	if resp.GetEventNotification() == nil || resp.EventNotification.NewEntry == nil {
		return nil
	}
	newDir := resp.Directory
	if resp.EventNotification.NewParentPath != "" {
		newDir = resp.EventNotification.NewParentPath
	}
	return &filer_pb.SubscribeMetadataResponse{
		Directory: newDir,
		EventNotification: &filer_pb.EventNotification{
			NewEntry:      proto.Clone(resp.EventNotification.NewEntry).(*filer_pb.Entry),
			NewParentPath: newDir,
			Signatures:    resp.EventNotification.Signatures,
		},
		TsNs:         resp.TsNs,
		MutationTsNs: resp.MutationTsNs,
	}
}

func metadataEventDedupKey(resp *filer_pb.SubscribeMetadataResponse) string {
	var oldName, newName, newParent string
	hasOld, hasNew := false, false
	if msg := resp.GetEventNotification(); msg != nil {
		if msg.OldEntry != nil {
			oldName = msg.OldEntry.Name
			hasOld = true
		}
		if msg.NewEntry != nil {
			newName = msg.NewEntry.Name
			hasNew = true
			newParent = msg.NewParentPath
		}
	}
	// Encode event shape (create/delete/update/rename) so structurally
	// different events with the same names are not collapsed.
	var shape byte
	switch {
	case hasOld && hasNew:
		if resp.Directory != newParent && newParent != "" {
			shape = 'R' // rename across directories
		} else {
			shape = 'U' // update in place
		}
	case hasOld:
		shape = 'D' // delete
	case hasNew:
		shape = 'C' // create
	}
	return fmt.Sprintf("%d|%c|%s|%s|%s|%s", resp.TsNs, shape, resp.Directory, oldName, newParent, newName)
}

func (mc *MetaCache) shouldSkipDuplicateEvent(resp *filer_pb.SubscribeMetadataResponse) bool {
	if resp == nil || resp.TsNs == 0 {
		return false
	}
	return !mc.dedupRing.Add(resp)
}

type dedupRingBuffer struct {
	keys [recentEventDedupWindow]string
	// removals holds what the event of the same slot removed, zero if nothing.
	// It is known for as long as the event would be skipped as a duplicate;
	// see restoreTombstonesLocked.
	removals []EntryInvalidation
	head     int
	size     int
	set      map[string]struct{}
}

func newDedupRingBuffer() dedupRingBuffer {
	return dedupRingBuffer{
		removals: make([]EntryInvalidation, recentEventDedupWindow),
		set:      make(map[string]struct{}, recentEventDedupWindow),
	}
}

func (r *dedupRingBuffer) Add(resp *filer_pb.SubscribeMetadataResponse) bool {
	key := metadataEventDedupKey(resp)
	if _, found := r.set[key]; found {
		return false // duplicate
	}
	if r.size == recentEventDedupWindow {
		evicted := r.keys[r.head]
		delete(r.set, evicted)
	} else {
		r.size++
	}
	r.keys[r.head], r.removals[r.head] = key, removalBy(resp)
	r.set[key] = struct{}{}
	r.head = (r.head + 1) % recentEventDedupWindow
	return true // new entry
}

func collectDirectoryNotifications(resp *filer_pb.SubscribeMetadataResponse) []util.FullPath {
	message := resp.GetEventNotification()
	if message == nil {
		return nil
	}

	// At most 3 dirs: old parent, new parent, new child (if directory).
	// Use a fixed slice with linear dedup to avoid map allocation.
	var dirs [3]util.FullPath
	n := 0
	addUnique := func(p util.FullPath) {
		for i := 0; i < n; i++ {
			if dirs[i] == p {
				return
			}
		}
		dirs[n] = p
		n++
	}

	if message.OldEntry != nil {
		oldPath := util.NewFullPath(resp.Directory, message.OldEntry.Name)
		parent, _ := oldPath.DirAndName()
		addUnique(util.FullPath(parent))
	}
	if message.NewEntry != nil {
		newDir := resp.Directory
		if message.NewParentPath != "" {
			newDir = message.NewParentPath
		}
		newPath := util.NewFullPath(newDir, message.NewEntry.Name)
		parent, _ := newPath.DirAndName()
		addUnique(util.FullPath(parent))
		if message.NewEntry.IsDirectory {
			addUnique(newPath)
		}
	}

	return dirs[:n]
}

func collectEntryInvalidations(resp *filer_pb.SubscribeMetadataResponse) []EntryInvalidation {
	message := resp.GetEventNotification()
	if message == nil {
		return nil
	}

	var invalidations []EntryInvalidation
	signatures := message.Signatures
	mutationTsNs := resp.MutationTsNs
	if mutationTsNs == 0 {
		mutationTsNs = resp.TsNs
	}
	if message.OldEntry != nil && message.NewEntry != nil {
		oldKey := util.NewFullPath(resp.Directory, message.OldEntry.Name)
		// Normalize NewParentPath: empty means same directory as resp.Directory
		newDir := resp.Directory
		if message.NewParentPath != "" {
			newDir = message.NewParentPath
		}
		if message.OldEntry.Name != message.NewEntry.Name || resp.Directory != newDir {
			newKey := util.NewFullPath(newDir, message.NewEntry.Name)
			// The file that left the old name is the one the rename moved;
			// an event that names only the old entry is identified by the
			// moved one, which keeps its attributes.
			left := message.OldEntry
			if left.GetAttributes() == nil {
				left = message.NewEntry
			}
			invalidations = append(invalidations, EntryInvalidation{Path: oldKey, TsNs: resp.TsNs, MutationTsNs: mutationTsNs, Signatures: signatures, RenamedTo: newKey, RenamedNs: message.NewEntry.CommitTsNs, WasDirectory: message.OldEntry.IsDirectory}.identifiedBy(left))
			invalidations = append(invalidations, EntryInvalidation{Path: newKey, Entry: message.NewEntry, TsNs: resp.TsNs, MutationTsNs: mutationTsNs, Signatures: signatures, RenamedFrom: oldKey}.identifiedBy(message.NewEntry))
		} else {
			invalidation := EntryInvalidation{Path: oldKey, Entry: message.NewEntry, Replaced: message.OldEntry, TsNs: resp.TsNs, MutationTsNs: mutationTsNs, Signatures: signatures}.identifiedBy(message.NewEntry)
			if !bytes.Equal(message.OldEntry.HardLinkId, message.NewEntry.HardLinkId) {
				invalidation.LiveHardLinkId = liveHardLinkId(message.OldEntry)
			}
			invalidations = append(invalidations, invalidation)
		}
		return invalidations
	}

	if filer_pb.IsCreate(resp) && message.NewEntry != nil {
		newDir := resp.Directory
		if message.NewParentPath != "" {
			newDir = message.NewParentPath
		}
		newKey := util.NewFullPath(newDir, message.NewEntry.Name)
		invalidations = append(invalidations, EntryInvalidation{Path: newKey, Entry: message.NewEntry, TsNs: resp.TsNs, MutationTsNs: mutationTsNs, Signatures: signatures}.identifiedBy(message.NewEntry))
	}

	if filer_pb.IsDelete(resp) && message.OldEntry != nil {
		oldKey := util.NewFullPath(resp.Directory, message.OldEntry.Name)
		invalidation := EntryInvalidation{Path: oldKey, TsNs: resp.TsNs, MutationTsNs: mutationTsNs, Deleted: true, Signatures: signatures, WasDirectory: message.OldEntry.IsDirectory}.identifiedBy(message.OldEntry)
		invalidation.LiveHardLinkId = liveHardLinkId(message.OldEntry)
		invalidations = append(invalidations, invalidation)
	}

	return invalidations
}

// liveHardLinkId is the link id of a removed entry whose file has other names.
func liveHardLinkId(removed *filer_pb.Entry) []byte {
	if removed.HardLinkCounter > 1 {
		return removed.HardLinkId
	}
	return nil
}

// removalBy returns the invalidation resp makes at the name it vacates, by a
// delete or a rename away; zero if it vacates none.
func removalBy(resp *filer_pb.SubscribeMetadataResponse) EntryInvalidation {
	for _, invalidation := range collectEntryInvalidations(resp) {
		if invalidation.Deleted || invalidation.RenamedTo != "" {
			return invalidation
		}
	}
	return EntryInvalidation{}
}

// SetSubscriptionEpoch sets the client epoch the metadata subscription starts
// at (default 1; each reconnect adds one). The filer refuses a second
// subscription of the same client id and epoch while it still knows the first,
// and replaces one of a lower epoch. A mount that took another over keeps its
// client id, so it starts above the epoch its predecessor reached.
func (mc *MetaCache) SetSubscriptionEpoch(epoch int64) {
	mc.subscriptionEpoch.Store(epoch)
}

// SubscribedTsNs is the log position a successor process resumes the
// metadata subscription from: the last event the subscription handled,
// applied or skipped as the mount's own, or, once the follow has ended, the
// position its stream would have resumed from, when that is later. 0 before
// the follow starts. The events are in the cache by then, but their entry
// invalidations may still be queued: see WaitForEntryInvalidationsWithin.
func (mc *MetaCache) SubscribedTsNs() int64 {
	return mc.subscribedTsNs.Load()
}

// NoteSubscribedTsNs records a log position the subscription has handled the
// subtree up to. It never moves the position back.
func (mc *MetaCache) NoteSubscribedTsNs(tsNs int64) {
	for {
		current := mc.subscribedTsNs.Load()
		if tsNs <= current || mc.subscribedTsNs.CompareAndSwap(current, tsNs) {
			return
		}
	}
}
