package filer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/viant/ptrie"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var (
	_ = VirtualFilerStore(&FilerStoreWrapper{})
	_ = Debuggable(&FilerStoreWrapper{})
	_ = EntryScanner(&FilerStoreWrapper{})
	_ = InOrderScanner(&FilerStoreWrapper{})
	_ = RecursiveLister(&FilerStoreWrapper{})
)

type VirtualFilerStore interface {
	FilerStore
	DeleteHardLink(ctx context.Context, p util.FullPath, hardLinkId HardLinkId) error
	DeleteOneEntry(ctx context.Context, entry *Entry) error
	InsertEntryKnownAbsent(ctx context.Context, entry *Entry) error
	InsertEntryReplaces(ctx context.Context, entry *Entry, existing *Entry) error
	UpdateEntryReplaces(ctx context.Context, entry *Entry, existing *Entry) error
	AddPathSpecificStore(path string, storeId string, store FilerStore)
	OnBucketCreation(bucket string)
	OnBucketDeletion(bucket string)
	DropBucket(bucket string)
	CanDropWholeBucket() bool
	DropInodeRows(ctx context.Context, entries []*Entry)
	SameActualStore(a, b util.FullPath) bool
}

type FilerStoreWrapper struct {
	defaultStore         FilerStore
	pathToStore          ptrie.Trie[string]
	storeIdToStore       map[string]FilerStore
	hasPathSpecificStore bool // fast check to skip MatchPrefix when no path-specific stores

	// countsLinks is set on a filer's own store (Filer.SetStore): it holds
	// every name of a hard-linked file, so it counts them itself and lets
	// no write leave the file's link count below that (linkNames), and it
	// gives an entry without a ctime its mtime. A wrapper around a copy of
	// some entries, such as a mount's metadata cache, stores the count and
	// the ctime it is given.
	countsLinks bool
	linkLocks   *util.LockTable[string] // by link id
	linkLock    LinkLock

	contendedLinks contendedLinks
}

func NewFilerStoreWrapper(store FilerStore) *FilerStoreWrapper {
	if innerStore, ok := store.(*FilerStoreWrapper); ok {
		return innerStore
	}
	return &FilerStoreWrapper{
		defaultStore:   store,
		pathToStore:    ptrie.New[string](),
		storeIdToStore: make(map[string]FilerStore),
		linkLocks:      util.NewLockTable[string](),
	}
}

func (fsw *FilerStoreWrapper) CanDropWholeBucket() bool {
	if ba, ok := fsw.defaultStore.(BucketAware); ok {
		return ba.CanDropWholeBucket()
	}
	return false
}

func (fsw *FilerStoreWrapper) OnBucketCreation(bucket string) {
	for _, store := range fsw.storeIdToStore {
		if ba, ok := store.(BucketAware); ok {
			ba.OnBucketCreation(bucket)
		}
	}
	if ba, ok := fsw.defaultStore.(BucketAware); ok {
		ba.OnBucketCreation(bucket)
	}
}

// OnBucketDeletion is for the event of a delete, which can come late: a bucket
// made again under the name keeps what it has.
func (fsw *FilerStoreWrapper) OnBucketDeletion(bucket string) {
	if store, ok := fsw.defaultStore.(BucketForgetter); ok {
		store.ForgetBucket(bucket)
	}
}

// DropBucket drops what the store keeps apart for a bucket, whichever one has the
// name now. The caller holds the entry lock of the bucket.
func (fsw *FilerStoreWrapper) DropBucket(bucket string) {
	for _, store := range fsw.storeIdToStore {
		if ba, ok := store.(BucketAware); ok {
			ba.OnBucketDeletion(bucket)
		}
	}
	if ba, ok := fsw.defaultStore.(BucketAware); ok {
		ba.OnBucketDeletion(bucket)
	}
}

func (fsw *FilerStoreWrapper) AddPathSpecificStore(path string, storeId string, store FilerStore) {
	fsw.storeIdToStore[storeId] = NewFilerStorePathTranslator(path, store)
	err := fsw.pathToStore.Put([]byte(path), storeId)
	if err != nil {
		glog.Fatalf("put path specific store: %v", err)
	}
	fsw.hasPathSpecificStore = true
}

func (fsw *FilerStoreWrapper) getActualStore(path util.FullPath) (store FilerStore) {
	store = fsw.defaultStore
	// Fast path: skip MatchPrefix if no path-specific stores are configured (common case)
	if !fsw.hasPathSpecificStore {
		return
	}
	if path == "/" || path == "//" {
		return
	}
	var storeId string
	fsw.pathToStore.MatchPrefix([]byte(path), func(key []byte, value string) bool {
		storeId = value
		return false
	})
	if storeId != "" {
		store = fsw.storeIdToStore[storeId]
	}
	return
}

// listsInNameOrder reports whether a listing of dirPath can start at a file
// name the store did not hand out itself.
func (fsw *FilerStoreWrapper) listsInNameOrder(dirPath util.FullPath) bool {
	store := fsw.getActualStore(dirPath + "/")
	if t, ok := store.(*FilerStorePathTranslator); ok {
		store = t.actualStore
	}
	u, ok := store.(UnorderedListingStore)
	return !ok || !u.ListsUnordered()
}

// defaultStoreHoldsTree reports whether the default store holds path and
// every path under it: no path-specific store serves path or a subtree of it.
func (fsw *FilerStoreWrapper) defaultStoreHoldsTree(path util.FullPath) bool {
	if !fsw.hasPathSpecificStore {
		return true
	}
	if fsw.getActualStore(path) != fsw.defaultStore {
		return false
	}
	under := strings.TrimSuffix(string(path), "/") + "/"
	holds := true
	fsw.pathToStore.Walk(func(prefix []byte, _ string) bool {
		if strings.HasPrefix(string(prefix), under) {
			holds = false
		}
		return true
	})
	return holds
}

// SameActualStore reports whether two paths resolve to the same underlying
// store. When path-specific stores are configured, different subtrees may
// be served by different backends.
func (fsw *FilerStoreWrapper) SameActualStore(a, b util.FullPath) bool {
	return fsw.getActualStore(a) == fsw.getActualStore(b)
}

func (fsw *FilerStoreWrapper) getDefaultStore() (store FilerStore) {
	return fsw.defaultStore
}

func (fsw *FilerStoreWrapper) GetName() string {
	return fsw.getDefaultStore().GetName()
}

func (fsw *FilerStoreWrapper) Initialize(configuration util.Configuration, prefix string) error {
	return fsw.getDefaultStore().Initialize(configuration, prefix)
}

func (fsw *FilerStoreWrapper) InsertEntry(ctx context.Context, entry *Entry) error {
	return fsw.insertEntry(ctx, entry, nil, false)
}

// InsertEntryReplaces stores entry at a path the caller has read and found
// holding existing. The write works out from that read what hard link the name
// leaves behind, instead of reading the path a second time to learn it. Where
// existing is nil the caller did not read the path, so this reads it like
// InsertEntry; a caller that found it empty says so with InsertEntryKnownAbsent.
func (fsw *FilerStoreWrapper) InsertEntryReplaces(ctx context.Context, entry *Entry, existing *Entry) error {
	return fsw.insertEntry(ctx, entry, existing, existing != nil)
}

func (fsw *FilerStoreWrapper) insertEntry(ctx context.Context, entry *Entry, existing *Entry, existingKnown bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, existing, existingKnown, release, err := fsw.holdReplacedLink(ctx, entry, existing, existingKnown)
	if err != nil {
		return err
	}
	defer release()
	ctx = context.WithoutCancel(ctx)
	actualStore := fsw.getActualStore(entry.FullPath)
	defer insertRequests.begin(actualStore).end()

	filer_pb.BeforeEntrySerialization(entry.GetChunks())
	normalizeEntryMimeForStore(entry)
	fsw.giveCtime(entry)
	dropEventMarks(entry)

	if len(entry.HardLinkId) > 0 {
		glog.V(4).InfofCtx(ctx, "InsertEntry %s has HardLinkId %x counter=%d",
			entry.FullPath, entry.HardLinkId, entry.HardLinkCounter)
	}

	return fsw.writeWithHardLink(ctx, entry, existing, existingKnown, actualStore.InsertEntry)
}

// InsertEntryKnownAbsent skips the pre-insert FindEntry path when the caller has
// already established that the target path does not exist. It skips it for an
// entry with a hard link too, where InsertEntryReplaces reads the path again: a
// name the store does not hold joins its file's names, and no name there leaves
// a link to drop.
func (fsw *FilerStoreWrapper) InsertEntryKnownAbsent(ctx context.Context, entry *Entry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := CheckFirstLinksHeld(ctx); err != nil {
		return err
	}
	ctx = context.WithoutCancel(ctx)
	actualStore := fsw.getActualStore(entry.FullPath)
	defer insertRequests.begin(actualStore).end()

	filer_pb.BeforeEntrySerialization(entry.GetChunks())
	normalizeEntryMimeForStore(entry)
	fsw.giveCtime(entry)
	dropEventMarks(entry)

	if len(entry.HardLinkId) > 0 && !entry.IsDirectory() {
		glog.V(4).InfofCtx(ctx, "InsertEntryKnownAbsent %s has HardLinkId %x counter=%d",
			entry.FullPath, entry.HardLinkId, entry.HardLinkCounter)
		var names *linkNames
		storeName := func(ctx context.Context) error { return actualStore.InsertEntry(ctx, entry) }
		var store func(context.Context) error
		if actualStore != fsw.defaultStore {
			store = func(ctx context.Context) error {
				return fsw.storeCountedName(ctx, entry, names, false, storeName)
			}
		}
		return fsw.changeLinkRecord(ctx, entry, func(ctx context.Context) error {
			var err error
			if names, err = fsw.saveHardLink(ctx, entry, true); err != nil {
				return fmt.Errorf("setHardLink %x: %w", entry.HardLinkId, err)
			}
			if err = fsw.putInodeRow(ctx, entry, nil); err != nil {
				return err
			}
			if err = fsw.recordLinkNames(ctx, names); err != nil || store != nil {
				return err // outside the record's transaction: stored after it
			}
			return fsw.storeCountedName(ctx, entry, names, true, storeName)
		}, store)
	}

	if err := fsw.putInodeRow(ctx, entry, nil); err != nil {
		return err
	}
	return actualStore.InsertEntry(ctx, entry)
}

func (fsw *FilerStoreWrapper) UpdateEntry(ctx context.Context, entry *Entry) error {
	return fsw.updateEntry(ctx, entry, nil, false)
}

// UpdateEntryReplaces updates entry at a path the caller has read and found
// holding existing, saving the read that would otherwise learn from the store
// what hard link the name had before. As in InsertEntryReplaces, a nil existing
// leaves the write to read the path itself.
func (fsw *FilerStoreWrapper) UpdateEntryReplaces(ctx context.Context, entry *Entry, existing *Entry) error {
	return fsw.updateEntry(ctx, entry, existing, existing != nil)
}

func (fsw *FilerStoreWrapper) updateEntry(ctx context.Context, entry *Entry, existing *Entry, existingKnown bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, existing, existingKnown, release, err := fsw.holdReplacedLink(ctx, entry, existing, existingKnown)
	if err != nil {
		return err
	}
	defer release()
	ctx = context.WithoutCancel(ctx)
	actualStore := fsw.getActualStore(entry.FullPath)
	defer updateRequests.begin(actualStore).end()

	filer_pb.BeforeEntrySerialization(entry.GetChunks())
	normalizeEntryMimeForStore(entry)
	fsw.giveCtime(entry)
	dropEventMarks(entry)

	if len(entry.HardLinkId) > 0 {
		glog.V(4).InfofCtx(ctx, "UpdateEntry %s has HardLinkId %x counter=%d",
			entry.FullPath, entry.HardLinkId, entry.HardLinkCounter)
	}

	return fsw.writeWithHardLink(ctx, entry, existing, existingKnown, actualStore.UpdateEntry)
}

// giveCtime leaves a mount's copy of an entry as the filer sent it: the mount
// sends it back as the one its change is made from.
func (fsw *FilerStoreWrapper) giveCtime(entry *Entry) {
	if fsw.countsLinks {
		entry.Ctime = entry.CtimeOrMtime()
	}
}

func normalizeEntryMimeForStore(entry *Entry) {
	if entry == nil {
		return
	}
	if !entry.IsDirectory() && entry.Mime == "application/octet-stream" {
		entry.Mime = ""
	}
}

func (fsw *FilerStoreWrapper) FindEntry(ctx context.Context, fp util.FullPath) (entry *Entry, err error) {
	ctx = context.WithoutCancel(ctx)
	actualStore := fsw.getActualStore(fp)
	defer findRequests.begin(actualStore).end()

	entry, err = actualStore.FindEntry(ctx, fp)
	// glog.V(4).Infof("FindEntry %s: %v", fp, err)
	if err != nil {
		if fsw.CanDropWholeBucket() && strings.Contains(err.Error(), "Table") && strings.Contains(err.Error(), "doesn't exist") {
			err = filer_pb.ErrNotFound
		}
		return nil, err
	}

	// The delete of a renamed file's old name takes nothing off the record, so
	// the row will do. The new name is stored by then: refused, the delete would
	// leave both, and the file counts them as one.
	if linkErr := fsw.maybeReadHardLink(ctx, entry); errors.Is(linkErr, errHardLinkUnread) && ctx.Value("OP") != "MV" {
		return nil, linkErr
	}

	filer_pb.AfterEntryDeserialization(entry.GetChunks())
	return
}

func (fsw *FilerStoreWrapper) DeleteEntry(ctx context.Context, fp util.FullPath) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	actualStore := fsw.getActualStore(fp)
	defer deleteRequests.begin(actualStore).end()

	existingEntry, findErr := fsw.FindEntry(context.WithoutCancel(ctx), fp)
	if findErr != nil && !errors.Is(findErr, filer_pb.ErrNotFound) {
		return findErr
	}
	ctx, existingEntry, release, err := fsw.holdLinkOfName(ctx, fp, existingEntry)
	if err != nil {
		return err
	}
	defer release()
	ctx = context.WithoutCancel(ctx)
	if existingEntry == nil {
		return nil
	}
	// a rename takes the name, link and all, elsewhere
	dropsLink := len(existingEntry.HardLinkId) > 0 && ctx.Value("OP") != "MV"
	if dropsLink {
		if dropsLink, err = fsw.countsNameAt(ctx, fp); err != nil {
			return err
		}
	}
	if err := actualStore.DeleteEntry(ctx, fp); err != nil {
		return err
	}
	if len(existingEntry.HardLinkId) == 0 {
		fsw.dropInodeRow(ctx, existingEntry)
	}
	if dropsLink {
		fsw.dropLink(ctx, fp, existingEntry.HardLinkId)
	}
	return nil
}

func (fsw *FilerStoreWrapper) DeleteOneEntry(ctx context.Context, existingEntry *Entry) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	p := existingEntry.FullPath
	actualStore := fsw.getActualStore(p)
	defer deleteRequests.begin(actualStore).end()

	ctx, existingEntry, release, err := fsw.holdLinkOfName(ctx, p, existingEntry)
	if err != nil {
		return err
	}
	defer release()
	ctx = context.WithoutCancel(ctx)
	if existingEntry == nil {
		return nil
	}
	// a rename takes the name, link and all, elsewhere
	dropsLink := len(existingEntry.HardLinkId) > 0 && ctx.Value("OP") != "MV"
	if dropsLink {
		if dropsLink, err = fsw.countsNameAt(ctx, p); err != nil {
			return err
		}
	}
	if err := actualStore.DeleteEntry(ctx, p); err != nil {
		return err
	}
	if len(existingEntry.HardLinkId) == 0 {
		fsw.dropInodeRow(ctx, existingEntry)
	}
	if dropsLink {
		fsw.dropLink(ctx, p, existingEntry.HardLinkId)
	}
	return nil
}

func (fsw *FilerStoreWrapper) DeleteFolderChildren(ctx context.Context, fp util.FullPath) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx = context.WithoutCancel(ctx)
	actualStore := fsw.getActualStore(fp + "/")
	defer deleteFolderChildrenRequests.begin(actualStore).end()

	if actualStore == fsw.defaultStore {
		fsw.dropInodePointers(ctx, fp)
	}
	return actualStore.DeleteFolderChildren(ctx, fp)
}

// listNamesKey marks a listing whose caller reads only the names, so the hard
// link records of its entries are not read.
type listNamesKey struct{}

func (fsw *FilerStoreWrapper) ListDirectoryEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, eachEntryFunc ListEachEntryFunc) (lastFileName string, err error) {
	ctx = context.WithoutCancel(ctx)
	actualStore := fsw.getActualStore(dirPath + "/")
	defer listRequests.begin(actualStore).end()
	if ctx.Value(listNamesKey{}) != nil {
		return actualStore.ListDirectoryEntries(ctx, dirPath, startFileName, includeStartFile, limit, eachEntryFunc)
	}

	listing := fsw.newHardLinkListing(ctx, eachEntryFunc)
	defer func() {
		lastFileName, err = listing.finish(lastFileName, err)
	}()
	// glog.V(4).Infof("ListDirectoryEntries %s from %s limit %d", dirPath, startFileName, limit)
	adjustedEntryFunc := func(entry *Entry) (bool, error) {
		return listing.add(entry)
	}
	return actualStore.ListDirectoryEntries(ctx, dirPath, startFileName, includeStartFile, limit, adjustedEntryFunc)
}

func (fsw *FilerStoreWrapper) ListDirectoryPrefixedEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc ListEachEntryFunc) (lastFileName string, err error) {
	ctx = context.WithoutCancel(ctx)
	actualStore := fsw.getActualStore(dirPath + "/")
	defer prefixListRequests.begin(actualStore).end()
	if limit > math.MaxInt32-1 {
		limit = math.MaxInt32 - 1
	}
	listing := fsw.newHardLinkListing(ctx, eachEntryFunc)
	defer func() {
		lastFileName, err = listing.finish(lastFileName, err)
	}()
	// glog.V(4).Infof("ListDirectoryPrefixedEntries %s from %s prefix %s limit %d", dirPath, startFileName, prefix, limit)
	adjustedEntryFunc := func(entry *Entry) (bool, error) {
		return listing.add(entry)
	}
	lastFileName, err = actualStore.ListDirectoryPrefixedEntries(ctx, dirPath, startFileName, includeStartFile, limit, prefix, adjustedEntryFunc)
	if err == ErrUnsupportedListDirectoryPrefixed {
		lastFileName, err = fsw.prefixFilterEntries(ctx, dirPath, startFileName, includeStartFile, limit, prefix, adjustedEntryFunc)
	}
	return lastFileName, err
}

// ScanEntries delegates to the default store. With path-specific stores
// configured, entries below dirPath could live in several stores and one
// snapshot per store is not one snapshot, so the scan is declined. Hard links
// are resolved inside the snapshot; a store error fails the scan (the per-path
// copy can be stale), a missing record falls back to it as listings do.
func (fsw *FilerStoreWrapper) ScanEntries(ctx context.Context, dirPath util.FullPath, fn func(ctx context.Context, entry *Entry) error) error {
	if fsw.hasPathSpecificStore {
		return ErrUnsupportedEntryScan
	}
	scanner, ok := fsw.defaultStore.(EntryScanner)
	if !ok {
		return ErrUnsupportedEntryScan
	}
	defer scanRequests.begin(fsw.defaultStore).end()
	var oneAtATime sync.Mutex
	return scanner.ScanEntries(ctx, dirPath, func(scanCtx context.Context, entry *Entry) error {
		if err := fsw.maybeReadHardLink(scanCtx, entry); err != nil && !errors.Is(err, ErrKvNotFound) {
			return fmt.Errorf("resolve hard link of %s: %w", entry.FullPath, err)
		}
		filer_pb.AfterEntryDeserialization(entry.GetChunks())
		oneAtATime.Lock()
		defer oneAtATime.Unlock()
		return fn(scanCtx, entry)
	})
}

// ScansInOrder says what the default store does.
func (fsw *FilerStoreWrapper) ScansInOrder() bool {
	scanner, ok := fsw.defaultStore.(InOrderScanner)
	return ok && scanner.ScansInOrder()
}

// ListRecursivePrefixedEntries delegates to the default store, and is declined
// when path-specific stores could hold part of the subtree.
func (fsw *FilerStoreWrapper) ListRecursivePrefixedEntries(ctx context.Context, dirPath, startPath util.FullPath, prefix string, limit int64, eachEntryFunc ListEachEntryFunc) (lastPath util.FullPath, err error) {
	if fsw.hasPathSpecificStore {
		return "", ErrStoreCannotListRecursively
	}
	lister, ok := fsw.defaultStore.(RecursiveLister)
	if !ok {
		return "", ErrStoreCannotListRecursively
	}
	ctx = context.WithoutCancel(ctx)
	defer recursiveListRequests.begin(fsw.defaultStore).end()
	listing := fsw.newHardLinkListing(ctx, eachEntryFunc)
	listing.byPath = true
	defer func() {
		var last string
		last, err = listing.finish(string(lastPath), err)
		lastPath = util.FullPath(last)
	}()
	return lister.ListRecursivePrefixedEntries(ctx, dirPath, startPath, prefix, limit, listing.add)
}

func (fsw *FilerStoreWrapper) prefixFilterEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc ListEachEntryFunc) (lastFileName string, err error) {
	actualStore := fsw.getActualStore(dirPath + "/")

	if prefix == "" {
		return actualStore.ListDirectoryEntries(ctx, dirPath, startFileName, includeStartFile, limit, eachEntryFunc)
	}

	orderedByName := fsw.listsInNameOrder(dirPath)
	// An unordered store may have to be read to its end, so read it in full pages.
	scanLimit := limit
	if !orderedByName {
		scanLimit = max(limit, PaginationSize)
	}
	// lastFileName must stay at the last name delivered to eachEntryFunc; the
	// raw scan cursor runs ahead over non-matching names and cannot be returned.
	count := int64(0)
	scanName, scanInclusive := startFileName, includeStartFile
	for count < limit {
		var page []*Entry
		if scanName, err = actualStore.ListDirectoryEntries(ctx, dirPath, scanName, scanInclusive, scanLimit, func(entry *Entry) (bool, error) {
			page = append(page, entry)
			return true, nil
		}); err != nil {
			return
		}
		scanInclusive = false
		if len(page) == 0 {
			return
		}
		for _, entry := range page {
			if !strings.HasPrefix(entry.Name(), prefix) {
				continue
			}
			count++
			res, resErr := eachEntryFunc(entry)
			if resErr != nil {
				err = fmt.Errorf("failed to process eachEntryFunc for entry %q: %w", entry.Name(), resErr)
				return
			}
			lastFileName = entry.Name()
			if !res || count >= limit {
				return
			}
		}
		// A store that pages by path hash can still have matches on later pages.
		if orderedByName && scanName >= prefix && !strings.HasPrefix(scanName, prefix) {
			return
		}
	}
	return
}

// transactionCovers reports whether a transaction of the default store covers
// the writes to the entries at paths: the store's transactions are real
// (IsolatingTransactionStore) and it holds those entries. The writes of a
// path-specific store bypass the default store's transaction. An entry in the
// default store has its parents there too.
func (fsw *FilerStoreWrapper) transactionCovers(paths ...util.FullPath) bool {
	isolating, ok := fsw.defaultStore.(IsolatingTransactionStore)
	if !ok || !isolating.IsolatesTransactions() {
		return false
	}
	for _, p := range paths {
		if fsw.getActualStore(p) != fsw.defaultStore {
			return false
		}
	}
	return true
}

// refusesConflictingCommits reports whether a transaction of the default store
// begun under ctx that read and wrote the entry at path is refused when another
// writer committed that entry meanwhile: the store holds the entry, and its
// commits are (ConflictRefusingStore) or are on request and ctx asks for it
// (ConflictRefusingOnRequestStore).
func (fsw *FilerStoreWrapper) refusesConflictingCommits(ctx context.Context, path util.FullPath) bool {
	if fsw.getActualStore(path) != fsw.defaultStore {
		return false
	}
	if refusing, ok := fsw.defaultStore.(ConflictRefusingStore); ok && refusing.RefusesConflictingCommits() {
		return true
	}
	onRequest, ok := fsw.defaultStore.(ConflictRefusingOnRequestStore)
	return ok && ConflictsRefused(ctx) && onRequest.RefusesConflictsOnRequest()
}

// overwritesAtOnce reports whether an entry inserted at path replaces what is
// stored there at once and whole: the default store says that its inserts do
// (OverwritingStore), and it holds the entry.
func (fsw *FilerStoreWrapper) overwritesAtOnce(path util.FullPath) bool {
	overwriting, ok := fsw.defaultStore.(OverwritingStore)
	return ok && overwriting.OverwritesAtOnce() && fsw.getActualStore(path) == fsw.defaultStore
}

// expiredLeftoverStore returns the default store when a row of it that expires
// on its own can leave part of an entry behind (ExpiredLeftoverStore) and it
// holds the entry at path, and nil otherwise.
func (fsw *FilerStoreWrapper) expiredLeftoverStore(path util.FullPath) ExpiredLeftoverStore {
	leaving, ok := fsw.defaultStore.(ExpiredLeftoverStore)
	if !ok || fsw.getActualStore(path) != fsw.defaultStore {
		return nil
	}
	return leaving
}

// comparingDeleteStore returns the default store if it can delete an entry only
// while that is unchanged (ComparingDeleteStore) and it holds the entry at path,
// and nil otherwise.
func (fsw *FilerStoreWrapper) comparingDeleteStore(path util.FullPath) ComparingDeleteStore {
	comparing, ok := fsw.defaultStore.(ComparingDeleteStore)
	if !ok || fsw.getActualStore(path) != fsw.defaultStore {
		return nil
	}
	return comparing
}

func (fsw *FilerStoreWrapper) BeginTransaction(ctx context.Context) (context.Context, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	before := context.WithValue(context.WithoutCancel(ctx), transactionBegunKey{}, (*begunTransaction)(nil))
	txCtx, err := fsw.getDefaultStore().BeginTransaction(before)
	if err != nil || txCtx == before {
		// a store without transactions returns the context as it is
		return txCtx, err
	}
	return context.WithValue(txCtx, transactionBegunKey{}, &begunTransaction{before: before, begun: txCtx}), nil
}

// transactionBegunKey holds in the context of BeginTransaction the
// *begunTransaction of the default store, nil where it began none.
type transactionBegunKey struct{}

// begunTransaction has the contexts from before and after the default store
// began its transaction.
type begunTransaction struct {
	before, begun context.Context
}

// outsideTransaction is a context without what the default store keeps its
// transaction under. A path-specific store of the same kind would take that
// transaction for its own.
type outsideTransaction struct {
	context.Context
	transaction *begunTransaction
}

func (c outsideTransaction) Value(key any) any {
	if c.transaction.begun.Value(key) != nil && c.transaction.before.Value(key) == nil {
		return nil
	}
	return c.Context.Value(key)
}

// outsideDefaultTransaction returns ctx for a call to a path-specific store,
// which the default store's transaction does not cover.
func outsideDefaultTransaction(ctx context.Context) context.Context {
	if transaction, _ := ctx.Value(transactionBegunKey{}).(*begunTransaction); transaction != nil {
		return outsideTransaction{Context: ctx, transaction: transaction}
	}
	return ctx
}

func (fsw *FilerStoreWrapper) CommitTransaction(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx = context.WithoutCancel(ctx)
	return fsw.getDefaultStore().CommitTransaction(ctx)
}

func (fsw *FilerStoreWrapper) RollbackTransaction(ctx context.Context) error {
	ctx = context.WithoutCancel(ctx)
	return fsw.getDefaultStore().RollbackTransaction(ctx)
}

func (fsw *FilerStoreWrapper) Shutdown() {
	fsw.getDefaultStore().Shutdown()
}

func (fsw *FilerStoreWrapper) KvPut(ctx context.Context, key []byte, value []byte) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx = context.WithoutCancel(ctx)
	store := fsw.getDefaultStore()
	defer kvPutRequests.begin(store).end()
	return store.KvPut(ctx, key, value)
}
func (fsw *FilerStoreWrapper) KvGet(ctx context.Context, key []byte) (value []byte, err error) {
	ctx = context.WithoutCancel(ctx)
	store := fsw.getDefaultStore()
	defer kvGetRequests.begin(store).end()
	return store.KvGet(ctx, key)
}
func (fsw *FilerStoreWrapper) KvBatchGet(ctx context.Context, keys [][]byte) (values map[string][]byte, err error) {
	ctx = context.WithoutCancel(ctx)
	store := fsw.getDefaultStore()
	defer kvBatchGetRequests.begin(store).end()
	return store.KvBatchGet(ctx, keys)
}
func (fsw *FilerStoreWrapper) KvDelete(ctx context.Context, key []byte) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx = context.WithoutCancel(ctx)
	store := fsw.getDefaultStore()
	defer kvDeleteRequests.begin(store).end()
	return store.KvDelete(ctx, key)
}

func (fsw *FilerStoreWrapper) Debug(writer io.Writer) {
	if debuggable, ok := fsw.getDefaultStore().(Debuggable); ok {
		debuggable.Debug(writer)
	}
}
