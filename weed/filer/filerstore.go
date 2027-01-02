package filer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
	"golang.org/x/sync/errgroup"
)

const CountEntryChunksForGzip = 50

var (
	ErrUnsupportedListDirectoryPrefixed      = errors.New("unsupported directory prefix listing")
	ErrUnsupportedSuperLargeDirectoryListing = errors.New("unsupported super large directory listing")
	ErrKvNotImplemented                      = errors.New("kv not implemented yet")
	ErrKvNotFound                            = errors.New("kv: not found")
	// ErrTransactionConflict marks a commit the store refused because another
	// writer changed a key the transaction read or wrote. No writes from the
	// refused transaction were committed; an unknown commit result must not
	// carry this sentinel. Running the transaction again reads the other write.
	ErrTransactionConflict = errors.New("transaction conflict")
	// ErrFollowsLog refuses a change to a copy that is not from its owner's log.
	ErrFollowsLog = errors.New("a copy is changed by its owner's log only")
)

type ListEachEntryFunc func(entry *Entry) (bool, error)

type FilerStore interface {
	// GetName gets the name to locate the configuration in filer.toml file
	GetName() string
	// Initialize initializes the file store
	Initialize(configuration util.Configuration, prefix string) error
	InsertEntry(context.Context, *Entry) error
	UpdateEntry(context.Context, *Entry) (err error)
	// err == filer_pb.ErrNotFound if not found
	FindEntry(context.Context, util.FullPath) (entry *Entry, err error)
	DeleteEntry(context.Context, util.FullPath) (err error)
	DeleteFolderChildren(context.Context, util.FullPath) (err error)
	ListDirectoryEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, eachEntryFunc ListEachEntryFunc) (lastFileName string, err error)
	ListDirectoryPrefixedEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc ListEachEntryFunc) (lastFileName string, err error)

	BeginTransaction(ctx context.Context) (context.Context, error)
	CommitTransaction(ctx context.Context) error
	RollbackTransaction(ctx context.Context) error

	KvPut(ctx context.Context, key []byte, value []byte) (err error)
	KvGet(ctx context.Context, key []byte) (value []byte, err error)
	// KvBatchGet returns the values of the keys the store holds, by key. A
	// key it does not hold is left out.
	KvBatchGet(ctx context.Context, keys [][]byte) (values map[string][]byte, err error)
	KvDelete(ctx context.Context, key []byte) (err error)

	Shutdown()
}

// KvGetEach reads the keys with kvGet, up to concurrency of them at a time,
// for a store without a batch read of its own. A key not found is left out.
func KvGetEach(ctx context.Context, kvGet func(context.Context, []byte) ([]byte, error), keys [][]byte, concurrency int) (map[string][]byte, error) {
	values := make(map[string][]byte, len(keys))
	if concurrency <= 1 {
		for _, key := range keys {
			value, err := kvGet(ctx, key)
			if errors.Is(err, ErrKvNotFound) {
				continue
			}
			if err != nil {
				return nil, err
			}
			values[string(key)] = value
		}
		return values, nil
	}
	var mu sync.Mutex
	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(concurrency)
	for _, key := range keys {
		g.Go(func() error {
			value, err := kvGet(gCtx, key)
			if errors.Is(err, ErrKvNotFound) {
				return nil
			}
			if err != nil {
				return err
			}
			mu.Lock()
			values[string(key)] = value
			mu.Unlock()
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return values, nil
}

// ErrUnsupportedEntryScan is returned by EntryScanner.ScanEntries, before
// any entry is visited, when the store cannot serve the scan.
var ErrUnsupportedEntryScan = errors.New("entry scan not supported by this filer store")

// UnorderedListingStore is implemented by a store whose directory listings do
// not come in file name order (Elasticsearch pages by a hash of the entry
// path), so a listing there cannot start at a name the store did not return.
type UnorderedListingStore interface {
	ListsUnordered() bool
}

// EntryScanner is an optional FilerStore capability: visit every entry at and
// below dirPath, in any order, from one consistent snapshot of the store.
//
// A directory walk sees each directory at a different time, so an entry
// renamed from a directory not yet listed into one already listed is never
// seen; volume.fsck then purges its chunks as orphans. A snapshot sees it
// exactly once. The context handed to fn carries the snapshot, so store reads
// made with it (hard-link records) see the same instant. A store may call fn
// from several goroutines at once; FilerStoreWrapper does not.
type EntryScanner interface {
	ScanEntries(ctx context.Context, dirPath util.FullPath, fn func(ctx context.Context, entry *Entry) error) error
}

// InOrderScanner is an EntryScanner that hands over each directory before what is
// in it, so that the entries can be created again in the order they come in.
type InOrderScanner interface {
	ScansInOrder() bool
}

type listedOnlyKey struct{}

// WithListedOnly has ScanEntries leave out an entry whose directory is not there, which a
// walk from directory to directory does not come to.
func WithListedOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, listedOnlyKey{}, true)
}

// ListedOnly is for a store that scans by key. One that walks the directories has no need to ask.
func ListedOnly(ctx context.Context) bool {
	return ctx.Value(listedOnlyKey{}) != nil
}

// ErrUnsupportedRecursiveListing is returned by RecursiveLister, before any
// entry is listed, when the store cannot list below dirPath in path order.
var ErrUnsupportedRecursiveListing = errors.New("recursive listing not supported by this filer store")

// ErrStoreCannotListRecursively is the ErrUnsupportedRecursiveListing of a
// filer whose store configuration can list no subtree recursively at all: the
// store lacks the capability (or its SQL dialect does), or path-specific stores
// split the namespace. It holds for the life of the filer process, unlike a
// decline for one subtree (a remote mount, a range spanning bucket tables).
var ErrStoreCannotListRecursively = fmt.Errorf("%w: not for any directory", ErrUnsupportedRecursiveListing)

// RecursiveLister is an optional FilerStore capability: list the entries below
// dirPath, directories included, in byte order of their full paths. Only
// paths after startPath that start with dirPath + "/" + prefix are listed;
// prefix may hold "/". lastPath is the last path the store read, and a
// listing continues after it.
type RecursiveLister interface {
	ListRecursivePrefixedEntries(ctx context.Context, dirPath, startPath util.FullPath, prefix string, limit int64, eachEntryFunc ListEachEntryFunc) (lastPath util.FullPath, err error)
}

type BucketAware interface {
	OnBucketCreation(bucket string)
	OnBucketDeletion(bucket string)
	CanDropWholeBucket() bool
}

// BucketForgetter is a BucketAware store that remembers for which buckets it has
// made a place. Another filer on the store may have dropped that one since.
type BucketForgetter interface {
	ForgetBucket(bucket string)
}

type Debuggable interface {
	Debug(writer io.Writer)
}

// IsolatingTransactionStore is implemented by a store whose transactions are
// real: the entry and KV writes made under the context BeginTransaction
// returns go through that transaction, stay invisible to other readers until
// CommitTransaction, and are undone by RollbackTransaction. A store says so
// itself, once that has been checked for it: the SQL stores and TiKV do. It
// cannot be told from the context a store hands back, which may carry a
// transaction that its writes do not use.
type IsolatingTransactionStore interface {
	IsolatesTransactions() bool
}

// ConflictRefusingStore protects a read-modify-write of one entry and its
// shared KV records. Entry and KV operations must use the context's transaction,
// keep its writes invisible until commit, and leave none behind on rollback.
// If another writer changes a key this transaction both reads and writes after
// its read version, CommitTransaction must refuse with ErrTransactionConflict.
// Read/write conflicts suffice; blind writes need not conflict with each other.
//
// TiKV and FoundationDB implement this capability. It does not promise that
// bulk operations such as DeleteFolderChildren stay inside the transaction.
// Other stores must opt in only after their entry and KV paths, isolation and
// conflict errors have been checked; having BeginTransaction alone is not enough.
type ConflictRefusingStore interface {
	RefusesConflictingCommits() bool
}

// PrefetchingStore is implemented by a store whose transactions keep what they have read,
// misses included: a lookup that comes later does not ask the store again.
type PrefetchingStore interface {
	// PrefetchEntries reads the entries at paths with one request, in the transaction
	// that ctx carries.
	PrefetchEntries(ctx context.Context, paths []util.FullPath) error
}

// ConflictAttempts bounds how often a transaction is run while the store refuses its
// commit for that of another filer.
const ConflictAttempts = 12

// WaitAfterConflict waits before run n+1 of a transaction. The other transaction is over,
// and most take a few milliseconds, so the first waits are short. They differ, so that two
// that have met do not meet again.
func WaitAfterConflict(n int) {
	most := time.Millisecond
	for ; n > 1 && most < 64*time.Millisecond; n-- {
		most *= 2
	}
	time.Sleep(most/4 + rand.N(most))
}

// ConflictRefusingOnRequestStore is implemented by a store whose transactions
// protect a read-modify-write as ConflictRefusingStore describes only when
// BeginTransaction is given a context from WithConflictsRefused. Such a
// transaction may refuse a conflicting write as it is made instead of at the
// commit, with ErrTransactionConflict either way, and then fails the rest of
// it, the commit too, with ErrTransactionConflict. Its other transactions keep
// the store's usual isolation. The PostgreSQL stores implement it.
type ConflictRefusingOnRequestStore interface {
	RefusesConflictsOnRequest() bool
}

type lockedReadKey struct{}

// WithLockedRead asks that an entry looked up under ctx stays as it is until the
// store transaction of ctx ends. A store that cannot lock what it reads (SELECT
// ... FOR UPDATE) looks it up as usual.
func WithLockedRead(ctx context.Context) context.Context {
	return context.WithValue(ctx, lockedReadKey{}, true)
}

// LockedRead reports whether ctx carries WithLockedRead.
func LockedRead(ctx context.Context) bool {
	return ctx.Value(lockedReadKey{}) != nil
}

type conflictsRefusedKey struct{}

// WithConflictsRefused asks that a transaction begun under ctx refuse a
// conflicting write, on a store that does so on request.
func WithConflictsRefused(ctx context.Context) context.Context {
	return context.WithValue(ctx, conflictsRefusedKey{}, true)
}

// ConflictsRefused reports whether ctx carries WithConflictsRefused.
func ConflictsRefused(ctx context.Context) bool {
	return ctx.Value(conflictsRefusedKey{}) != nil
}

// BucketLinkStore is implemented by a store that keeps a file's hard link
// record with the bucket, so that all names of the file have to be there. A
// KvGet of the link id without a path finds the record in any bucket.
type BucketLinkStore interface {
	KeepsLinksInBucket() bool
	// LinkBucket returns the bucket that has the record of a hard link, empty
	// for a record that is in none or not there.
	LinkBucket(ctx context.Context, hardLinkId HardLinkId) (bucket string, err error)
}

// BucketLogStore is implemented by a store that can keep a bucket as a copy of
// another filer's, by that filer's log of the changes.
type BucketLogStore interface {
	// FollowsBucketLog reports whether the bucket is such a copy, and refuses
	// other changes.
	FollowsBucketLog(bucket string) bool
	// BucketLogHas reports whether a change to the bucket at tsNs is in the log
	// of this filer or of the owner it follows, or was lost with a former owner.
	BucketLogHas(bucket string, tsNs int64) bool
}

type kvPathKey struct{}

// WithKvPath says which entry the key-value records used under ctx belong to,
// for a store that keeps a bucket's records with the bucket.
func WithKvPath(ctx context.Context, path util.FullPath) context.Context {
	return context.WithValue(ctx, kvPathKey{}, path)
}

// KvPath returns the path given to WithKvPath, or "".
func KvPath(ctx context.Context) util.FullPath {
	path, _ := ctx.Value(kvPathKey{}).(util.FullPath)
	return path
}

// ExpiredLeftoverStore is implemented by a store whose rows expire on their
// own and can leave part of an entry behind, as the redis stores leave its
// name in the parent directory's list.
type ExpiredLeftoverStore interface {
	// RemoveExpiredLeftover removes what is left of the entry at fullpath
	// once its row is gone, and reports whether there was anything.
	RemoveExpiredLeftover(ctx context.Context, fullpath util.FullPath) (removed bool, err error)
}

// ComparingDeleteStore is implemented by a store without transactions that can
// delete an entry only if it still is what was looked at. The Redis stores do.
type ComparingDeleteStore interface {
	// DeleteEntryIf deletes the entry at fullpath if condition accepts it, unless
	// it is written again before it goes, and reports whether the store then has
	// nothing at fullpath.
	DeleteEntryIf(ctx context.Context, fullpath util.FullPath, condition func(entry *Entry) bool) (gone bool, err error)
}

type updateOnlyKey struct{}

// WithUpdateOnly has the update of an entry that another filer on the store has
// renamed or deleted since it was read fail with ErrNotFound, if the store can
// tell, and not store the entry again.
func WithUpdateOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, updateOnlyKey{}, true)
}

// IsUpdateOnly reports whether ctx is from WithUpdateOnly.
func IsUpdateOnly(ctx context.Context) bool {
	return ctx.Value(updateOnlyKey{}) == true
}

// OverwritingStore is implemented by a store without transactions whose
// InsertEntry over an existing entry replaces it at once and whole: the stored
// entry, its expiry, and its listing in the directory. A rename can then write
// a file over its target instead of deleting the target first. A store says so
// itself, once its insert has been checked: an upsert may leave part of the
// old row in place. The Redis stores do.
type OverwritingStore interface {
	OverwritesAtOnce() bool
}
