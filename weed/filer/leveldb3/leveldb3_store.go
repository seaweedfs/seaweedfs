package leveldb

import (
	"bytes"
	"context"
	"crypto/md5"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/filter"
	"github.com/syndtr/goleveldb/leveldb/opt"
	leveldb_util "github.com/syndtr/goleveldb/leveldb/util"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb_handle"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	weed_util "github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	DEFAULT = "_main"

	unusedBucketInterval = 5 * time.Minute
	maxUnusedBuckets     = 100 // left open, as opening one takes some 15 ms
)

func init() {
	filer.Stores = append(filer.Stores, &LevelDB3Store{})
}

type LevelDB3Store struct {
	leveldb_handle.Transactions
	dir     string
	dbs     map[string]*leveldb_handle.DB
	dbsLock sync.RWMutex

	stopClosing chan struct{} // ends closeUnusedBuckets

	bucketLogs  map[string]uint64 // see SetBucketLogs, guarded by dbsLock
	onRecord    atomic.Pointer[func(bucket string, position uint64)]
	hasLease    atomic.Pointer[func() bool]
	logClock    atomic.Pointer[func() time.Time]
	hasOldLinks func() bool

	ReadOnly bool

	// with another buckets_folder, files may be renamed between what are buckets here
	linksInDefaultDB bool

	blockCacheSizeMB      int
	writeBufferSizeMB     int
	blockSizeKB           int
	compactionTableSizeMB int
}

func (store *LevelDB3Store) GetName() string {
	return "leveldb3"
}

func (store *LevelDB3Store) Initialize(configuration weed_util.Configuration, prefix string) (err error) {
	dir := configuration.GetString(prefix + "dir")
	store.blockCacheSizeMB = configuration.GetInt(prefix + "block_cache_size_mb")
	store.writeBufferSizeMB = configuration.GetInt(prefix + "write_buffer_size_mb")
	store.blockSizeKB = configuration.GetInt(prefix + "block_size_kb")
	store.compactionTableSizeMB = configuration.GetInt(prefix + "compaction_table_size_mb")
	if err := store.validateSizeOptions(); err != nil {
		return err
	}
	bucketsFolder := configuration.GetString("filer.options.buckets_folder")
	store.linksInDefaultDB = bucketsFolder != "" && bucketsFolder != "/buckets"
	return store.initialize(dir)
}

// validateSizeOptions rejects sizes too large to convert to bytes without
// overflowing int on this platform.
func (store *LevelDB3Store) validateSizeOptions() error {
	for name, kv := range map[string][2]int{
		"block_cache_size_mb":      {store.blockCacheSizeMB, 1 << 20},
		"write_buffer_size_mb":     {store.writeBufferSizeMB, 1 << 20},
		"block_size_kb":            {store.blockSizeKB, 1 << 10},
		"compaction_table_size_mb": {store.compactionTableSizeMB, 1 << 20},
	} {
		if kv[0] > math.MaxInt/kv[1] {
			return fmt.Errorf("leveldb3 option %s=%d overflows int", name, kv[0])
		}
	}
	return nil
}

func (store *LevelDB3Store) buildOptions(name string) *opt.Options {
	opts := &opt.Options{
		BlockCacheCapacity: 32 * 1024 * 1024, // default value is 8MiB
		WriteBuffer:        16 * 1024 * 1024, // default value is 4MiB
		Filter:             filter.NewBloomFilter(8),
		ReadOnly:           store.ReadOnly,
	}
	if name != DEFAULT {
		opts.BlockCacheCapacity = 16 * 1024 * 1024 // default value is 8MiB
		opts.WriteBuffer = 8 * 1024 * 1024         // default value is 4MiB
		if len(store.dbs) > maxUnusedBuckets {
			opts.WriteBuffer = 1024 * 1024 // allocated in full for each open bucket
		}
	}
	if store.blockCacheSizeMB > 0 {
		opts.BlockCacheCapacity = store.blockCacheSizeMB * 1024 * 1024
	}
	if store.writeBufferSizeMB > 0 {
		opts.WriteBuffer = store.writeBufferSizeMB * 1024 * 1024
	}
	if store.blockSizeKB > 0 {
		opts.BlockSize = store.blockSizeKB * 1024
	}
	if store.compactionTableSizeMB > 0 {
		opts.CompactionTableSize = store.compactionTableSizeMB * 1024 * 1024
	}
	return opts
}

func (store *LevelDB3Store) initialize(dir string) (err error) {
	glog.Infof("filer store leveldb3 dir: %s", dir)
	os.MkdirAll(dir, 0755)
	if weed_util.IsReadOnlyMount(dir) {
		glog.V(0).Infof("filer store %s is on a read-only filesystem, opening it read-only", dir)
		store.ReadOnly = true
	}
	if !store.ReadOnly {
		if err := weed_util.TestFolderWritable(dir); err != nil {
			return fmt.Errorf("Check Level Folder %s Writable: %s", dir, err)
		}
	}
	store.dir = dir
	if !store.ReadOnly {
		store.removeUnfinishedCopies()
	}
	store.hasOldLinks = sync.OnceValue(store.findOldLinks)

	db, loadDbErr := store.loadDB(DEFAULT)
	if loadDbErr != nil {
		return loadDbErr
	}
	store.dbs = make(map[string]*leveldb_handle.DB)
	store.dbs[DEFAULT] = db

	return
}

func (store *LevelDB3Store) loadDB(name string) (*leveldb_handle.DB, error) {
	opts := store.buildOptions(name)

	dbFolder := store.dbFolder(name)
	os.MkdirAll(dbFolder, 0755)
	db, dbErr := leveldb_handle.OpenFile(dbFolder, opts)
	if dbErr != nil {
		glog.Errorf("filer store open dir %s: %v", dbFolder, dbErr)
		return nil, dbErr
	}
	if err := leveldb_handle.CheckKeyHash([]*leveldb_handle.DB{db}, weed_util.DigestIsSha256(), store.ReadOnly); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func (store *LevelDB3Store) dbFolder(name string) string {
	return fmt.Sprintf("%s/%s", store.dir, name)
}

// isMissing has dbsLock held: swapDB moves the folders of a bucket.
func (store *LevelDB3Store) isMissing(bucket string) bool {
	_, err := os.Lstat(store.dbFolder(bucket))
	return os.IsNotExist(err)
}

// findDB returns the db that has fullpath. The first write to a bucket makes its
// db. Any name can be read or deleted from, so these make none for a bucket
// without a folder and get one that stands for it.
func (store *LevelDB3Store) findDB(fullpath weed_util.FullPath, isForChildren, isWrite bool) (*leveldb_handle.DB, string, weed_util.FullPath, error) {

	store.dbsLock.RLock()

	defaultDB := store.dbs[DEFAULT]
	if !strings.HasPrefix(string(fullpath), "/buckets/") {
		store.dbsLock.RUnlock()
		return defaultDB, DEFAULT, fullpath, nil
	}

	// detect bucket
	bucketAndObjectKey := string(fullpath)[len("/buckets/"):]
	t := strings.Index(bucketAndObjectKey, "/")
	if t < 0 && !isForChildren {
		store.dbsLock.RUnlock()
		return defaultDB, DEFAULT, fullpath, nil
	}
	bucket := bucketAndObjectKey
	shortPath := weed_util.FullPath("/")
	if t > 0 {
		bucket = bucketAndObjectKey[:t]
		shortPath = weed_util.FullPath(bucketAndObjectKey[t:])
	}

	if !isBucketFolder(bucket) {
		store.dbsLock.RUnlock()
		return defaultDB, DEFAULT, fullpath, nil
	}

	if db, found := store.dbs[bucket]; found {
		store.dbsLock.RUnlock()
		return db, bucket, shortPath, nil
	}

	missing := !isWrite && store.isMissing(bucket)
	store.dbsLock.RUnlock()

	if missing {
		return leveldb_handle.Missing(store.dbFolder(bucket)), bucket, shortPath, nil
	}
	if store.isDefaultFolder(bucket) {
		return defaultDB, DEFAULT, fullpath, nil
	}

	db, err := store.openDB(bucket, isWrite)

	return db, bucket, shortPath, err
}

// Dot-prefixed entries directly under /buckets (e.g. .system) are internal
// folders, not S3 buckets; they stay in the default DB by full path, and so
// does a folder with the name of the default DB. A bucket also names a single
// folder under store.dir, so it cannot hold a separator; "\" is an ordinary
// name character on Unix and only rejected where it separates.
func isBucketFolder(bucket string) bool {
	return bucket != DEFAULT && !strings.HasPrefix(bucket, ".") && filepath.IsLocal(bucket) && !strings.ContainsAny(bucket, "/"+string(os.PathSeparator))
}

// isDefaultFolder tells whether the disk takes the name for the folder of the
// default DB, as one that ignores case does with "_MAIN".
func (store *LevelDB3Store) isDefaultFolder(name string) bool {
	folder, err := os.Stat(filepath.Join(store.dir, name))
	if err != nil {
		return false
	}
	defaultFolder, err := os.Stat(filepath.Join(store.dir, DEFAULT))
	return err == nil && os.SameFile(folder, defaultFolder)
}

// isBucket tells whether the entries below /buckets/<name> are in a DB of their own.
func (store *LevelDB3Store) isBucket(name string) bool {
	if !isBucketFolder(name) {
		return false
	}
	store.dbsLock.RLock()
	_, found := store.dbs[name]
	store.dbsLock.RUnlock()
	return found || !store.isDefaultFolder(name)
}

func (store *LevelDB3Store) openDB(bucket string, isWrite bool) (*leveldb_handle.DB, error) {

	store.dbsLock.Lock()
	defer store.dbsLock.Unlock()

	// double check after getting the write lock
	if db, found := store.dbs[bucket]; found {
		return db, nil
	}

	if !isWrite && store.isMissing(bucket) { // dropped meanwhile
		return leveldb_handle.Missing(store.dbFolder(bucket)), nil
	}

	db, err := store.loadDB(bucket)
	if err != nil {
		return nil, err
	}

	store.keepDB(bucket, db)

	return db, nil
}

// keepDB has dbsLock held.
func (store *LevelDB3Store) keepDB(bucket string, db *leveldb_handle.DB) {
	db.OnRecord(func(position uint64) { // may not take dbsLock: setLog waits for the write
		if onRecord := store.onRecord.Load(); onRecord != nil {
			(*onRecord)(bucket, position)
		}
	})
	db.CheckLease(func() bool {
		hasLease := store.hasLease.Load()
		return hasLease == nil || *hasLease == nil || (*hasLease)()
	})
	db.LogClock(func() time.Time {
		if now := store.logClock.Load(); now != nil {
			return (*now)()
		}
		return time.Now()
	})
	store.setLog(bucket, db)
	store.dbs[bucket] = db
	if store.stopClosing == nil {
		store.stopClosing = make(chan struct{})
		go store.closeUnusedBuckets(store.stopClosing)
	}
}

// closeUnusedBuckets keeps the memory of many buckets low: each open one holds
// a write buffer.
func (store *LevelDB3Store) closeUnusedBuckets(stop chan struct{}) {
	ticker := time.NewTicker(unusedBucketInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			store.closeUnusedBucketsOver(maxUnusedBuckets)
		}
	}
}

func (store *LevelDB3Store) closeUnusedBucketsOver(limit int) {
	store.dbsLock.RLock()
	var open []*leveldb_handle.DB
	for name, db := range store.dbs {
		if name != DEFAULT {
			open = append(open, db)
		}
	}
	store.dbsLock.RUnlock()
	open = slices.DeleteFunc(open, func(db *leveldb_handle.DB) bool { return !db.IsOpen() })
	left := len(open)
	for _, db := range open {
		if left > limit && db.CloseIfUnused() {
			left--
		}
	}
}

// dropDB takes the folder of a bucket away while no other request can open it, as
// that one would keep a db without files. Removing the files can take long.
func (store *LevelDB3Store) dropDB(bucket string) {
	if !isBucketFolder(bucket) { // just to make sure
		return
	}
	dir, old := filepath.Join(store.dir, bucket), filepath.Join(store.dir, oldCopyPrefix+bucket)
	defer os.RemoveAll(old)

	store.dbsLock.Lock()
	defer store.dbsLock.Unlock()

	if db, found := store.dbs[bucket]; found {
		db.Close()
		delete(store.dbs, bucket)
	}
	if err := os.Rename(dir, old); err != nil {
		os.RemoveAll(dir)
	}
}

func (store *LevelDB3Store) InsertEntry(ctx context.Context, entry *filer.Entry) (err error) {

	if store.ReadOnly {
		return fmt.Errorf("filer store leveldb3 is read-only")
	}
	db, _, shortPath, err := store.findDB(entry.FullPath, false, true)
	if err != nil {
		return fmt.Errorf("findDB %s : %v", entry.FullPath, err)
	}

	dir, name := shortPath.DirAndName()
	key := genKey(dir, name)

	value, err := entry.EncodeAttributesAndChunks()
	if err != nil {
		return fmt.Errorf("encoding %s %+v: %v", entry.FullPath, entry.Attr, err)
	}

	if len(entry.GetChunks()) > filer.CountEntryChunksForGzip {
		value = weed_util.MaybeGzipData(value)
	}

	err = store.Write(ctx, db, [][]byte{key, leveldb_handle.ChangedDirKey(dir)}, [][]byte{value, []byte(dir)})

	if err != nil {
		return fmt.Errorf("persisting %s : %w", entry.FullPath, err)
	}

	// println("saved", entry.FullPath, "chunks", len(entry.GetChunks()))

	return nil
}

func (store *LevelDB3Store) UpdateEntry(ctx context.Context, entry *filer.Entry) (err error) {

	return store.InsertEntry(ctx, entry)
}

func (store *LevelDB3Store) FindEntry(ctx context.Context, fullpath weed_util.FullPath) (entry *filer.Entry, err error) {

	db, _, shortPath, err := store.findDB(fullpath, false, false)
	if err != nil {
		return nil, fmt.Errorf("findDB %s : %v", fullpath, err)
	}

	dir, name := shortPath.DirAndName()
	key := genKey(dir, name)

	data, err := store.Get(ctx, db, key)

	if err == leveldb.ErrNotFound {
		return nil, filer_pb.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get %s : %v", fullpath, err)
	}

	entry = &filer.Entry{
		FullPath: fullpath,
	}
	err = entry.DecodeAttributesAndChunks(weed_util.MaybeDecompressData(data))
	if err != nil {
		return entry, fmt.Errorf("decode %s : %v", entry.FullPath, err)
	}

	// println("read", entry.FullPath, "chunks", len(entry.GetChunks()), "data", len(data), string(data))

	return entry, nil
}

func (store *LevelDB3Store) DeleteEntry(ctx context.Context, fullpath weed_util.FullPath) (err error) {

	if store.ReadOnly {
		return fmt.Errorf("filer store leveldb3 is read-only")
	}
	db, _, shortPath, err := store.findDB(fullpath, false, false)
	if err != nil {
		return fmt.Errorf("findDB %s : %v", fullpath, err)
	}

	dir, name := shortPath.DirAndName()
	key := genKey(dir, name)

	keys, values := [][]byte{key, leveldb_handle.ChangedDirKey(dir)}, [][]byte{nil, []byte(dir)}
	if db.IsMissing() {
		keys, values = keys[:1], values[:1]
	}
	err = store.Write(ctx, db, keys, values)
	if err != nil {
		return fmt.Errorf("delete %s : %w", fullpath, err)
	}

	return nil
}

// deleteBelowSubfolders empties the folders in dir, with all that is below them.
func (store *LevelDB3Store) deleteBelowSubfolders(ctx context.Context, dir weed_util.FullPath) error {
	var folders []weed_util.FullPath
	if _, err := store.ListDirectoryEntries(ctx, dir, "", false, math.MaxInt64, func(entry *filer.Entry) (bool, error) {
		if entry.IsDirectory() {
			folders = append(folders, entry.FullPath)
		}
		return true, nil
	}); err != nil {
		return err
	}
	for _, folder := range folders {
		if err := store.deleteBelowSubfolders(ctx, folder); err != nil {
			return err
		}
		if err := store.DeleteFolderChildren(ctx, folder); err != nil {
			return err
		}
	}
	return nil
}

func (store *LevelDB3Store) DeleteFolderChildren(ctx context.Context, fullpath weed_util.FullPath) (err error) {

	if store.ReadOnly {
		return fmt.Errorf("filer store leveldb3 is read-only")
	}
	db, bucket, shortPath, err := store.findDB(fullpath, true, false)
	if err != nil {
		return fmt.Errorf("findDB %s : %v", fullpath, err)
	}

	isBucketRoot := bucket != DEFAULT && shortPath == "/"
	if isBucketRoot && !store.InTransaction(ctx) {
		store.dropDB(bucket)
		return nil
	}

	// The filer does not walk a folder in /buckets, because the store drops a
	// bucket whole. This one is no bucket to the store, or the transaction still
	// uses its DB.
	if parent, _ := fullpath.DirAndName(); isBucketRoot || bucket == DEFAULT && parent == "/buckets" {
		if err := store.deleteBelowSubfolders(ctx, fullpath); err != nil {
			return err
		}
	}

	directoryPrefix := genDirectoryKeyPrefix(shortPath, "")

	var keys [][]byte

	// Bounded, or the iterator walks deleted keys past the directory up to the next live one.
	err = store.Scan(ctx, db, leveldb_util.BytesPrefix(directoryPrefix), func(key, value []byte) bool {
		if getNameFromKey(key) != "" {
			keys = append(keys, bytes.Clone(key))
		}
		return true
	})
	if err != nil {
		return fmt.Errorf("delete %s : %w", fullpath, err)
	}

	values := make([][]byte, len(keys))
	if len(keys) > 0 {
		keys, values = append(keys, leveldb_handle.ChangedDirKey(string(shortPath))), append(values, []byte(shortPath))
	}
	err = store.Write(ctx, db, keys, values)

	if err != nil {
		return fmt.Errorf("delete %s : %w", fullpath, err)
	}

	return nil
}

func (store *LevelDB3Store) ListDirectoryEntries(ctx context.Context, dirPath weed_util.FullPath, startFileName string, includeStartFile bool, limit int64, eachEntryFunc filer.ListEachEntryFunc) (lastFileName string, err error) {
	return store.ListDirectoryPrefixedEntries(ctx, dirPath, startFileName, includeStartFile, limit, "", eachEntryFunc)
}

func (store *LevelDB3Store) ListDirectoryPrefixedEntries(ctx context.Context, dirPath weed_util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc filer.ListEachEntryFunc) (lastFileName string, err error) {

	db, _, shortPath, err := store.findDB(dirPath, true, false)
	if err != nil {
		return lastFileName, fmt.Errorf("findDB %s : %v", dirPath, err)
	}

	directoryPrefix := genDirectoryKeyPrefix(shortPath, prefix)
	lastFileStart := directoryPrefix
	if startFileName > prefix {
		lastFileStart = genDirectoryKeyPrefix(shortPath, startFileName)
	}

	end := leveldb_util.BytesPrefix(directoryPrefix).Limit
	if end != nil && bytes.Compare(lastFileStart, end) >= 0 {
		return lastFileName, nil
	}
	decode := filer.ListedEntryDecoder(ctx)
	scanErr := store.Scan(ctx, db, &leveldb_util.Range{Start: lastFileStart, Limit: end}, func(key, value []byte) bool {
		fileName := getNameFromKey(key)
		if fileName == "" {
			return true
		}
		if fileName == startFileName && !includeStartFile {
			return true
		}
		limit--
		if limit < 0 {
			return false
		}
		lastFileName = fileName
		entry := &filer.Entry{
			FullPath: weed_util.NewFullPath(string(dirPath), fileName),
		}

		if decodeErr := decode(entry, weed_util.MaybeDecompressData(value)); decodeErr != nil {
			err = decodeErr
			glog.V(0).InfofCtx(ctx, "list %s : %v", entry.FullPath, err)
			return false
		}

		resEachEntryFunc, resEachEntryFuncErr := eachEntryFunc(entry)
		if resEachEntryFuncErr != nil {
			err = fmt.Errorf("failed to process eachEntryFunc: %w", resEachEntryFuncErr)
			return false
		}
		return resEachEntryFunc
	})
	if err == nil {
		err = scanErr
	}

	return lastFileName, err
}

func genKey(dirPath, fileName string) (key []byte) {
	key = hashToBytes(dirPath)
	key = append(key, []byte(fileName)...)
	return key
}

func genDirectoryKeyPrefix(fullpath weed_util.FullPath, startFileName string) (keyPrefix []byte) {
	keyPrefix = hashToBytes(string(fullpath))
	if len(startFileName) > 0 {
		keyPrefix = append(keyPrefix, []byte(startFileName)...)
	}
	return keyPrefix
}

func getNameFromKey(key []byte) string {

	return string(key[md5.Size:])

}

// hash directory
func hashToBytes(dir string) []byte {
	h := weed_util.NewMd5()
	io.WriteString(h, dir)
	b := h.Sum(nil)
	return b
}

func (store *LevelDB3Store) Shutdown() {
	store.dbsLock.Lock()
	defer store.dbsLock.Unlock()
	if store.stopClosing != nil {
		close(store.stopClosing)
		store.stopClosing = nil
	}
	for _, db := range store.dbs {
		db.Close()
	}
}
