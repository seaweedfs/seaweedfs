package leveldb

import (
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb_handle"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	weed_util "github.com/seaweedfs/seaweedfs/weed/util"
)

var _ filer.BucketLogStore = (*LevelDB3Store)(nil)

// Next to the bucket dbs. No bucket has a name with a dot in front.
const (
	newCopyPrefix = ".copy."
	oldCopyPrefix = ".old."
)

// SetBucketLogs names the buckets whose changes this store logs, with the term
// of their owner, and with term 0 those that are copies of another filer's.
// onRecord is called for each record that is stored. The store refuses changes
// of the owner while hasLease says no.
func (store *LevelDB3Store) SetBucketLogs(logs map[string]uint64, onRecord func(bucket string, position uint64), hasLease func() bool) {
	if store.linksInDefaultDB || store.ReadOnly {
		return
	}
	store.dbsLock.Lock()
	defer store.dbsLock.Unlock()
	before := store.bucketLogs
	store.bucketLogs = logs
	store.onRecord.Store(&onRecord)
	store.hasLease.Store(&hasLease)
	for bucket, db := range store.dbs {
		term, isLogged := logs[bucket]
		if was, wasLogged := before[bucket]; term != was || isLogged != wasLogged {
			store.setLog(bucket, db)
		}
	}
}

// SetBucketLogClock sets the clock that the positions in the logs are on.
func (store *LevelDB3Store) SetBucketLogClock(now func() time.Time) {
	store.logClock.Store(&now)
}

func (store *LevelDB3Store) setLog(bucket string, db *leveldb_handle.DB) {
	switch term, isLogged := store.bucketLogs[bucket]; {
	case !isLogged:
		db.StopLog()
	case term == 0:
		db.FollowLog()
	default:
		db.StartLog(term)
	}
}

// BucketLog returns the db of a bucket that is logged or a copy.
func (store *LevelDB3Store) BucketLog(bucket string) (*leveldb_handle.DB, error) {
	store.dbsLock.RLock()
	_, isLogged := store.bucketLogs[bucket]
	db, found := store.dbs[bucket]
	store.dbsLock.RUnlock()
	if !isLogged || !store.isBucket(bucket) {
		return nil, fmt.Errorf("bucket %s has no log here", bucket)
	}
	if found {
		return db, nil
	}
	return store.openDB(bucket, true)
}

// BucketSize is about what the bucket takes on disk, 0 if its db is not open.
// A folder that has no db of its own is no bucket.
func (store *LevelDB3Store) BucketSize(bucket string) (size int64, isBucket bool) {
	if !store.isBucket(bucket) {
		return 0, false
	}
	store.dbsLock.RLock()
	db, found := store.dbs[bucket]
	store.dbsLock.RUnlock()
	if !found {
		return 0, true
	}
	return db.Size(), true
}

func (store *LevelDB3Store) FollowsBucketLog(bucket string) bool {
	store.dbsLock.RLock()
	term, isLogged := store.bucketLogs[bucket]
	store.dbsLock.RUnlock()
	if !isLogged || term != 0 {
		return false
	}
	db, err := store.BucketLog(bucket)
	if err != nil {
		return false
	}
	last, err := db.LastLog()
	return err == nil && last.Term != 0
}

func (store *LevelDB3Store) BucketLogHas(bucket string, tsNs int64) bool {
	if store.FollowsBucketLog(bucket) {
		return true
	}
	db, err := store.BucketLog(bucket)
	if err != nil {
		return false
	}
	began, err := db.LogBegan()
	return err == nil && began != 0 && uint64(tsNs) >= began
}

// CopyBucket hands on all that a bucket has, as leveldb_handle.DB.Copy does.
func (store *LevelDB3Store) CopyBucket(ctx context.Context, bucket string, each func(changes []byte) error) (leveldb_handle.LogRecord, error) {
	db, err := store.BucketLog(bucket)
	if err != nil {
		return leveldb_handle.LogRecord{}, err
	}
	return db.Copy(func(changes []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := each(changes); err != nil || !store.hasOldLinks() {
			return err
		}
		return store.moveOldLinks(ctx, db, bucket, changes)
	})
}

// ReplaceBucket makes a bucket the copy that fill hands on. What the bucket had
// stays in place until the copy is complete.
func (store *LevelDB3Store) ReplaceBucket(ctx context.Context, bucket string, fill func(add func(changes []byte) error) (leveldb_handle.LogRecord, error)) error {
	if _, err := store.BucketLog(bucket); err != nil {
		return err
	}
	dir := filepath.Join(store.dir, newCopyPrefix+bucket)
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	store.dbsLock.RLock()
	opts := store.buildOptions(bucket)
	store.dbsLock.RUnlock()
	db, err := leveldb_handle.OpenFile(dir, opts)
	if err != nil {
		return err
	}
	last, err := fill(func(changes []byte) error {
		batch := new(leveldb.Batch)
		if err := batch.Load(changes); err != nil {
			return err
		}
		if err := store.keepLinkBuckets(ctx, bucket, changes); err != nil {
			return err
		}
		return db.Write(batch, nil)
	})
	if err == nil {
		err = db.EndCopy(last)
	}
	if closeErr := db.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	old := filepath.Join(store.dir, oldCopyPrefix+bucket)
	defer os.RemoveAll(old)
	return store.swapDB(bucket, dir, old)
}

func (store *LevelDB3Store) swapDB(bucket, dir, old string) error {
	if err := os.RemoveAll(old); err != nil {
		return err
	}
	store.dbsLock.Lock()
	defer store.dbsLock.Unlock()
	if term, isLogged := store.bucketLogs[bucket]; !isLogged || term != 0 {
		return fmt.Errorf("bucket %s is no copy any more", bucket)
	}
	if db, found := store.dbs[bucket]; found {
		db.Close()
		delete(store.dbs, bucket)
	}
	current := filepath.Join(store.dir, bucket)
	if err := os.Rename(current, old); err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := os.Rename(dir, current); err != nil {
		return err
	}
	db, err := store.loadDB(bucket)
	if err != nil {
		return err
	}
	store.keepDB(bucket, db)
	return nil
}

func (store *LevelDB3Store) removeUnfinishedCopies() {
	for _, prefix := range []string{newCopyPrefix, oldCopyPrefix} {
		left, _ := filepath.Glob(filepath.Join(store.dir, prefix+"*"))
		for _, dir := range left {
			if err := os.RemoveAll(dir); err != nil {
				glog.Warningf("filer store leveldb3: %v", err)
			}
		}
	}
}

// ApplyBucketLog makes the change of a record from the owner's log.
func (store *LevelDB3Store) ApplyBucketLog(ctx context.Context, bucket string, record leveldb_handle.LogRecord) error {
	db, err := store.BucketLog(bucket)
	if err != nil {
		return err
	}
	if err = store.keepLinkBuckets(ctx, bucket, record.Changes); err != nil {
		return err
	}
	return db.ApplyLog(record, nil)
}

// FormerChanges returns the entries that the owner before changed last, within
// the given time, unless it handed the bucket over. from is when that time began.
func (store *LevelDB3Store) FormerChanges(bucket string, within time.Duration) (paths map[weed_util.FullPath]bool, from uint64, err error) {
	db, err := store.BucketLog(bucket)
	if err != nil {
		return nil, 0, err
	}
	paths = make(map[weed_util.FullPath]bool)
	from, err = db.FormerLog(within, func(record leveldb_handle.LogRecord) error {
		changed, err := toChangedKeys(record.Changes)
		if err != nil {
			return err
		}
		dirs := make(map[string]weed_util.FullPath)
		for i, key := range changed.keys {
			if dir, found := leveldb_handle.ToChangedDir(key, changed.values[i]); found {
				dirs[string(hashToBytes(dir))] = weed_util.FullPath("/buckets/" + bucket + strings.TrimSuffix(dir, "/"))
			}
		}
		for _, key := range changed.keys {
			if leveldb_handle.IsHandedOver(key) {
				clear(paths)
			} else if len(key) > md5.Size {
				if dir, found := dirs[string(key[:md5.Size])]; found {
					paths[dir.Child(getNameFromKey(key))] = true
				}
			}
		}
		return nil
	})
	return paths, from, err
}

// changedKeys collects the changes of a batch.
type changedKeys struct {
	keys, values [][]byte
}

func (c *changedKeys) Put(key, value []byte) {
	c.keys, c.values = append(c.keys, key), append(c.values, value)
}

func (c *changedKeys) Delete(key []byte) {
	c.keys, c.values = append(c.keys, key), append(c.values, nil)
}

func toChangedKeys(changes []byte) (c changedKeys, err error) {
	if len(changes) == 0 {
		return c, nil
	}
	batch := new(leveldb.Batch)
	if err = batch.Load(changes); err == nil {
		err = batch.Replay(&c)
	}
	return c, err
}

// keepLinkBuckets keeps the default db's rows of the hard link records and
// inode rows that changes write to or delete from a bucket: see linkBucketKey
// and keepInodePointer.
func (store *LevelDB3Store) keepLinkBuckets(ctx context.Context, bucket string, changes []byte) error {
	changed, err := toChangedKeys(changes)
	if err != nil {
		return err
	}
	defaultDB, _, _, err := store.findDB("", false, false)
	if err != nil {
		return err
	}
	for i, key := range changed.keys {
		if filer.IsInodeRowKey(key) {
			if err = store.keepInodePointer(ctx, bucket, key, changed.values[i]); err != nil {
				return err
			}
			continue
		}
		if !filer.IsHardLinkId(key) {
			continue
		}
		rowKey, row := linkBucketKey(key), []byte(bucket)
		if changed.values[i] == nil {
			row = nil
		}
		stored, err := store.Get(ctx, defaultDB, rowKey)
		if err != nil && err != leveldb.ErrNotFound {
			return err
		}
		if string(stored) == string(row) {
			continue
		}
		// a record from before buckets had them would be found when this one goes
		if err = store.Write(ctx, defaultDB, [][]byte{key, filer.LinkNamesKey(key), rowKey}, [][]byte{nil, nil, row}); err != nil {
			return err
		}
	}
	return nil
}

// keepInodePointer has the default db lead to the bucket for an inode that the
// owner indexed from the root, or no longer once value is nil. The directory of
// the bucket, which it is found by, may reach this filer later.
func (store *LevelDB3Store) keepInodePointer(ctx context.Context, bucket string, key, value []byte) error {
	outside, path := filer.WithKvPath(ctx, ""), weed_util.FullPath("/buckets/"+bucket)
	bucketInodeOf := func(ctx context.Context) (uint64, error) {
		value, err := store.KvGet(ctx, key)
		if errors.Is(err, filer.ErrKvNotFound) {
			return 0, nil
		}
		row := &filer_pb.InodeRow{}
		if err == nil {
			err = proto.Unmarshal(value, row)
		}
		return row.BucketInode, err
	}
	pointed, err := bucketInodeOf(outside)
	if err != nil {
		return err
	}
	if value == nil {
		was, err := bucketInodeOf(filer.WithKvPath(ctx, path+"/"))
		if err != nil || was == 0 || was != pointed {
			return err
		}
		return store.KvDelete(outside, key)
	}
	row := &filer_pb.InodeRow{}
	if err = proto.Unmarshal(value, row); err != nil || row.BucketInode == 0 || row.BucketInode == pointed {
		return err
	}
	bucketKey := filer.InodeRowKey(row.BucketInode)
	if _, err = store.KvGet(outside, bucketKey); errors.Is(err, filer.ErrKvNotFound) {
		if value, err = proto.Marshal(&filer_pb.InodeRow{Path: []byte(path)}); err == nil {
			err = store.KvPut(outside, bucketKey, value)
		}
	}
	if err == nil {
		value, err = proto.Marshal(&filer_pb.InodeRow{BucketInode: row.BucketInode})
	}
	if err != nil {
		return err
	}
	return store.KvPut(outside, key, value)
}

// findOldLinks reports whether the default db has link records: those from
// before buckets had them, or of files outside the buckets.
func (store *LevelDB3Store) findOldLinks() bool {
	defaultDB, _, _, err := store.findDB("", false, false)
	if err != nil {
		return true
	}
	iter := defaultDB.NewIterator(nil, nil)
	defer iter.Release()
	for iter.Next() {
		if filer.IsHardLinkId(iter.Key()) {
			return true
		}
	}
	return iter.Error() != nil
}

// moveOldLinks moves the link records that entries in changes name from the
// default db to the bucket, so that they get into its log.
func (store *LevelDB3Store) moveOldLinks(ctx context.Context, db *leveldb_handle.DB, bucket string, changes []byte) error {
	changed, err := toChangedKeys(changes)
	if err != nil {
		return err
	}
	for i, key := range changed.keys {
		if filer.IsHardLinkId(key) {
			continue
		}
		entry := &filer.Entry{}
		if entry.DecodeAttributesAndChunks(weed_util.MaybeDecompressData(changed.values[i])) != nil || len(entry.HardLinkId) == 0 {
			continue
		}
		for {
			err = store.moveOldLink(ctx, db, bucket, entry.HardLinkId)
			if !errors.Is(err, filer.ErrTransactionConflict) {
				break
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (store *LevelDB3Store) moveOldLink(ctx context.Context, db *leveldb_handle.DB, bucket string, id filer.HardLinkId) error {
	defaultDB, _, _, err := store.findDB("", false, false)
	if err != nil {
		return err
	}
	if ctx, err = store.BeginTransaction(ctx); err != nil {
		return err
	}
	defer store.RollbackTransaction(ctx)
	keys, values := [][]byte{id, filer.LinkNamesKey(id)}, make([][]byte, 2)
	for i, key := range keys {
		if values[i], err = store.Get(ctx, defaultDB, key); err == leveldb.ErrNotFound && i > 0 {
			err = nil
		}
		if err == leveldb.ErrNotFound {
			return nil
		}
		if err != nil {
			return err
		}
	}
	if err = store.Write(ctx, db, keys, values); err != nil {
		return err
	}
	if err = store.Write(ctx, defaultDB, append(keys, linkBucketKey(id)), [][]byte{nil, nil, []byte(bucket)}); err != nil {
		return err
	}
	return store.CommitTransaction(ctx)
}
