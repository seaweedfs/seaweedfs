package leveldb

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb_handle"
	weed_util "github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/syndtr/goleveldb/leveldb"
)

var _ filer.BucketLinkStore = (*LevelDB3Store)(nil)

func (store *LevelDB3Store) KeepsLinksInBucket() bool {
	return !store.linksInDefaultDB
}

// kvDB returns the db for key: the default one, or for a hard link record the
// one of its bucket. A record already in the default db stays there, since
// names in several buckets may share it.
func (store *LevelDB3Store) kvDB(ctx context.Context, key []byte) (*leveldb_handle.DB, string, error) {
	defaultDB, _, _, err := store.findDB("", false)
	if err != nil || store.linksInDefaultDB {
		return defaultDB, DEFAULT, err
	}
	db, bucket, _, err := store.findDB(filer.KvPath(ctx), false)
	if err != nil || bucket == DEFAULT {
		return db, bucket, err
	}
	record := filer.LinkRecordKey(key)
	if _, err = store.get(ctx, db, bucket, record); err != leveldb.ErrNotFound {
		return db, bucket, err
	}
	if _, err = store.get(ctx, defaultDB, DEFAULT, record); err == nil {
		return defaultDB, DEFAULT, nil
	}
	if err == leveldb.ErrNotFound {
		err = nil
	}
	return db, bucket, err
}

// linkBucketKey is the default db's row naming the bucket that has the record
// of a hard link: a mount asks for the record by the link id alone.
func linkBucketKey(key []byte) []byte {
	return append([]byte("bucket."), key...)
}

func (store *LevelDB3Store) findLinkRecord(ctx context.Context, key []byte) ([]byte, error) {
	defaultDB, _, _, err := store.findDB("", false)
	if err != nil {
		return nil, err
	}
	bucket, err := store.get(ctx, defaultDB, DEFAULT, linkBucketKey(key))
	if err != nil {
		return nil, err
	}
	if !weed_util.FolderExists(filepath.Join(store.dir, string(bucket))) {
		return nil, leveldb.ErrNotFound
	}
	db, _, _, err := store.findDB(weed_util.FullPath("/buckets/"+string(bucket)), true)
	if err != nil {
		return nil, err
	}
	return store.get(ctx, db, string(bucket), key)
}

// setLinkBucket writes, or with an empty bucket deletes, the row of key.
func (store *LevelDB3Store) setLinkBucket(ctx context.Context, key []byte, bucket string) error {
	defaultDB, _, _, err := store.findDB("", false)
	if err != nil {
		return err
	}
	rowKey, value := linkBucketKey(key), []byte(nil)
	if bucket != "" {
		if stored, err := store.get(ctx, defaultDB, DEFAULT, rowKey); err != leveldb.ErrNotFound && (err != nil || string(stored) == bucket) {
			return err
		}
		value = []byte(bucket)
	}
	return store.write(ctx, defaultDB, DEFAULT, [][]byte{rowKey}, [][]byte{value})
}

func (store *LevelDB3Store) KvPut(ctx context.Context, key []byte, value []byte) (err error) {

	db, bucket, err := store.kvDB(ctx, key)
	if err != nil {
		return fmt.Errorf("kv put: %w", err)
	}
	if value == nil {
		value = []byte{}
	}

	if bucket != DEFAULT && filer.IsHardLinkId(key) {
		if err = store.setLinkBucket(ctx, key, bucket); err != nil {
			return fmt.Errorf("kv put: %w", err)
		}
	}
	err = store.write(ctx, db, bucket, [][]byte{key}, [][]byte{value})

	if err != nil {
		return fmt.Errorf("kv put: %w", err)
	}

	return nil
}

func (store *LevelDB3Store) KvGet(ctx context.Context, key []byte) (value []byte, err error) {

	db, bucket, err := store.kvDB(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("kv get: %w", err)
	}

	value, err = store.get(ctx, db, bucket, key)
	if err == leveldb.ErrNotFound && filer.KvPath(ctx) == "" && filer.IsHardLinkId(key) {
		value, err = store.findLinkRecord(ctx, key)
	}

	if err == leveldb.ErrNotFound {
		return nil, filer.ErrKvNotFound
	}

	if err != nil {
		return nil, fmt.Errorf("kv get: %w", err)
	}

	return
}

// KvBatchGet reads the keys one at a time: the reads are local.
func (store *LevelDB3Store) KvBatchGet(ctx context.Context, keys [][]byte) (map[string][]byte, error) {
	return filer.KvGetEach(ctx, store.KvGet, keys, 1)
}

func (store *LevelDB3Store) KvDelete(ctx context.Context, key []byte) (err error) {

	db, bucket, err := store.kvDB(ctx, key)
	if err != nil {
		return fmt.Errorf("kv delete: %w", err)
	}

	err = store.write(ctx, db, bucket, [][]byte{key}, [][]byte{nil})
	if err == nil && bucket != DEFAULT && filer.IsHardLinkId(key) {
		err = store.setLinkBucket(ctx, key, "")
	}

	if err != nil {
		return fmt.Errorf("kv delete: %w", err)
	}

	return nil
}
