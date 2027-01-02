package leveldb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb_handle"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	weed_util "github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/syndtr/goleveldb/leveldb"
	leveldb_util "github.com/syndtr/goleveldb/leveldb/util"
	"google.golang.org/protobuf/proto"
)

var _ filer.BucketLinkStore = (*LevelDB3Store)(nil)

func (store *LevelDB3Store) KeepsLinksInBucket() bool {
	return !store.linksInDefaultDB
}

var _ filer.InodeRowStore = (*LevelDB3Store)(nil)

func (store *LevelDB3Store) InodeRowBase(path weed_util.FullPath) string {
	bucketAndObject, found := strings.CutPrefix(string(path), "/buckets/")
	bucket, _, below := strings.Cut(bucketAndObject, "/")
	if !found || !below || !store.isBucket(bucket) {
		return ""
	}
	return "/buckets/" + bucket
}

// DropInodePointers finds in the bucket's rows what their pointers hold. It
// commits in batches: the rows stay until the last one, so a filer that stops
// half way finds the rest when it deletes the bucket again.
func (store *LevelDB3Store) DropInodePointers(ctx context.Context, path weed_util.FullPath, _ []byte) error {
	const batch = 1000
	defaultDB, _, _, err := store.findDB("", false, false)
	if err != nil {
		return err
	}
	db, _, _, err := store.findDB(path, true, false)
	if err != nil {
		return err
	}
	var keys [][]byte
	drop := func() error {
		defer func() { keys = keys[:0] }()
		return store.Write(ctx, defaultDB, keys, make([][]byte, len(keys)))
	}
	var failed error
	err = store.Scan(ctx, db, leveldb_util.BytesPrefix([]byte("i.")), func(key, value []byte) bool {
		row := &filer_pb.InodeRow{}
		if !filer.IsInodeRowKey(key) || proto.Unmarshal(value, row) != nil || row.BucketInode == 0 {
			return true
		}
		var found []byte
		if found, failed = store.Get(ctx, defaultDB, key); failed == nil {
			pointer := &filer_pb.InodeRow{}
			if proto.Unmarshal(found, pointer) != nil || pointer.BucketInode != row.BucketInode {
				return true
			}
			if keys = append(keys, bytes.Clone(key)); len(keys) == batch {
				failed = drop()
			}
		} else if errors.Is(failed, leveldb.ErrNotFound) {
			failed = nil
		}
		return failed == nil
	})
	if err == nil {
		err = failed
	}
	if err == nil && len(keys) > 0 {
		err = drop()
	}
	return err
}

// kvDB returns the db for key: the default one, or for a hard link record or
// an inode row the one of its bucket. A record already in the default db stays there, since
// names in several buckets may share it.
func (store *LevelDB3Store) kvDB(ctx context.Context, key []byte, isWrite bool) (*leveldb_handle.DB, string, error) {
	defaultDB, _, _, err := store.findDB("", false, false)
	if err != nil {
		return defaultDB, DEFAULT, err
	}
	record, path := filer.LinkRecordKey(key), filer.KvPath(ctx)
	if filer.IsInodeRowKey(key) {
		db, bucket, _, err := store.findDB(path, false, isWrite)
		return db, bucket, err
	}
	if store.linksInDefaultDB {
		// records a filer with the default buckets_folder kept in a bucket
		if filer.IsHardLinkId(record) {
			bucket, err := store.Get(ctx, defaultDB, linkBucketKey(record))
			if err != nil && err != leveldb.ErrNotFound {
				return nil, "", err
			}
			if held, err := store.bucketHolds(ctx, string(bucket), record); err != nil {
				return nil, "", err
			} else if held {
				db, name, _, err := store.findDB(weed_util.FullPath("/buckets/"+string(bucket)+"/"), false, false)
				return db, name, err
			}
		}
		return defaultDB, DEFAULT, nil
	}
	if path == "" && filer.IsHardLinkId(record) {
		bucket, err := store.LinkBucket(ctx, record)
		if err != nil {
			return nil, "", err
		}
		if bucket != "" {
			path = weed_util.FullPath("/buckets/" + bucket + "/")
		}
	}
	db, bucket, _, err := store.findDB(path, false, isWrite)
	if err != nil || bucket == DEFAULT {
		return db, bucket, err
	}
	if _, err = store.Get(ctx, db, record); err != leveldb.ErrNotFound {
		return db, bucket, err
	}
	if _, err = store.Get(ctx, defaultDB, record); err == nil {
		return defaultDB, DEFAULT, nil
	}
	if err == leveldb.ErrNotFound {
		err = nil
	}
	return db, bucket, err
}

func (store *LevelDB3Store) LinkBucket(ctx context.Context, hardLinkId filer.HardLinkId) (string, error) {
	defaultDB, _, _, err := store.findDB("", false, false)
	if err != nil {
		return "", err
	}
	bucket, err := store.Get(ctx, defaultDB, linkBucketKey(hardLinkId))
	if err == leveldb.ErrNotFound || err == nil && !weed_util.FolderExists(filepath.Join(store.dir, string(bucket))) {
		return "", nil
	}
	return string(bucket), err
}

// linkBucketKey is the default db's row naming the bucket that has the record
// of a hard link: a mount asks for the record by the link id alone.
func linkBucketKey(key []byte) []byte {
	return append([]byte("bucket."), key...)
}

// setLinkBucket writes, or with an empty bucket deletes, the row of key. It
// refuses to point the row away from another bucket that still has the record:
// two records of one file would each count its names and free its chunks.
func (store *LevelDB3Store) setLinkBucket(ctx context.Context, key []byte, bucket string) error {
	defaultDB, _, _, err := store.findDB("", false, false)
	if err != nil {
		return err
	}
	rowKey, value := linkBucketKey(key), []byte(nil)
	if bucket != "" {
		stored, err := store.Get(ctx, defaultDB, rowKey)
		if err != leveldb.ErrNotFound && (err != nil || string(stored) == bucket) {
			return err
		}
		if err == nil {
			if held, err := store.bucketHolds(ctx, string(stored), key); err != nil {
				return err
			} else if held {
				return fmt.Errorf("hard link %x has its record in bucket %s", key, stored)
			}
		}
		value = []byte(bucket)
	}
	return store.Write(ctx, defaultDB, [][]byte{rowKey}, [][]byte{value})
}

// moveLinkRecord writes value at key, or deletes key for nil, after moving the
// record key belongs to from db to the default one. With another
// buckets_folder, names outside the bucket may share the record, and they keep
// it only in the default db when the bucket's db is dropped.
func (store *LevelDB3Store) moveLinkRecord(ctx context.Context, db *leveldb_handle.DB, key, value []byte) error {
	defaultDB, _, _, err := store.findDB("", false, false)
	if err != nil {
		return err
	}
	record := filer.LinkRecordKey(key)
	linkKeys := filer.LinkKeys(record)
	keys := append(linkKeys, linkBucketKey(record))
	values := make([][]byte, len(keys))
	for i, k := range linkKeys {
		if bytes.Equal(k, key) {
			values[i] = value
		} else if values[i], err = store.Get(ctx, db, k); err != nil && err != leveldb.ErrNotFound {
			return err
		}
	}
	if err = store.Write(ctx, defaultDB, keys, values); err != nil {
		return err
	}
	return store.Write(ctx, db, linkKeys, make([][]byte, len(linkKeys)))
}

func (store *LevelDB3Store) bucketHolds(ctx context.Context, bucket string, key []byte) (bool, error) {
	if bucket == "" || !weed_util.FolderExists(filepath.Join(store.dir, bucket)) {
		return false, nil
	}
	db, name, _, err := store.findDB(weed_util.FullPath("/buckets/"+bucket+"/"), false, false)
	if err != nil || name == DEFAULT {
		return false, err
	}
	if _, err = store.Get(ctx, db, key); err == leveldb.ErrNotFound {
		return false, nil
	}
	return err == nil, err
}

func (store *LevelDB3Store) KvPut(ctx context.Context, key []byte, value []byte) (err error) {

	db, bucket, err := store.kvDB(ctx, key, true)
	if err != nil {
		return fmt.Errorf("kv put: %w", err)
	}
	if value == nil {
		value = []byte{}
	}

	if store.linksInDefaultDB && bucket != DEFAULT && !filer.IsInodeRowKey(key) {
		err = store.moveLinkRecord(ctx, db, key, value)
	} else {
		if bucket != DEFAULT && filer.IsHardLinkId(key) {
			err = store.setLinkBucket(ctx, key, bucket)
		}
		if err == nil {
			err = store.Write(ctx, db, [][]byte{key}, [][]byte{value})
		}
	}

	if err != nil {
		return fmt.Errorf("kv put: %w", err)
	}

	return nil
}

func (store *LevelDB3Store) KvGet(ctx context.Context, key []byte) (value []byte, err error) {

	db, _, err := store.kvDB(ctx, key, false)
	if err != nil {
		return nil, fmt.Errorf("kv get: %w", err)
	}

	value, err = store.Get(ctx, db, key)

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

	db, bucket, err := store.kvDB(ctx, key, false)
	if err != nil {
		return fmt.Errorf("kv delete: %w", err)
	}

	if store.linksInDefaultDB && bucket != DEFAULT && !filer.IsInodeRowKey(key) {
		err = store.moveLinkRecord(ctx, db, key, nil)
	} else {
		err = store.Write(ctx, db, [][]byte{key}, [][]byte{nil})
		if err == nil && bucket != DEFAULT && filer.IsHardLinkId(key) {
			err = store.setLinkBucket(ctx, key, "")
		}
	}

	if err != nil {
		return fmt.Errorf("kv delete: %w", err)
	}

	return nil
}
