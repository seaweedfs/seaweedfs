package leveldb

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/syndtr/goleveldb/leveldb"
)

func (store *LevelDB2Store) KvPut(ctx context.Context, key []byte, value []byte) (err error) {

	partitionId := bucketKvKey(key, store.dbCount)

	if value == nil {
		value = []byte{}
	}
	err = store.Write(ctx, store.dbs[partitionId], [][]byte{key}, [][]byte{value})

	if err != nil {
		return fmt.Errorf("kv bucket %d put: %v", partitionId, err)
	}

	return nil
}

func (store *LevelDB2Store) KvGet(ctx context.Context, key []byte) (value []byte, err error) {

	partitionId := bucketKvKey(key, store.dbCount)

	value, err = store.Get(ctx, store.dbs[partitionId], key)

	if err == leveldb.ErrNotFound {
		return nil, filer.ErrKvNotFound
	}

	if err != nil {
		return nil, fmt.Errorf("kv bucket %d get: %v", partitionId, err)
	}

	return
}

// KvBatchGet reads the keys one at a time: the reads are local.
func (store *LevelDB2Store) KvBatchGet(ctx context.Context, keys [][]byte) (map[string][]byte, error) {
	return filer.KvGetEach(ctx, store.KvGet, keys, 1)
}

func (store *LevelDB2Store) KvDelete(ctx context.Context, key []byte) (err error) {

	partitionId := bucketKvKey(key, store.dbCount)

	err = store.Write(ctx, store.dbs[partitionId], [][]byte{key}, [][]byte{nil})

	if err != nil {
		return fmt.Errorf("kv bucket %d delete: %v", partitionId, err)
	}

	return nil
}

func bucketKvKey(key []byte, dbCount int) (partitionId int) {
	if len(key) == 0 {
		return 0
	}
	return int(key[len(key)-1]) % dbCount
}
