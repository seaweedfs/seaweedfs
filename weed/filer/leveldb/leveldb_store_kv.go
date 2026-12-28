package leveldb

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/syndtr/goleveldb/leveldb"
	leveldb_util "github.com/syndtr/goleveldb/leveldb/util"
)

func (store *LevelDBStore) KvPut(ctx context.Context, key []byte, value []byte) (err error) {

	if value == nil {
		value = []byte{}
	}
	err = store.Write(ctx, store.db, [][]byte{key}, [][]byte{value})

	if err != nil {
		return fmt.Errorf("kv put: %w", err)
	}

	return nil
}

func (store *LevelDBStore) KvGet(ctx context.Context, key []byte) (value []byte, err error) {

	value, err = store.Get(ctx, store.db, key)

	if err == leveldb.ErrNotFound {
		return nil, filer.ErrKvNotFound
	}

	if err != nil {
		return nil, fmt.Errorf("kv get: %w", err)
	}

	return
}

// VisitKvPrefix calls visit for every key-value pair whose key starts with
// prefix, in key order. Returning an error from visit stops the scan.
func (store *LevelDBStore) VisitKvPrefix(ctx context.Context, prefix []byte, visit func(key []byte, value []byte) error) error {
	iter := store.db.NewIterator(leveldb_util.BytesPrefix(prefix), nil)
	defer iter.Release()
	for iter.Next() {
		key := append([]byte(nil), iter.Key()...)
		value := append([]byte(nil), iter.Value()...)
		if err := visit(key, value); err != nil {
			return err
		}
	}
	return iter.Error()
}

// KvBatchGet reads the keys one at a time: the reads are local.
func (store *LevelDBStore) KvBatchGet(ctx context.Context, keys [][]byte) (map[string][]byte, error) {
	return filer.KvGetEach(ctx, store.KvGet, keys, 1)
}

func (store *LevelDBStore) KvDelete(ctx context.Context, key []byte) (err error) {

	err = store.Write(ctx, store.db, [][]byte{key}, [][]byte{nil})

	if err != nil {
		return fmt.Errorf("kv delete: %w", err)
	}

	return nil
}
