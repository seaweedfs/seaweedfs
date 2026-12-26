package leveldb

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/syndtr/goleveldb/leveldb"
)

func (store *LevelDB3Store) KvPut(ctx context.Context, key []byte, value []byte) (err error) {

	if value == nil {
		value = []byte{}
	}
	err = store.write(ctx, store.dbs[DEFAULT], DEFAULT, [][]byte{key}, [][]byte{value})

	if err != nil {
		return fmt.Errorf("kv put: %w", err)
	}

	return nil
}

func (store *LevelDB3Store) KvGet(ctx context.Context, key []byte) (value []byte, err error) {

	value, err = store.get(ctx, store.dbs[DEFAULT], DEFAULT, key)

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

	err = store.write(ctx, store.dbs[DEFAULT], DEFAULT, [][]byte{key}, [][]byte{nil})

	if err != nil {
		return fmt.Errorf("kv delete: %w", err)
	}

	return nil
}
