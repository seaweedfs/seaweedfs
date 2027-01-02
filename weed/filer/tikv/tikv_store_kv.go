//go:build tikv

package tikv

import (
	"context"
	"math"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/tikv/client-go/v2/txnkv"
)

func (store *TikvStore) KvPut(ctx context.Context, key []byte, value []byte) error {
	return store.runTxn(ctx, func(txn *txnkv.KVTxn) error {
		return txn.Set(key, value)
	})
}

func (store *TikvStore) KvGet(ctx context.Context, key []byte) ([]byte, error) {
	data, err := store.get(ctx, key)
	if isNotExists(err) {
		return nil, filer.ErrKvNotFound
	}
	return data, err
}

// KvBatchGet reads the keys with one request for each region they are in.
func (store *TikvStore) KvBatchGet(ctx context.Context, keys [][]byte) (map[string][]byte, error) {
	if _, inTransaction := ctx.Value("tx").(*txnkv.KVTxn); !inTransaction {
		if ts := readTs(ctx); ts != math.MaxUint64 {
			return store.client.GetSnapshot(ts).BatchGet(ctx, keys)
		}
	}
	tw, err := store.getTxn(ctx)
	if err != nil {
		return nil, err
	}
	var values map[string][]byte
	err = tw.RunInTxn(ctx, func(txn *txnkv.KVTxn) error {
		var err error
		values, err = txn.BatchGet(ctx, keys)
		return err
	})
	return values, err
}

func (store *TikvStore) KvDelete(ctx context.Context, key []byte) error {
	return store.runTxn(ctx, func(txn *txnkv.KVTxn) error {
		return txn.Delete(key)
	})
}
