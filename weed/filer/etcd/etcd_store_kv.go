package etcd

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// KvPut has no request deadline, like InsertEntry: the filer stores a hard-linked
// file's chunk list here, so a timed-out Put that was saved would leave it
// pointing at chunks the upload handler deletes.
func (store *EtcdStore) KvPut(ctx context.Context, key []byte, value []byte) (err error) {

	_, err = store.client.Put(ctx, store.etcdKeyPrefix+string(key), string(value))

	if err != nil {
		return fmt.Errorf("kv put: %w", err)
	}

	return nil
}

func (store *EtcdStore) KvGet(ctx context.Context, key []byte) (value []byte, err error) {
	opCtx, cancel := store.withTimeout(ctx)
	defer cancel()

	resp, err := store.client.Get(opCtx, store.etcdKeyPrefix+string(key), atScanRevision(ctx)...)

	if err != nil {
		return nil, fmt.Errorf("kv get: %w", err)
	}

	if len(resp.Kvs) == 0 {
		return nil, filer.ErrKvNotFound
	}

	return resp.Kvs[0].Value, nil
}

// kvBatchGetSize keeps a transaction within etcd's default --max-txn-ops.
const kvBatchGetSize = 128

// KvBatchGet reads the keys with one read-only transaction per kvBatchGetSize.
func (store *EtcdStore) KvBatchGet(ctx context.Context, keys [][]byte) (map[string][]byte, error) {
	opCtx, cancel := store.withTimeout(ctx)
	defer cancel()

	values := make(map[string][]byte, len(keys))
	for start := 0; start < len(keys); start += kvBatchGetSize {
		batch := keys[start:min(start+kvBatchGetSize, len(keys))]
		ops := make([]clientv3.Op, len(batch))
		for i, key := range batch {
			ops[i] = clientv3.OpGet(store.etcdKeyPrefix+string(key), atScanRevision(ctx)...)
		}
		resp, err := store.client.Txn(opCtx).Then(ops...).Commit()
		if err != nil {
			return nil, fmt.Errorf("kv batch get: %w", err)
		}
		for i, r := range resp.Responses {
			if kvs := r.GetResponseRange().GetKvs(); len(kvs) > 0 {
				values[string(batch[i])] = kvs[0].Value
			}
		}
	}
	return values, nil
}

func (store *EtcdStore) KvDelete(ctx context.Context, key []byte) (err error) {
	opCtx, cancel := store.withTimeout(ctx)
	defer cancel()

	_, err = store.client.Delete(opCtx, store.etcdKeyPrefix+string(key))

	if err != nil {
		return fmt.Errorf("kv delete: %w", err)
	}

	return nil
}
