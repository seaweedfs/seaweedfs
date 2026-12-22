package arangodb

import (
	"context"
	"fmt"

	"github.com/arangodb/go-driver"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
)

func (store *ArangodbStore) KvPut(ctx context.Context, key []byte, value []byte) (err error) {
	model := &Model{
		Key:       hashString(".kvstore." + string(key)),
		Directory: ".kvstore." + string(key),
		Meta:      bytesToArray(value),
	}

	exists, err := store.kvCollection.DocumentExists(ctx, model.Key)
	if err != nil {
		return fmt.Errorf("kv put: %w", err)
	}
	if exists {
		_, err = store.kvCollection.UpdateDocument(ctx, model.Key, model)
	} else {
		_, err = store.kvCollection.CreateDocument(ctx, model)
	}
	if err != nil {
		return fmt.Errorf("kv put: %w", err)
	}

	return nil
}
func (store *ArangodbStore) KvGet(ctx context.Context, key []byte) (value []byte, err error) {
	var model Model
	_, err = store.kvCollection.ReadDocument(ctx, hashString(".kvstore."+string(key)), &model)
	if driver.IsNotFound(err) {
		return nil, filer.ErrKvNotFound
	}
	if err != nil {
		glog.ErrorfCtx(ctx, "kv get: %s %v", string(key), err)
		return nil, err
	}
	return arrayToBytes(model.Meta), nil
}

func (store *ArangodbStore) KvBatchGet(ctx context.Context, keys [][]byte) (map[string][]byte, error) {
	values := make(map[string][]byte, len(keys))
	if len(keys) == 0 {
		return values, nil
	}
	docKeys := make([]string, len(keys))
	for i, key := range keys {
		docKeys[i] = hashString(".kvstore." + string(key))
	}
	models := make([]Model, len(keys))
	_, errs, err := store.kvCollection.ReadDocuments(ctx, docKeys, models)
	if err != nil {
		return nil, fmt.Errorf("kv batch get: %w", err)
	}
	for i, key := range keys {
		if i < len(errs) && errs[i] != nil {
			if driver.IsNotFound(errs[i]) {
				continue
			}
			return nil, fmt.Errorf("kv batch get: %w", errs[i])
		}
		values[string(key)] = arrayToBytes(models[i].Meta)
	}
	return values, nil
}

func (store *ArangodbStore) KvDelete(ctx context.Context, key []byte) (err error) {
	_, err = store.kvCollection.RemoveDocument(ctx, hashString(".kvstore."+string(key)))
	// deleting a key that is not there is not an error
	if err != nil && !driver.IsNotFound(err) {
		glog.ErrorfCtx(ctx, "kv del: %v", err)
		return fmt.Errorf("kv delete: %w", err)
	}
	return nil
}
