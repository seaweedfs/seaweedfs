//go:build elastic

package elastic

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/filer"

	jsoniter "github.com/json-iterator/go"
	elastic "github.com/olivere/elastic/v7"
	"github.com/seaweedfs/seaweedfs/weed/glog"
)

func (store *ElasticStore) KvDelete(ctx context.Context, key []byte) (err error) {
	deleteResult, err := store.client.Delete().
		Index(indexKV).
		Type(indexType).
		Id(string(key)).
		Do(ctx)
	if err == nil {
		if deleteResult.Result == "deleted" || deleteResult.Result == "not_found" {
			return nil
		}
	}
	glog.ErrorfCtx(ctx, "delete key(id:%s) %v.", string(key), err)
	return fmt.Errorf("delete key %w", err)
}

func (store *ElasticStore) KvGet(ctx context.Context, key []byte) (value []byte, err error) {
	searchResult, err := store.client.Get().
		Index(indexKV).
		Type(indexType).
		Id(string(key)).
		Do(ctx)
	if elastic.IsNotFound(err) {
		return value, filer.ErrKvNotFound
	}
	if err != nil {
		glog.ErrorfCtx(ctx, "find key(%s),%v.", string(key), err)
		return value, err
	}
	if searchResult != nil && searchResult.Found {
		esEntry := &ESKVEntry{}
		if err := jsoniter.Unmarshal(searchResult.Source, esEntry); err != nil {
			return value, fmt.Errorf("decode key %q: %w", key, err)
		}
		return esEntry.Value, nil
	}
	return value, filer.ErrKvNotFound
}

// KvBatchGet runs the reads concurrently. A multi-get sends the ids in its
// JSON body, which does not carry a key that is not UTF-8 the way the URL of
// KvGet and KvPut does.
func (store *ElasticStore) KvBatchGet(ctx context.Context, keys [][]byte) (map[string][]byte, error) {
	return filer.KvGetEach(ctx, store.KvGet, keys, kvBatchGetConcurrency)
}

const kvBatchGetConcurrency = 16

func (store *ElasticStore) KvPut(ctx context.Context, key []byte, value []byte) (err error) {
	esEntry := &ESKVEntry{value}
	val, err := jsoniter.Marshal(esEntry)
	if err != nil {
		glog.ErrorfCtx(ctx, "insert key(%s) %v.", string(key), err)
		return fmt.Errorf("insert key %w", err)
	}
	_, err = store.client.Index().
		Index(indexKV).
		Type(indexType).
		Id(string(key)).
		BodyJson(string(val)).
		Do(ctx)
	if err != nil {
		return fmt.Errorf("kv put: %w", err)
	}
	return nil
}
