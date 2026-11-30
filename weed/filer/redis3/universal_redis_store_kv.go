package redis3

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
	"github.com/seaweedfs/seaweedfs/weed/filer"
)

func (store *UniversalRedis3Store) KvPut(ctx context.Context, key []byte, value []byte) (err error) {

	_, err = store.Client.Set(ctx, store.getKey(string(key)), value, 0).Result()

	if err != nil {
		return fmt.Errorf("kv put: %w", err)
	}

	return nil
}

func (store *UniversalRedis3Store) KvGet(ctx context.Context, key []byte) (value []byte, err error) {

	data, err := store.Client.Get(ctx, store.getKey(string(key))).Result()

	if err == redis.Nil {
		return nil, filer.ErrKvNotFound
	}

	return []byte(data), err
}

// KvBatchGet sends the reads in one pipeline, which a cluster client splits
// by node, where MGET would fail across slots.
func (store *UniversalRedis3Store) KvBatchGet(ctx context.Context, keys [][]byte) (map[string][]byte, error) {
	cmds := make([]*redis.StringCmd, len(keys))
	_, err := store.Client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for i, key := range keys {
			cmds[i] = pipe.Get(ctx, store.getKey(string(key)))
		}
		return nil
	})
	if err != nil && err != redis.Nil {
		return nil, fmt.Errorf("kv batch get: %w", err)
	}
	values := make(map[string][]byte, len(keys))
	for i, cmd := range cmds {
		value, err := cmd.Bytes()
		if err == redis.Nil {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("kv batch get: %w", err)
		}
		values[string(keys[i])] = value
	}
	return values, nil
}

func (store *UniversalRedis3Store) KvDelete(ctx context.Context, key []byte) (err error) {

	_, err = store.Client.Del(ctx, store.getKey(string(key))).Result()

	if err != nil {
		return fmt.Errorf("kv delete: %w", err)
	}

	return nil
}
