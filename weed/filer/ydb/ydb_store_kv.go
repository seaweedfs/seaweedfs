//go:build ydb

package ydb

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/ydb-platform/ydb-go-sdk/v3/table"
	"github.com/ydb-platform/ydb-go-sdk/v3/table/types"
)

// The calls below wrap an error with %w, or the client does not recognize it as
// one of YDB's and does not retry it.

func (store *YdbStore) KvPut(ctx context.Context, key []byte, value []byte) (err error) {
	dirStr, dirHash, name := abstract_sql.GenDirAndName(key)
	fileMeta := FileMeta{dirHash, name, dirStr, value}
	if _, err = store.runQuery(ctx, withPragma(&store.tablePathPrefix, upsertQuery), fileMeta.queryParameters(0), rwQC); err != nil {
		return fmt.Errorf("kv put execute %s: %w", util.NewFullPath(dirStr, name).Name(), err)
	}
	return nil
}

func (store *YdbStore) KvGet(ctx context.Context, key []byte) (value []byte, err error) {
	dirStr, dirHash, name := abstract_sql.GenDirAndName(key)
	rows, err := store.runQuery(ctx, withPragma(&store.tablePathPrefix, findQuery), table.NewQueryParameters(
		table.ValueParam("$dir_hash", types.Int64Value(dirHash)),
		table.ValueParam("$directory", types.UTF8Value(dirStr)),
		table.ValueParam("$name", types.UTF8Value(name))), roQC)
	if err != nil {
		return nil, fmt.Errorf("kv get execute %s: %w", util.NewFullPath(dirStr, name).Name(), err)
	}
	if len(rows) == 0 {
		return nil, filer.ErrKvNotFound
	}
	if err = rows[0].Scan(&value); err != nil {
		return nil, fmt.Errorf("scan %s : %v", util.NewFullPath(dirStr, name).Name(), err)
	}
	return value, nil
}

// kvBatchGetSize bounds the keys of one query.
const kvBatchGetSize = 256

func (store *YdbStore) KvBatchGet(ctx context.Context, keys [][]byte) (map[string][]byte, error) {
	values := make(map[string][]byte, len(keys))
	for start := 0; start < len(keys); start += kvBatchGetSize {
		batch := keys[start:min(start+kvBatchGetSize, len(keys))]
		asked := make(map[[2]string][]string, len(batch))
		tuples := make([]types.Value, len(batch))
		for i, key := range batch {
			dirStr, dirHash, name := abstract_sql.GenDirAndName(key)
			pair := [2]string{dirStr, name}
			asked[pair] = append(asked[pair], string(key))
			tuples[i] = types.TupleValue(types.Int64Value(dirHash), types.UTF8Value(dirStr), types.UTF8Value(name))
		}
		rows, err := store.runQuery(ctx, withPragma(&store.tablePathPrefix, findBatchQuery),
			table.NewQueryParameters(table.ValueParam("$keys", types.ListValue(tuples...))), roQC)
		if err != nil {
			return nil, fmt.Errorf("kv batch get execute: %w", err)
		}
		for _, row := range rows {
			var dirStr, name string
			var value []byte
			if err := row.Scan(&dirStr, &name, &value); err != nil {
				return nil, fmt.Errorf("kv batch get scan: %v", err)
			}
			for _, key := range asked[[2]string{dirStr, name}] {
				values[key] = value
			}
		}
	}
	return values, nil
}

func (store *YdbStore) KvDelete(ctx context.Context, key []byte) (err error) {
	dirStr, dirHash, name := abstract_sql.GenDirAndName(key)
	if _, err = store.runQuery(ctx, withPragma(&store.tablePathPrefix, deleteQuery), table.NewQueryParameters(
		table.ValueParam("$dir_hash", types.Int64Value(dirHash)),
		table.ValueParam("$directory", types.UTF8Value(dirStr)),
		table.ValueParam("$name", types.UTF8Value(name))), rwQC); err != nil {
		return fmt.Errorf("kv delete %s: %w", util.NewFullPath(dirStr, name).Name(), err)
	}
	return nil
}
