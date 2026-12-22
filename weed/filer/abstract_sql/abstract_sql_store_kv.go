package abstract_sql

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Key-value reads run outside the listing pool: a listing calls KvGet from
// inside its own callback, still holding the connection its rows are on.
func (store *AbstractSqlStore) kvDB(ctx context.Context) TxOrDB {
	if tx, ok := ctx.Value("tx").(*sql.Tx); ok {
		return store.txOf(ctx, tx)
	}
	if store.KvDB != nil {
		return store.KvDB
	}
	return store.DB
}

func (store *AbstractSqlStore) kvSql() (SqlGenerator, string) {
	if store.KvSqlGenerator != nil {
		return store.KvSqlGenerator, store.KvTable
	}
	return store.SqlGenerator, DEFAULT_TABLE
}

func (store *AbstractSqlStore) KvPut(ctx context.Context, key []byte, value []byte) (err error) {

	db := store.kvDB(ctx)

	rowKey := kvRowKey(key)

	gen, table := store.kvSql()
	if ctx.Value(conflictRefusingTxKey{}) != nil {
		// A refused insert aborts the transaction, leaving no update to fall
		// back to: update first, and insert the record no row held.
		sqlText, args := gen.GetSqlUpdate(table, rowKey, value)
		res, err := db.ExecContext(ctx, sqlText, args...)
		if err != nil {
			return fmt.Errorf("kv update: %w", err)
		}
		if updated, err := res.RowsAffected(); err != nil || updated > 0 {
			return err
		}
		sqlText, args = gen.GetSqlInsert(table, rowKey, value)
		if _, err := db.ExecContext(ctx, sqlText, args...); err != nil {
			return fmt.Errorf("kv insert: %w", err)
		}
		return nil
	}
	put := func() error {
		sqlText, args := gen.GetSqlInsert(table, rowKey, value)
		_, insertErr := db.ExecContext(ctx, sqlText, args...)
		if insertErr == nil {
			return nil
		}
		if store.RetryableErrorCallback != nil && store.RetryableErrorCallback(insertErr) {
			// Not a duplicate key, and a deadlock has ended the transaction the
			// update would run in.
			return fmt.Errorf("kv insert: %w", insertErr)
		}

		// Whether the insert failed for a duplicate key is not read from the
		// error, which can be in a different language: the update tells.
		glog.V(1).InfofCtx(ctx, "kv insert falls back to update: %s", insertErr)

		sqlText, args = gen.GetSqlUpdate(table, rowKey, value)
		res, err := db.ExecContext(ctx, sqlText, args...)
		if err != nil {
			return fmt.Errorf("kv upsert: %w", err)
		}
		updated, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("kv upsert no rows affected: %s", err)
		}
		if updated > 0 {
			return nil
		}
		// No row has the key, so nothing is stored, unless the row held this
		// value already: MySQL does not count that one.
		if held, err := store.KvGet(ctx, key); err == nil && bytes.Equal(held, value) {
			return nil
		}
		return fmt.Errorf("kv insert: %w", insertErr)
	}

	if store.RetryableErrorCallback != nil && ctx.Value("tx") == nil {
		return util.RetryUntil("KvPut", put, store.RetryableErrorCallback)
	}
	return put()
}

func (store *AbstractSqlStore) KvGet(ctx context.Context, key []byte) (value []byte, err error) {

	db := store.kvDB(ctx)

	gen, table := store.kvSql()
	sqlText, args := gen.GetSqlFind(table, kvRowKey(key))
	row := db.QueryRowContext(ctx, sqlText, args...)

	err = row.Scan(&value)

	if err == sql.ErrNoRows {
		return nil, filer.ErrKvNotFound
	}

	if err != nil {
		return nil, fmt.Errorf("kv get: %w", err)
	}

	return
}

// kvBatchGetSize bounds the keys of one query, well under the bind parameter
// limit of every SQL store.
const kvBatchGetSize = 256

func (store *AbstractSqlStore) KvBatchGet(ctx context.Context, keys [][]byte) (map[string][]byte, error) {
	db := store.kvDB(ctx)
	gen, table := store.kvSql()
	values := make(map[string][]byte, len(keys))
	for start := 0; start < len(keys); start += kvBatchGetSize {
		batch := keys[start:min(start+kvBatchGetSize, len(keys))]
		type row struct{ name, directory string }
		asked := make(map[row][]string, len(batch))
		rowKeys := make([]RowKey, 0, len(batch))
		for _, key := range batch {
			rowKey := kvRowKey(key)
			r := row{rowKey.Name, rowKey.Directory}
			asked[r] = append(asked[r], string(key))
			rowKeys = append(rowKeys, rowKey)
		}
		if err := func() error {
			sqlText, args := gen.GetSqlFindBatch(table, rowKeys)
			rows, err := db.QueryContext(ctx, sqlText, args...)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var r row
				var value []byte
				if err := rows.Scan(&r.name, &r.directory, &value); err != nil {
					return err
				}
				for _, key := range asked[r] {
					values[key] = value
				}
			}
			return rows.Err()
		}(); err != nil {
			return nil, fmt.Errorf("kv batch get: %w", err)
		}
	}
	return values, nil
}

func (store *AbstractSqlStore) KvDelete(ctx context.Context, key []byte) (err error) {

	db := store.kvDB(ctx)

	gen, table := store.kvSql()
	sqlText, args := gen.GetSqlDelete(table, kvRowKey(key))
	res, err := db.ExecContext(ctx, sqlText, args...)
	if err != nil {
		return fmt.Errorf("kv delete: %w", err)
	}

	_, err = res.RowsAffected()
	if err != nil {
		return fmt.Errorf("kv delete no rows affected: %s", err)
	}

	return nil

}

func kvRowKey(key []byte) RowKey {
	dirStr, dirHash, name := GenDirAndName(key)
	return RowKey{DirHash: dirHash, Name: name, Directory: dirStr}
}

func GenDirAndName(key []byte) (dirStr string, dirHash int64, name string) {
	for len(key) < 8 {
		key = append(key, 0)
	}

	dirHash = int64(util.BytesToUint64(key[:8]))
	dirStr = base64.StdEncoding.EncodeToString(key[:8])
	name = base64.StdEncoding.EncodeToString(key[8:])

	return
}
