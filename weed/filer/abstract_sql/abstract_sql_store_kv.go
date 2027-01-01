package abstract_sql

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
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

var _ filer.InodeRowStore = (*AbstractSqlStore)(nil)

func (store *AbstractSqlStore) InodeRowBase(path util.FullPath) string {
	if bucket := bucketTableFor(path); store.SupportBucketTable && bucket != "" && path.IsUnder(util.FullPath(bucketBase(bucket))) {
		return bucketBase(bucket)
	}
	return ""
}

func (store *AbstractSqlStore) DropInodePointers(ctx context.Context, path util.FullPath, pointer []byte) error {
	db, bucket, _, err := store.getTxOrDB(ctx, path, true, false)
	if errors.Is(err, errNoTable) || errors.Is(err, errForeignTable) && ctx.Value("tx") == nil {
		return nil
	}
	if err != nil {
		return err
	}
	_, table := store.kvSql()
	sqlText, args := store.GetSqlDeleteInodePointers(table, bucket, pointer)
	_, err = db.ExecContext(ctx, sqlText, args...)
	return err
}

// The keys of the inode rows start with "i.": as kvRowKey splits them, their
// hash is in the one range and their directory in the other.
const (
	InodeRowMinHash = int64('i')<<56 | int64('.')<<48
	InodeRowMaxHash = InodeRowMinHash | 1<<48 - 1
	InodeRowMinDir  = "aS4"
	InodeRowEndDir  = "aS8"
)

// kvTableOf returns the table for key: the one of all records, or for an inode
// row the one of its bucket, see getTxOrDB.
func (store *AbstractSqlStore) kvTableOf(ctx context.Context, key []byte, isWrite bool) (SqlGenerator, string, error) {
	if path := filer.KvPath(ctx); filer.IsInodeRowKey(key) && store.InodeRowBase(path) != "" {
		_, table, _, err := store.getTxOrDB(ctx, path, false, isWrite)
		return store.SqlGenerator, table, err
	}
	gen, table := store.kvSql()
	return gen, table, nil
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

	gen, table, err := store.kvTableOf(ctx, key, true)
	if err != nil {
		return fmt.Errorf("kv put: %w", err)
	}
	if ctx.Value("tx") != nil && store.RefusesConflictsOnRequest() {
		// On PostgreSQL a refused insert aborts the transaction, leaving no
		// update to fall back to: update first, and insert the record no row
		// held.
		sqlText, args := gen.GetSqlUpdate(table, rowKey, value)
		res, err := db.ExecContext(ctx, sqlText, args...)
		if err != nil {
			return fmt.Errorf("kv update: %w", err)
		}
		if updated, err := res.RowsAffected(); err != nil || updated > 0 {
			return err
		}
		sqlText, args = gen.GetSqlInsert(table, rowKey, value)
		if res, err = db.ExecContext(ctx, sqlText, args...); err == nil {
			err = checkStored(ctx, db, gen, table, rowKey, res)
		}
		if err != nil {
			return fmt.Errorf("kv insert: %w", err)
		}
		return nil
	}
	sqlText, args := gen.GetSqlInsert(table, rowKey, value)
	res, insertErr := db.ExecContext(ctx, sqlText, args...)
	if insertErr == nil {
		if err := checkStored(ctx, db, gen, table, rowKey, res); err != nil {
			return fmt.Errorf("kv insert: %w", err)
		}
		return nil
	}
	if ctx.Value("tx") != nil && store.RetryableErrorCallback != nil && store.RetryableErrorCallback(insertErr) {
		// A deadlock has ended the transaction the update would run in: it would
		// commit on its own.
		return fmt.Errorf("kv insert: %w", insertErr)
	}

	// Whether the insert failed for a duplicate key is not read from the error,
	// which can be in a different language: the update tells.
	glog.V(1).InfofCtx(ctx, "kv insert falls back to update: %s", insertErr)

	sqlText, args = gen.GetSqlUpdate(table, rowKey, value)
	res, err = db.ExecContext(ctx, sqlText, args...)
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
	// No row has the key, so nothing is stored, unless the row held this value
	// already: MySQL does not count that one.
	if held, err := store.KvGet(ctx, key); err == nil && bytes.Equal(held, value) {
		return nil
	}
	return fmt.Errorf("kv insert: %w", insertErr)
}

func (store *AbstractSqlStore) KvGet(ctx context.Context, key []byte) (value []byte, err error) {

	db := store.kvDB(ctx)

	gen, table, err := store.kvTableOf(ctx, key, false)
	if errors.Is(err, errNoTable) {
		return nil, filer.ErrKvNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("kv get: %w", err)
	}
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

	gen, table, err := store.kvTableOf(ctx, key, false)
	if errors.Is(err, errNoTable) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("kv delete: %w", err)
	}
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
