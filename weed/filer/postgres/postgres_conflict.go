package postgres

import (
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
)

// conflictLockTimeout bounds how long a write of a transaction that refuses
// conflicts waits for a row lock: a filer that stalls holding one must not
// hold up the other filers' writers of that row for as long.
const conflictLockTimeout = "10s"

// RefuseConflictsOnRequest has store refuse conflicts on request: at
// REPEATABLE READ, PostgreSQL refuses a write of a row that another transaction
// changed after the snapshot, or inserted, with a serialization failure; a
// plain INSERT (enableUpsert = false) of such a row fails as a duplicate key.
func RefuseConflictsOnRequest(store *abstract_sql.AbstractSqlStore) {
	store.ConflictErrorCallback = isTransactionConflict
	store.LockTimeoutQuery = "SET LOCAL lock_timeout = '" + conflictLockTimeout + "'"
}

// isTransactionConflict reports a statement refused for a concurrent
// transaction: a serialization failure, a deadlock, or a duplicate key, which
// such a transaction meets only inserting a row it found absent. Each rolls the
// transaction back, and running it again is the remedy.
func isTransactionConflict(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	switch pgErr.Code {
	case "40001", "40P01", "23505":
		return true
	}
	return false
}
