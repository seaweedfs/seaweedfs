package postgres

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
)

func TestTransactionConflicts(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{&pgconn.PgError{Code: "40001"}, true}, // serialization_failure
		{&pgconn.PgError{Code: "40P01"}, true}, // deadlock_detected
		{fmt.Errorf("update /dir/f: %w", &pgconn.PgError{Code: "40001"}), true},
		{&pgconn.PgError{Code: "23505"}, true},  // unique_violation: a plain INSERT of a row added meanwhile
		{&pgconn.PgError{Code: "55P03"}, false}, // lock_not_available: the wait timed out
		{&pgconn.PgError{Code: "25P02"}, false}, // in_failed_sql_transaction
		{errors.New("unexpected EOF"), false},
	} {
		if got := isTransactionConflict(tc.err); got != tc.want {
			t.Errorf("isTransactionConflict(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

func TestRefuseConflictsOnRequestBoundsLockWaits(t *testing.T) {
	store := &abstract_sql.AbstractSqlStore{}
	RefuseConflictsOnRequest(store)
	if !store.RefusesConflictsOnRequest() {
		t.Fatal("RefusesConflictsOnRequest = false")
	}
	if want := "SET LOCAL lock_timeout = '10s'"; store.LockTimeoutQuery != want {
		t.Fatalf("LockTimeoutQuery = %q, want %q", store.LockTimeoutQuery, want)
	}
}
