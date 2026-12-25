package abstract_sql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
)

// conflictDriver records the isolation level each transaction begins at and
// the statements run, failing a statement that starts with a key of fail with
// its error, and every commit with commitErr. A statement that starts with a
// key of affected changes that many rows, any other one row.
type conflictDriver struct {
	mu         sync.Mutex
	isolations []sql.IsolationLevel
	statements []string
	fail       map[string]error
	affected   map[string]int64
	commitErr  error
}

func (d *conflictDriver) Connect(context.Context) (driver.Conn, error) {
	return &conflictConn{d: d}, nil
}
func (d *conflictDriver) Driver() driver.Driver { return nil }

func (d *conflictDriver) record() (isolations []sql.IsolationLevel, statements []string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.isolations), slices.Clone(d.statements)
}

type conflictConn struct{ d *conflictDriver }

func (c *conflictConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (c *conflictConn) Close() error                        { return nil }
func (c *conflictConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}
func (c *conflictConn) BeginTx(_ context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.d.mu.Lock()
	defer c.d.mu.Unlock()
	c.d.isolations = append(c.d.isolations, sql.IsolationLevel(opts.Isolation))
	return c, nil
}
func (c *conflictConn) Commit() error   { return c.d.commitErr }
func (c *conflictConn) Rollback() error { return nil }
func (c *conflictConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.d.mu.Lock()
	defer c.d.mu.Unlock()
	c.d.statements = append(c.d.statements, query)
	for prefix, err := range c.d.fail {
		if strings.HasPrefix(query, prefix) {
			return nil, err
		}
	}
	for prefix, n := range c.d.affected {
		if strings.HasPrefix(query, prefix) {
			return driver.RowsAffected(n), nil
		}
	}
	return driver.RowsAffected(1), nil
}

var errSerialization = errors.New("could not serialize access due to concurrent update")

type conflictGen struct{ writeGen }

func (conflictGen) GetSqlUpdate(string, RowKey, []byte) (string, []interface{}) {
	return "UPDATE entry", nil
}

func conflictRefusingStore(d *conflictDriver) *AbstractSqlStore {
	return &AbstractSqlStore{
		SqlGenerator:          conflictGen{},
		DB:                    sql.OpenDB(d),
		ConflictErrorCallback: func(err error) bool { return errors.Is(err, errSerialization) },
		LockTimeoutQuery:      "SET LOCAL lock_timeout = '10s'",
	}
}

// A transaction that asks to refuse conflicts runs at REPEATABLE READ with its
// lock waits bounded, and a write or commit the database refused for a
// concurrent transaction fails with filer.ErrTransactionConflict.
func TestTransactionThatAsksRefusesConflicts(t *testing.T) {
	d := &conflictDriver{
		fail:      map[string]error{"INSERT": errSerialization, "UPDATE": errSerialization, "DELETE": errSerialization},
		commitErr: errSerialization,
	}
	store := conflictRefusingStore(d)
	defer store.DB.Close()
	if !store.RefusesConflictsOnRequest() {
		t.Fatal("RefusesConflictsOnRequest = false")
	}

	ctx, err := store.BeginTransaction(filer.WithConflictsRefused(context.Background()))
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	for _, write := range []struct {
		name string
		run  func() error
	}{
		{"InsertEntry", func() error { return store.InsertEntry(ctx, &filer.Entry{FullPath: "/dir/f"}) }},
		{"UpdateEntry", func() error { return store.UpdateEntry(ctx, &filer.Entry{FullPath: "/dir/f"}) }},
		{"DeleteEntry", func() error { return store.DeleteEntry(ctx, "/dir/f") }},
		{"KvPut", func() error { return store.KvPut(ctx, []byte("hard-link-id"), []byte("record")) }},
		{"KvDelete", func() error { return store.KvDelete(ctx, []byte("hard-link-id")) }},
		{"CommitTransaction", func() error { return store.CommitTransaction(ctx) }},
	} {
		if err := write.run(); !errors.Is(err, filer.ErrTransactionConflict) || !errors.Is(err, errSerialization) {
			t.Errorf("%s: %v, want a transaction conflict wrapping the database's error", write.name, err)
		}
	}

	isolations, statements := d.record()
	if want := []sql.IsolationLevel{sql.LevelRepeatableRead}; !slices.Equal(isolations, want) {
		t.Errorf("transactions began at %v, want %v", isolations, want)
	}
	want := []string{"SET LOCAL lock_timeout = '10s'", "INSERT entry", "UPDATE entry", "DELETE entry", "UPDATE entry", "DELETE entry"}
	if !slices.Equal(statements, want) {
		t.Errorf("statements %q, want %q", statements, want)
	}
}

// A refused write aborts the transaction: what fails after it, the commit too,
// fails for the conflict even when the caller went on past the refusal, while
// a transaction with no refused write keeps the database's errors.
func TestRefusedWriteFailsTheRestOfItsTransactionAsAConflict(t *testing.T) {
	aborted := errors.New("current transaction is aborted, commands ignored until end of transaction block")
	rolledBack := errors.New("commit unexpectedly resulted in rollback")
	for _, refused := range []bool{false, true} {
		d := &conflictDriver{fail: map[string]error{"INSERT": errSerialization, "UPDATE": aborted}, commitErr: rolledBack}
		store := conflictRefusingStore(d)
		ctx, err := store.BeginTransaction(filer.WithConflictsRefused(context.Background()))
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		if refused {
			if err := store.InsertEntry(ctx, &filer.Entry{FullPath: "/dir/f"}); !errors.Is(err, filer.ErrTransactionConflict) {
				t.Fatalf("InsertEntry: %v, want a transaction conflict", err)
			}
		}
		updateErr := store.UpdateEntry(ctx, &filer.Entry{FullPath: "/dir/g"})
		commitErr := store.CommitTransaction(ctx)
		for name, err := range map[string]error{"UpdateEntry": updateErr, "CommitTransaction": commitErr} {
			if errors.Is(err, filer.ErrTransactionConflict) != refused || err == nil {
				t.Errorf("refused %v: %s: %v, want a transaction conflict %v", refused, name, err, refused)
			}
		}
		store.DB.Close()
	}
}

// A refused insert would abort a PostgreSQL transaction, so a key-value write
// in one updates the record a row holds, and inserts only the one no row holds.
func TestKvPutInATransactionUpdatesBeforeItInserts(t *testing.T) {
	for _, tc := range []struct{ asks, held bool }{{true, true}, {true, false}, {false, true}, {false, false}} {
		held := tc.held
		d := &conflictDriver{}
		if !held {
			d.affected = map[string]int64{"UPDATE": 0}
		}
		store := conflictRefusingStore(d)
		ctx := context.Background()
		var want []string
		if tc.asks {
			ctx = filer.WithConflictsRefused(ctx)
			want = append(want, "SET LOCAL lock_timeout = '10s'")
		}
		ctx, err := store.BeginTransaction(ctx)
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		if err := store.KvPut(ctx, []byte("hard-link-id"), []byte("record")); err != nil {
			t.Fatalf("%+v: KvPut: %v", tc, err)
		}
		store.RollbackTransaction(ctx)
		store.DB.Close()

		_, statements := d.record()
		want = append(want, "UPDATE entry")
		if !held {
			want = append(want, "INSERT entry")
		}
		if !slices.Equal(statements, want) {
			t.Errorf("%+v: statements %q, want %q", tc, statements, want)
		}
	}
}

// The store's other transactions keep READ COMMITTED and the database's errors.
func TestTransactionThatDoesNotAskKeepsItsErrors(t *testing.T) {
	d := &conflictDriver{fail: map[string]error{"INSERT": errSerialization}, commitErr: errSerialization}
	store := conflictRefusingStore(d)
	defer store.DB.Close()

	ctx, err := store.BeginTransaction(context.Background())
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if err := store.InsertEntry(ctx, &filer.Entry{FullPath: "/dir/f"}); errors.Is(err, filer.ErrTransactionConflict) || !errors.Is(err, errSerialization) {
		t.Errorf("InsertEntry: %v, want the database's error alone", err)
	}
	if err := store.CommitTransaction(ctx); errors.Is(err, filer.ErrTransactionConflict) || !errors.Is(err, errSerialization) {
		t.Errorf("CommitTransaction: %v, want the database's error alone", err)
	}

	isolations, statements := d.record()
	if want := []sql.IsolationLevel{sql.LevelReadCommitted}; !slices.Equal(isolations, want) {
		t.Errorf("transactions began at %v, want %v", isolations, want)
	}
	if want := []string{"INSERT entry"}; !slices.Equal(statements, want) {
		t.Errorf("statements %q, want %q", statements, want)
	}
}

// A store that knows no conflict errors refuses nothing, asked or not.
func TestStoreWithoutConflictErrorsRefusesNothing(t *testing.T) {
	d := &conflictDriver{}
	store := &AbstractSqlStore{SqlGenerator: conflictGen{}, DB: sql.OpenDB(d)}
	defer store.DB.Close()
	if store.RefusesConflictsOnRequest() {
		t.Fatal("RefusesConflictsOnRequest = true")
	}

	ctx, err := store.BeginTransaction(filer.WithConflictsRefused(context.Background()))
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	store.RollbackTransaction(ctx)

	isolations, statements := d.record()
	if want := []sql.IsolationLevel{sql.LevelReadCommitted}; !slices.Equal(isolations, want) || len(statements) != 0 {
		t.Errorf("transactions began at %v with statements %q, want %v and none", isolations, statements, want)
	}
}

// A transaction that cannot bound its lock waits does not begin.
func TestTransactionThatAsksFailsWithoutItsLockTimeout(t *testing.T) {
	refused := errors.New("unrecognized configuration parameter")
	d := &conflictDriver{fail: map[string]error{"SET LOCAL": refused}}
	store := conflictRefusingStore(d)
	defer store.DB.Close()

	if _, err := store.BeginTransaction(filer.WithConflictsRefused(context.Background())); !errors.Is(err, refused) {
		t.Fatalf("BeginTransaction: %v, want the lock timeout's error", err)
	}
}

// A listing in a transaction that refuses conflicts still hands its entries
// over after its rows close, so the callback can read a hard link on the
// transaction's one connection.
func TestListDirectoryEntriesInATransactionThatRefusesConflicts(t *testing.T) {
	meta, err := (&filer.Entry{}).EncodeAttributesAndChunks()
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(busyDriver{
		"SELECT name, meta": {{"a.txt", meta}, {"b.txt", meta}},
		"SELECT meta":       {{[]byte("record")}},
	})
	defer db.Close()

	store := &AbstractSqlStore{SqlGenerator: findGen{}, DB: db, ConflictErrorCallback: func(error) bool { return false }}
	ctx, err := store.BeginTransaction(filer.WithConflictsRefused(context.Background()))
	if err != nil {
		t.Fatal(err)
	}
	defer store.RollbackTransaction(ctx)

	var listed []string
	_, err = store.ListDirectoryEntries(ctx, "/dir", "", true, 100, func(entry *filer.Entry) (bool, error) {
		listed = append(listed, entry.Name())
		_, err := store.KvGet(ctx, []byte("hard-link-id"))
		return true, err
	})
	if err != nil {
		t.Fatalf("ListDirectoryEntries: %v", err)
	}
	if want := []string{"a.txt", "b.txt"}; !slices.Equal(listed, want) {
		t.Errorf("listed %v, want %v", listed, want)
	}
}

// PostgreSQL's duplicate key, which a plain INSERT (no upsert) of a stored
// entry meets, falls back to the update. In a transaction it has aborted it.
func TestInsertEntryOfAStoredEntryOnPostgresUpdates(t *testing.T) {
	duplicate := errors.New(`ERROR: duplicate key value violates unique constraint "filemeta_pkey" (SQLSTATE 23505)`)
	for _, inTx := range []bool{false, true} {
		d := &conflictDriver{fail: map[string]error{"INSERT": duplicate}}
		store := conflictRefusingStore(d)
		ctx := context.Background()
		if inTx {
			var err error
			if ctx, err = store.BeginTransaction(ctx); err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
		}
		err := store.InsertEntry(ctx, &filer.Entry{FullPath: "/dir/f"})
		if inTx != errors.Is(err, duplicate) || !inTx && err != nil {
			t.Errorf("in a transaction %v: InsertEntry: %v", inTx, err)
		}
		store.RollbackTransaction(ctx)
		store.DB.Close()

		want := []string{"INSERT entry", "UPDATE entry"}
		if inTx {
			want = want[:1]
		}
		if _, statements := d.record(); !slices.Equal(statements, want) {
			t.Errorf("in a transaction %v: statements %q, want %q", inTx, statements, want)
		}
	}
}
