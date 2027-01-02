package abstract_sql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// The bucket owner index lives at /buckets/.system/owners/<owner>/<bucket>.
// .system is an internal folder, not an S3 bucket, so getTxOrDB must route it
// to the default table rather than reject it as an invalid bucket name.
func TestGetTxOrDBInternalSystemFolder(t *testing.T) {
	store := &AbstractSqlStore{SupportBucketTable: true}
	ctx := context.Background()

	cases := []struct {
		path          string
		isForChildren bool
	}{
		{"/buckets/.system/owners", false},
		{"/buckets/.system/owners/foo/bucket1", false},
		{"/buckets/.system/owners/foo", true},
	}
	for _, c := range cases {
		_, bucket, shortPath, err := store.getTxOrDB(ctx, util.FullPath(c.path), c.isForChildren, true)
		if err != nil {
			t.Errorf("getTxOrDB(%s): unexpected error: %v", c.path, err)
		}
		if bucket != DEFAULT_TABLE {
			t.Errorf("getTxOrDB(%s): bucket = %q, want %q", c.path, bucket, DEFAULT_TABLE)
		}
		if string(shortPath) != c.path {
			t.Errorf("getTxOrDB(%s): shortPath = %q, want %q", c.path, shortPath, c.path)
		}
	}
}

func TestGetTxOrDBRealBucket(t *testing.T) {
	store := &AbstractSqlStore{SupportBucketTable: true, dbs: map[string]bool{"mybucket": true}}
	ctx := context.Background()

	_, bucket, shortPath, err := store.getTxOrDB(ctx, util.FullPath("/buckets/mybucket/dir/file.txt"), false, true)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if bucket != "mybucket" {
		t.Errorf("bucket = %q, want mybucket", bucket)
	}
	if string(shortPath) != "/dir/file.txt" {
		t.Errorf("shortPath = %q, want /dir/file.txt", shortPath)
	}
}

func TestLikePattern(t *testing.T) {
	cases := []struct {
		prefix, want string
	}{
		{"", "%"},
		{"plain", "plain%"},
		{"call_03_KNl", "call!_03!_KNl%"},
		{"100%", "100!%%"},
		{"a!b", "a!!b%"},
		{`a\b`, `a\b%`},
	}
	for _, c := range cases {
		if got := LikePattern(c.prefix); got != c.want {
			t.Errorf("LikePattern(%q) = %q, want %q", c.prefix, got, c.want)
		}
	}
}

func TestSplitPoolForKv(t *testing.T) {
	cases := []struct {
		maxOpen, mainOpen, kvOpen int
	}{
		{0, 0, 0},   // unbounded: nothing waits, one pool is enough
		{-1, -1, 0}, // same, however the operator spelled it
		{50, 42, 8},
		{16, 12, 4},
		{4, 3, 1},
		{2, 1, 1},
		{1, 1, 1}, // a listing needs two, so a cap of 1 has to become 2
	}
	for _, c := range cases {
		mainOpen, kvOpen := splitPoolForKv(c.maxOpen)
		if mainOpen != c.mainOpen || kvOpen != c.kvOpen {
			t.Errorf("splitPoolForKv(%d) = %d, %d, want %d, %d", c.maxOpen, mainOpen, kvOpen, c.mainOpen, c.kvOpen)
		}
	}
}

type recordingDDLGen struct {
	SqlGenerator
	calls []string
}

func (g *recordingDDLGen) GetSqlCreateTable(tableName string) string {
	g.calls = append(g.calls, "create "+tableName)
	return "CREATE TABLE " + tableName
}

func (g *recordingDDLGen) GetSqlDropTable(tableName string) string {
	g.calls = append(g.calls, "drop "+tableName)
	return "DROP"
}

func (g *recordingDDLGen) GetSqlListExclusive(tableName string, _, _, _ string, _ int64) (string, []interface{}) {
	return "SELECT meta FROM " + tableName, nil
}

func TestBucketHooksSkipInvalidBucketNames(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectExec("CREATE TABLE mybucket").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("SELECT meta FROM mybucket").WillReturnRows(sqlmock.NewRows([]string{"meta"}))
	mock.ExpectQuery("SELECT meta FROM mybucket").WillReturnRows(sqlmock.NewRows([]string{"meta"}))
	mock.ExpectExec("DROP").WillReturnResult(sqlmock.NewResult(0, 0))

	gen := &recordingDDLGen{}
	store := &AbstractSqlStore{SqlGenerator: gen, DB: db, SupportBucketTable: true}

	for _, name := range []string{
		`.x01" (a int);CREATE TABLE pwned(flag text);--`,
		`.z01","marker`,
		`b01" (a int); DROP TABLE filemeta; --`,
		DEFAULT_TABLE,
		".system",
		"",
	} {
		store.OnBucketCreation(name)
		store.OnBucketDeletion(name)
	}
	store.OnBucketCreation("mybucket")
	store.OnBucketDeletion("mybucket")

	if want := []string{"create mybucket", "drop mybucket"}; !reflect.DeepEqual(gen.calls, want) {
		t.Errorf("DDL calls = %q, want %q", gen.calls, want)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

// A folder of /buckets whose name cannot be a bucket is empty: it does not stop a
// walk over the buckets, and can be deleted. Nothing can be written into it.
func TestFolderThatCannotBeABucketIsEmpty(t *testing.T) {
	db, mock, err := sqlmock.New() // refuses every query
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store := &AbstractSqlStore{DB: db, SupportBucketTable: true}
	ctx := context.Background()

	for _, dir := range []util.FullPath{"/buckets/" + DEFAULT_TABLE, "/buckets/My_Folder", "/buckets/My_Folder/sub"} {
		if last, err := store.ListDirectoryEntries(ctx, dir, "", true, 10, nil); last != "" || err != nil {
			t.Errorf("list %s: %q, %v", dir, last, err)
		}
		if err := store.DeleteFolderChildren(ctx, dir); err != nil {
			t.Errorf("delete the children of %s: %v", dir, err)
		}
		if err := store.DropInodePointers(ctx, dir, nil); err != nil {
			t.Errorf("drop the inode pointers of %s: %v", dir, err)
		}
		if _, err := store.FindEntry(ctx, dir+"/a"); !errors.Is(err, filer_pb.ErrNotFound) {
			t.Errorf("find %s/a: %v", dir, err)
		}
		if err := store.DeleteEntry(ctx, dir+"/a"); err != nil {
			t.Errorf("delete %s/a: %v", dir, err)
		}
		if err := store.InsertEntry(ctx, &filer.Entry{FullPath: dir + "/a"}); !errors.Is(err, ErrInvalidBucketName) {
			t.Errorf("insert %s/a: %v, want %v", dir, err, ErrInvalidBucketName)
		}
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

// A bucket's table is dropped only if it holds entries: not one that lacks
// their columns, and not while the database cannot tell.
func TestDeleteTableChecksWhatItDrops(t *testing.T) {
	lost := errors.New("connection lost")
	for _, tc := range []struct {
		name  string
		find  error // what a query for an entry says
		drops bool
		want  error
	}{
		{"own table", nil, true, nil},
		{"no table", errors.New("no such table: policies"), false, nil},
		{"table of something else", errors.New("no such column: dirhash"), false, nil},
		{"lost connection", lost, false, lost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if query := mock.ExpectQuery("SELECT meta FROM policies"); tc.find != nil {
				query.WillReturnError(tc.find)
			} else {
				query.WillReturnRows(sqlmock.NewRows([]string{"meta"}))
			}
			if tc.drops {
				mock.ExpectExec("DROP").WillReturnResult(sqlmock.NewResult(0, 0))
			}
			store := &AbstractSqlStore{SqlGenerator: &recordingDDLGen{}, DB: db, SupportBucketTable: true}
			if err := store.deleteTable(context.Background(), "policies"); !errors.Is(err, tc.want) {
				t.Errorf("deleteTable = %v, want %v", err, tc.want)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Error(err)
			}
		})
	}
}

// Without DDL the tables are made by hand, and the first use checks that one
// holds entries.
func TestForeignTableIsRefusedWithoutDDL(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	store := &AbstractSqlStore{SqlGenerator: &recordingDDLGen{}, DB: db, SupportBucketTable: true, SkipDDL: true}
	uses := func(ctx context.Context, bucket string) error {
		_, _, _, err := store.getTxOrDB(ctx, util.FullPath("/buckets/"+bucket+"/a.jpg"), false, true)
		return err
	}
	entries := func() *sqlmock.Rows { return sqlmock.NewRows([]string{"meta"}) }

	mock.ExpectQuery("SELECT meta FROM photos").WillReturnRows(entries())
	mock.ExpectQuery("SELECT meta FROM policies").WillReturnError(errors.New("no such column: meta"))
	if err := uses(ctx, "photos"); err != nil {
		t.Errorf("own table: %v", err)
	}
	store.OnBucketCreation("policies")
	if err := uses(ctx, "policies"); !errors.Is(err, errForeignTable) {
		t.Errorf("foreign table: %v, want %v", err, errForeignTable)
	}

	// A transaction may hold the last connection while another request waits
	// for one to check its table.
	db.SetMaxOpenConns(1)
	mock.ExpectBegin()
	txCtx, err := store.BeginTransaction(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waiting := make(chan error, 1)
	go func() { waiting <- uses(ctx, "waiting") }()
	for db.Stats().WaitCount == 0 {
		if ctx.Err() != nil {
			t.Fatal("the other request does not wait for a connection")
		}
		time.Sleep(time.Millisecond)
	}
	mock.ExpectQuery("SELECT meta FROM held").WillReturnRows(entries())
	if err := uses(txCtx, "held"); err != nil {
		t.Errorf("in the transaction: %v", err)
	}
	mock.ExpectQuery("SELECT meta FROM policies").WillReturnError(errors.New("no such column: meta"))
	if _, err := store.ListDirectoryEntries(txCtx, "/buckets/policies", "", true, 10, nil); !errors.Is(err, errForeignTable) {
		t.Errorf("listing in the transaction: %v, want %v", err, errForeignTable)
	}
	mock.ExpectRollback()
	mock.ExpectQuery("SELECT meta FROM waiting").WillReturnRows(entries())
	store.RollbackTransaction(txCtx)
	if err := <-waiting; err != nil {
		t.Errorf("after the transaction: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

type listGen struct{ SqlGenerator }

func (listGen) GetSqlListExclusive(string, string, string, string, int64) (string, []interface{}) {
	return "SELECT name, meta", nil
}
func (listGen) GetSqlListInclusive(string, string, string, string, int64) (string, []interface{}) {
	return "SELECT name, meta", nil
}

// A listing that loses its connection partway through must report the error,
// not return the rows read so far as if the directory ended there.
func TestListDirectoryEntriesReportsRowIterationError(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	meta, err := (&filer.Entry{}).EncodeAttributesAndChunks()
	if err != nil {
		t.Fatal(err)
	}
	connLost := errors.New("connection reset by peer")
	mock.ExpectQuery("SELECT name, meta").WillReturnRows(
		sqlmock.NewRows([]string{"name", "meta"}).
			AddRow("a.txt", meta).
			AddRow("b.txt", meta).
			RowError(1, connLost))

	store := &AbstractSqlStore{SqlGenerator: listGen{}, DB: db}
	var listed []string
	_, err = store.ListDirectoryEntries(context.Background(), "/dir", "", true, 100, func(entry *filer.Entry) (bool, error) {
		listed = append(listed, entry.Name())
		return true, nil
	})
	if !errors.Is(err, connLost) {
		t.Fatalf("ListDirectoryEntries error = %v, want %v (listed %v)", err, connLost, listed)
	}
}

// A listing the callback stops on purpose is not a failure, even if the
// request context is canceled before the rows are closed.
func TestListDirectoryEntriesStoppedByCallbackWithCanceledContext(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	meta, err := (&filer.Entry{}).EncodeAttributesAndChunks()
	if err != nil {
		t.Fatal(err)
	}
	mock.ExpectQuery("SELECT name, meta").WillReturnRows(
		sqlmock.NewRows([]string{"name", "meta"}).AddRow("a.txt", meta).AddRow("b.txt", meta))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := &AbstractSqlStore{SqlGenerator: listGen{}, DB: db}
	_, err = store.ListDirectoryEntries(ctx, "/dir", "", true, 100, func(entry *filer.Entry) (bool, error) {
		cancel()
		// database/sql closes the rows on a background goroutine; once the
		// connection is back in the pool, rows.Err reports the cancellation.
		for deadline := time.Now().Add(5 * time.Second); db.Stats().InUse > 0; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the canceled listing still holds its connection")
			}
		}
		return false, nil
	})
	if err != nil {
		t.Fatalf("ListDirectoryEntries error = %v, want nil", err)
	}
}

type writeGen struct{ SqlGenerator }

func (writeGen) GetSqlInsert(string, RowKey, []byte) (string, []interface{}) {
	return "INSERT entry", nil
}
func (writeGen) GetSqlDelete(string, RowKey) (string, []interface{}) { return "DELETE entry", nil }

// What IsolatesTransactions declares: an entry write, an entry delete and a KV
// write under a transaction's context all go through that transaction, the KV
// write too when KV has a pool of its own, and a rollback ends it.
func TestWritesUnderATransactionGoThroughIt(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// nothing is expected of the KV pool: a call to it fails the write
	kvDB, kvMock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer kvDB.Close()

	mock.ExpectBegin()
	mock.ExpectExec("INSERT entry").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("DELETE entry").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("INSERT entry").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectRollback()

	store := &AbstractSqlStore{SqlGenerator: writeGen{}, DB: db, KvDB: kvDB}
	if !store.IsolatesTransactions() {
		t.Fatal("IsolatesTransactions = false")
	}
	txCtx, err := store.BeginTransaction(context.Background())
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	// one mock serves the pool and its transactions alike, so the expectations
	// alone would also pass for writes through store.DB
	tx, _ := txCtx.Value("tx").(*sql.Tx)
	if tx == nil {
		t.Fatal("BeginTransaction context carries no *sql.Tx")
	}
	if db, _, _, _ := store.getTxOrDB(txCtx, "/dir/new.txt", false, true); db != TxOrDB(tx) {
		t.Fatalf("getTxOrDB under the transaction = %T, want its *sql.Tx", db)
	}
	if db := store.kvDB(txCtx); db != TxOrDB(tx) {
		t.Fatalf("kvDB under the transaction = %T, want its *sql.Tx", db)
	}
	if err := store.InsertEntry(txCtx, &filer.Entry{FullPath: "/dir/new.txt"}); err != nil {
		t.Fatalf("InsertEntry: %v", err)
	}
	if err := store.DeleteEntry(txCtx, "/dir/old.txt"); err != nil {
		t.Fatalf("DeleteEntry: %v", err)
	}
	if err := store.KvPut(txCtx, []byte("hard-link-id"), []byte("record")); err != nil {
		t.Fatalf("KvPut: %v", err)
	}
	if err := store.RollbackTransaction(txCtx); err != nil {
		t.Fatalf("RollbackTransaction: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
	if err := kvMock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

// busyDriver serves canned rows per query on connections that, like pgx's,
// refuse a query while the rows of another are still open.
type busyDriver map[string][][]driver.Value

func (d busyDriver) Connect(context.Context) (driver.Conn, error) { return &busyConn{rows: d}, nil }
func (d busyDriver) Driver() driver.Driver                        { return nil }

type busyConn struct {
	rows busyDriver
	busy bool
}

func (c *busyConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (c *busyConn) Close() error                        { return nil }
func (c *busyConn) Begin() (driver.Tx, error)           { return c, nil }
func (c *busyConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return c, nil
}
func (c *busyConn) Commit() error   { return nil }
func (c *busyConn) Rollback() error { return nil }
func (c *busyConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if c.busy {
		return nil, errors.New("conn busy")
	}
	c.busy = true
	return &busyRows{conn: c, rows: c.rows[query]}, nil
}

type busyRows struct {
	conn *busyConn
	rows [][]driver.Value
}

func (r *busyRows) Columns() []string { return make([]string, len(r.rows[0])) }
func (r *busyRows) Close() error      { r.conn.busy = false; return nil }
func (r *busyRows) Next(dest []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(dest, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

type findGen struct{ listGen }

func (findGen) GetSqlFind(string, RowKey) (string, []interface{}) { return "SELECT meta", nil }

// A lookup under filer.WithLockedRead locks the row until the transaction ends. Out
// of a transaction there is nothing to hold it, and SQLite has no such clause.
func TestFindEntryLocksTheRow(t *testing.T) {
	for _, tc := range []struct {
		name               string
		locks, inTx, asked bool
		want               string
	}{
		{"asked in a transaction", true, true, true, "FIND entry FOR UPDATE"},
		{"not asked", true, true, false, "FIND entry"},
		{"not in a transaction", true, false, true, "FIND entry"},
		{"a database without the clause", false, true, true, "FIND entry"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			store := &AbstractSqlStore{SqlGenerator: lockedFindGen{}, DB: db, LocksReads: tc.locks}
			ctx := context.Background()
			if tc.inTx {
				mock.ExpectBegin()
				if ctx, err = store.BeginTransaction(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if tc.asked {
				ctx = filer.WithLockedRead(ctx)
			}
			mock.ExpectQuery(tc.want).WillReturnRows(sqlmock.NewRows([]string{"meta"}))
			if _, err := store.FindEntry(ctx, "/dir/f"); !errors.Is(err, filer_pb.ErrNotFound) {
				t.Errorf("FindEntry: %v, want not found", err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Error(err)
			}
		})
	}
}

type lockedFindGen struct{ SqlGenerator }

func (lockedFindGen) GetSqlFind(string, RowKey) (string, []interface{}) { return "FIND entry", nil }

// A transaction has one connection, so a listing in one (a directory rename)
// must close its rows before the callback reads a hard link on it.
func TestListDirectoryEntriesInTransactionClosesRowsBeforeCallback(t *testing.T) {
	meta, err := (&filer.Entry{}).EncodeAttributesAndChunks()
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(busyDriver{
		"SELECT name, meta": {{"a.txt", meta}, {"b.txt", meta}},
		"SELECT meta":       {{[]byte("record")}},
	})
	defer db.Close()

	store := &AbstractSqlStore{SqlGenerator: findGen{}, DB: db}
	ctx, err := store.BeginTransaction(context.Background())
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
	if want := []string{"a.txt", "b.txt"}; !reflect.DeepEqual(listed, want) {
		t.Errorf("listed %v, want %v", listed, want)
	}
}

// Outside a transaction too, the callback runs with no connection held: what it
// waits for may need the only one.
func TestListDirectoryEntriesHoldsNoConnectionDuringCallback(t *testing.T) {
	meta, err := (&filer.Entry{}).EncodeAttributesAndChunks()
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(busyDriver{"SELECT name, meta": {{"a.txt", meta}, {"b.txt", meta}}})
	defer db.Close()
	db.SetMaxOpenConns(1)

	store := &AbstractSqlStore{SqlGenerator: listGen{}, DB: db}
	_, err = store.ListDirectoryEntries(context.Background(), "/dir", "", true, 100, func(entry *filer.Entry) (bool, error) {
		if inUse := db.Stats().InUse; inUse != 0 {
			t.Fatalf("%s handed over with %d connections in use", entry.Name(), inUse)
		}
		_, err := store.ListDirectoryEntries(context.Background(), "/dir/sub", "", true, 100, func(*filer.Entry) (bool, error) {
			return true, nil
		})
		return true, err
	})
	if err != nil {
		t.Fatalf("ListDirectoryEntries: %v", err)
	}
}

type batchListGen struct{ SqlGenerator }

func (batchListGen) GetSqlListExclusive(_, _, start, _ string, limit int64) (string, []interface{}) {
	return "SELECT exclusive", []interface{}{start, limit}
}
func (batchListGen) GetSqlListInclusive(_, _, start, _ string, limit int64) (string, []interface{}) {
	return "SELECT inclusive", []interface{}{start, limit}
}

// A listing longer than one batch resumes exclusively after the last name it
// read, and hands over no more than limit+1 entries in total.
func TestListDirectoryEntriesReadsBatches(t *testing.T) {
	defer func(n int64, size int) { listMaxBatchRows, listMaxBatchBytes = n, size }(listMaxBatchRows, listMaxBatchBytes)

	meta, err := (&filer.Entry{}).EncodeAttributesAndChunks()
	if err != nil {
		t.Fatal(err)
	}
	type query struct {
		start string
		limit int64
		names []string
	}
	all := []string{"a", "b", "c", "d", "e"}
	for _, c := range []struct {
		name          string
		limit         int64
		maxBatch      int64
		maxBatchBytes int
		queries       []query
		listed        []string
		last          string
	}{
		{"ends at the limit", 4, 1, 1 << 20,
			[]query{{"a", 2, []string{"a", "b"}}, {"b", 2, []string{"c", "d"}}, {"d", 1, []string{"e"}}},
			all, "e"},
		{"ends at a short batch", math.MaxInt64, 1, 1 << 20,
			[]query{{"a", 2, []string{"a", "b"}}, {"b", 2, []string{"c", "d"}}, {"d", 2, []string{"e"}}},
			all, "e"},
		{"goes on after the stored name", 100, 1, 1 << 20,
			[]query{{"a", 2, []string{"a", "b\xff"}}, {"b\xff", 2, nil}},
			[]string{"a", util.SanitizeUTF8Name("b\xff")}, "b\xff"},
		{"cut by size", 100, 9, 2 * len(meta),
			[]query{{"a", 10, []string{"a", "b", "c", "d", "e"}}, {"b", 5, []string{"c", "d", "e"}}, {"d", 5, []string{"e"}}},
			all, "e"},
	} {
		t.Run(c.name, func(t *testing.T) {
			listMaxBatchRows, listMaxBatchBytes = c.maxBatch, c.maxBatchBytes
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			sqlText := "SELECT inclusive"
			for _, q := range c.queries {
				rows := sqlmock.NewRows([]string{"name", "meta"})
				for _, name := range q.names {
					rows.AddRow(name, meta)
				}
				mock.ExpectQuery(sqlText).WithArgs(q.start, q.limit).WillReturnRows(rows)
				sqlText = "SELECT exclusive"
			}

			store := &AbstractSqlStore{SqlGenerator: batchListGen{}, DB: db}
			var listed []string
			last, err := store.ListDirectoryEntries(context.Background(), "/dir", "a", true, c.limit, func(entry *filer.Entry) (bool, error) {
				listed = append(listed, entry.Name())
				return true, nil
			})
			if err != nil {
				t.Fatalf("ListDirectoryEntries: %v", err)
			}
			if !reflect.DeepEqual(listed, c.listed) || last != c.last {
				t.Errorf("listed %v up to %q, want %v up to %q", listed, last, c.listed, c.last)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Error(err)
			}
		})
	}
}

type kvTableGen struct{ SqlGenerator }

func (kvTableGen) GetSqlInsert(table string, key RowKey, meta []byte) (string, []interface{}) {
	return "INSERT kv " + table, key.Args(meta)
}
func (kvTableGen) GetSqlFind(table string, key RowKey) (string, []interface{}) {
	return "SELECT kv " + table, key.Args()
}

func TestKvRecordsGoToTheirOwnTable(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectExec("INSERT kv filemeta_kv").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT kv filemeta_kv").WillReturnRows(sqlmock.NewRows([]string{"meta"}).AddRow([]byte("v")))

	store := &AbstractSqlStore{SqlGenerator: writeGen{}, KvSqlGenerator: kvTableGen{}, KvTable: "filemeta_kv", DB: db}
	if err := store.KvPut(context.Background(), []byte("key"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if v, err := store.KvGet(context.Background(), []byte("key")); err != nil || string(v) != "v" {
		t.Fatalf("KvGet = %q, %v", v, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

type upsertGen struct{ kvTableGen }

func (upsertGen) GetSqlUpdate(table string, key RowKey, meta []byte) (string, []interface{}) {
	return "UPDATE kv " + table, append([]interface{}{meta}, key.Args()...)
}

// A write whose insert the database refused is stored only where the update
// that follows finds a row with the key. MySQL counts a row that held the
// value before as not updated.
func TestKvPutReportsARefusedInsert(t *testing.T) {
	refused := errors.New("the table 'filemeta' is full")
	for _, tc := range []struct {
		name    string
		updated int64
		held    []byte
		wantErr error
	}{
		{name: "the row has another value", updated: 1},
		{name: "the row has this value", held: []byte("record")},
		{name: "no row", wantErr: refused},
		{name: "another filer wrote the row since", held: []byte("other"), wantErr: refused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mock.ExpectExec("INSERT kv").WillReturnError(refused)
			mock.ExpectExec("UPDATE kv").WillReturnResult(sqlmock.NewResult(0, tc.updated))
			if tc.updated == 0 {
				rows := sqlmock.NewRows([]string{"meta"})
				if tc.held != nil {
					rows.AddRow(tc.held)
				}
				mock.ExpectQuery("SELECT kv").WillReturnRows(rows)
			}
			store := &AbstractSqlStore{SqlGenerator: upsertGen{}, DB: db}
			if err := store.KvPut(context.Background(), []byte("hard-link-id"), []byte("record")); !errors.Is(err, tc.wantErr) {
				t.Errorf("KvPut = %v, want %v", err, tc.wantErr)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Error(err)
			}
		})
	}
}

type foundGen struct{ conflictGen }

func (foundGen) GetSqlFind(string, RowKey) (string, []interface{}) { return "FIND entry", nil }

// An update finds no row if another filer has deleted or renamed the entry since it
// was looked up. MySQL counts none either if the row has that value already.
func TestUpdateTellsThatTheEntryIsGone(t *testing.T) {
	for _, tc := range []struct {
		name    string
		updated int64
		found   bool
		gone    bool
	}{
		{name: "the row is updated", updated: 1},
		{name: "the row has this value", found: true},
		{name: "the row is gone", gone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mock.ExpectExec("UPDATE entry").WillReturnResult(sqlmock.NewResult(0, tc.updated))
			if tc.updated == 0 {
				rows := sqlmock.NewRows([]string{"1"})
				if tc.found {
					rows.AddRow(1)
				}
				mock.ExpectQuery("FIND entry").WillReturnRows(rows)
			}
			store := &AbstractSqlStore{SqlGenerator: foundGen{}, DB: db}
			err = store.UpdateEntry(filer.WithUpdateOnly(context.Background()), &filer.Entry{FullPath: "/dir/f"})
			if tc.gone && !errors.Is(err, filer_pb.ErrNotFound) || !tc.gone && err != nil {
				t.Errorf("UpdateEntry: %v, the entry is gone: %v", err, tc.gone)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Error(err)
			}
		})
	}
}

// MySQL has rolled a transaction back once it answers a deadlock, so an update
// sent after that would commit on its own.
func TestKvPutInATransactionStopsAtALockError(t *testing.T) {
	deadlock := errors.New("deadlock found when trying to get lock")
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectBegin()
	mock.ExpectExec("INSERT kv").WillReturnError(deadlock)
	mock.ExpectRollback()
	store := &AbstractSqlStore{
		SqlGenerator:           upsertGen{},
		DB:                     db,
		RetryableErrorCallback: func(err error) bool { return errors.Is(err, deadlock) },
	}
	ctx, err := store.BeginTransaction(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.KvPut(ctx, []byte("hard-link-id"), []byte("record")); !errors.Is(err, deadlock) {
		t.Errorf("KvPut = %v, want %v", err, deadlock)
	}
	if err := store.RollbackTransaction(ctx); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}
