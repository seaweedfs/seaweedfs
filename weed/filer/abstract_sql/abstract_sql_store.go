package abstract_sql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3bucket"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// RowKey is the primary key of a row: an entry's directory and name, or the
// split of a key-value key that GenDirAndName makes.
type RowKey struct {
	DirHash   int64
	Name      string
	Directory string
}

func EntryRowKey(dir, name string) RowKey {
	return RowKey{DirHash: util.HashStringToLong(dir), Name: name, Directory: dir}
}

// Args returns the key's values in (dirhash, name, directory) order, then extra.
func (k RowKey) Args(extra ...interface{}) []interface{} {
	return append([]interface{}{k.DirHash, k.Name, k.Directory}, extra...)
}

// SqlGenerator returns each statement together with its arguments.
type SqlGenerator interface {
	// GetSqlInsert leaves a row that has the key's hash and name but another
	// directory as it is, and affects no row then or fails.
	GetSqlInsert(tableName string, key RowKey, meta []byte) (string, []interface{})
	GetSqlUpdate(tableName string, key RowKey, meta []byte) (string, []interface{})
	GetSqlFind(tableName string, key RowKey) (string, []interface{})
	// GetSqlFindBatch selects name, directory and meta of the rows of keys.
	GetSqlFindBatch(tableName string, keys []RowKey) (string, []interface{})
	GetSqlDelete(tableName string, key RowKey) (string, []interface{})
	GetSqlDeleteFolderChildren(tableName string, dir string) (string, []interface{})
	// GetSqlDeleteAll deletes every row of a table.
	GetSqlDeleteAll(tableName string) string
	// GetSqlDeleteInodePointers deletes the inode rows of kvTable whose value
	// is pointer and whose key bucketTable has an inode row for.
	GetSqlDeleteInodePointers(kvTable, bucketTable string, pointer []byte) (string, []interface{})
	// GetSqlListExclusive selects name and meta of the entries in dir after
	// startFileName whose name starts with prefix, in name order.
	GetSqlListExclusive(tableName string, dir, startFileName, prefix string, limit int64) (string, []interface{})
	GetSqlListInclusive(tableName string, dir, startFileName, prefix string, limit int64) (string, []interface{})
	// GetSqlScanPage returns the query and arguments selecting dirhash, name,
	// directory and meta of up to limit rows after the cursor row.
	GetSqlScanPage(tableName string, after RowKey, limit int) (string, []interface{})
	GetSqlCreateTable(tableName string) string
	GetSqlDropTable(tableName string) string
}

type AbstractSqlStore struct {
	SqlGenerator
	DB   *sql.DB
	KvDB *sql.DB
	// ScanDB, when set, is the pool snapshot scans run on (SQLite's main pool
	// is a single connection that a long scan must not hold).
	ScanDB             *sql.DB
	scanSlots          chan struct{} // of the scans on DB, nil for no limit
	SupportBucketTable bool
	SkipDDL            bool
	// KvSqlGenerator, when set, keeps the key-value records in KvTable, out
	// of the entry tables.
	KvSqlGenerator SqlGenerator
	KvTable        string
	dbs            map[string]bool
	dbsLock        sync.Mutex              // guards dbs only: a transaction takes it
	tableLocks     *util.LockTable[string] // see lockTable
	tableLocksOnce sync.Once
	// CreateTableInTransaction has a transaction make the table of a bucket by
	// itself: SQLite lets no other connection write meanwhile. Others do not, as
	// MySQL would commit the transaction.
	CreateTableInTransaction bool
	RetryableErrorCallback   func(err error) bool
	// ConflictErrorCallback, when set, has the store refuse conflicts on
	// request (filer.ConflictRefusingOnRequestStore): a transaction begun
	// under filer.WithConflictsRefused runs at REPEATABLE READ, where the
	// database refuses its write of a row another transaction changed after
	// its snapshot, and an error of its writes or commit that the callback
	// accepts comes back marked filer.ErrTransactionConflict. LockTimeoutQuery,
	// if set, runs first in such a transaction to bound its waits for row locks.
	ConflictErrorCallback func(err error) bool
	LockTimeoutQuery      string
	// LocksReads says that the database takes FOR UPDATE at the end of a SELECT,
	// for filer.WithLockedRead. SQLite does not: it has one writer at a time.
	LocksReads bool
}

var _ filer.BucketAware = (*AbstractSqlStore)(nil)
var _ filer.BucketForgetter = (*AbstractSqlStore)(nil)

func (store *AbstractSqlStore) CanDropWholeBucket() bool {
	return store.SupportBucketTable && !store.SkipDDL
}
func (store *AbstractSqlStore) OnBucketCreation(bucket string) {
	if !isValidBucket(bucket) {
		return
	}
	defer store.lockTable(bucket)()

	if err := store.CreateTable(context.Background(), bucket); err != nil {
		glog.Errorf("create the table of bucket %s: %v", bucket, err)
		return
	}
	if !store.SkipDDL { // else the first use checks a table made by hand
		store.rememberTable(bucket)
	}
}
func (store *AbstractSqlStore) OnBucketDeletion(bucket string) {
	if !isValidBucket(bucket) {
		return
	}
	defer store.lockTable(bucket)()

	if err := store.deleteTable(context.Background(), bucket); err != nil {
		glog.Errorf("drop the table of bucket %s: %v", bucket, err)
	}
	store.ForgetBucket(bucket)
}

// lockTable keeps dbs in line with the tables: it is held while the table of a
// bucket is made, dropped or looked for. The holder waits for a connection, and
// for the transactions that use the table, so a transaction never takes it.
func (store *AbstractSqlStore) lockTable(bucket string) (unlock func()) {
	store.tableLocksOnce.Do(func() { store.tableLocks = util.NewLockTable[string]() })
	lock := store.tableLocks.AcquireLock("bucketTable", bucket, util.ExclusiveLock)
	return func() { store.tableLocks.ReleaseLock(bucket, lock) }
}

func (store *AbstractSqlStore) hasTable(bucket string) bool {
	store.dbsLock.Lock()
	defer store.dbsLock.Unlock()
	return store.dbs[bucket]
}

func (store *AbstractSqlStore) rememberTable(bucket string) {
	store.dbsLock.Lock()
	defer store.dbsLock.Unlock()
	if store.dbs == nil {
		store.dbs = make(map[string]bool)
	}
	store.dbs[bucket] = true
}

func (store *AbstractSqlStore) ForgetBucket(bucket string) {
	store.dbsLock.Lock()
	defer store.dbsLock.Unlock()
	delete(store.dbs, bucket)
}

const (
	DEFAULT_TABLE = "filemeta"
)

type TxOrDB interface {
	ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row
	QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error)
}

// IsolatesTransactions: entry and KV calls take the sql.Tx their context
// carries (getTxOrDB, kvDB), and the database keeps a transaction's writes to
// itself until its commit, but for the empty table of a bucket it is the first
// to write to.
func (store *AbstractSqlStore) IsolatesTransactions() bool {
	return true
}

var _ filer.IsolatingTransactionStore = (*AbstractSqlStore)(nil)

// RefusesConflictsOnRequest: see ConflictErrorCallback.
func (store *AbstractSqlStore) RefusesConflictsOnRequest() bool {
	return store.ConflictErrorCallback != nil
}

var _ filer.ConflictRefusingOnRequestStore = (*AbstractSqlStore)(nil)

// conflictRefusingTxKey marks the context of a transaction begun to refuse
// conflicts, holding its *conflictRefusingTx.
type conflictRefusingTxKey struct{}

// conflictRefusingTx records whether the database refused a statement of the
// transaction for a concurrent one.
type conflictRefusingTx struct {
	refused atomic.Bool
}

// mark returns err as filer.ErrTransactionConflict when the database refused
// it, or an earlier statement, for a concurrent transaction. That refusal
// aborted the transaction, so what fails after it, the commit too, fails for
// the conflict even when a caller went on past the refused write.
func (t *conflictRefusingTx) mark(err error, isConflict func(err error) bool) error {
	if err == nil {
		return nil
	}
	if isConflict(err) {
		t.refused.Store(true)
	} else if !t.refused.Load() {
		return err
	}
	return fmt.Errorf("%w: %w", filer.ErrTransactionConflict, err)
}

// txTablesKey marks the context of a transaction, holding the buckets whose
// tables it found or made, in a *sync.Map.
type txTablesKey struct{}

func (store *AbstractSqlStore) BeginTransaction(ctx context.Context) (context.Context, error) {
	refusing := store.RefusesConflictsOnRequest() && filer.ConflictsRefused(ctx)
	isolation := sql.LevelReadCommitted
	if refusing {
		isolation = sql.LevelRepeatableRead
	}
	tx, err := store.DB.BeginTx(ctx, &sql.TxOptions{
		Isolation: isolation,
		ReadOnly:  false,
	})
	if err != nil {
		return ctx, err
	}
	if store.SupportBucketTable {
		ctx = context.WithValue(ctx, txTablesKey{}, &sync.Map{})
	}
	if !refusing {
		return context.WithValue(ctx, "tx", tx), nil
	}
	if store.LockTimeoutQuery != "" {
		if _, err := tx.ExecContext(ctx, store.LockTimeoutQuery); err != nil {
			tx.Rollback()
			return ctx, fmt.Errorf("%s: %w", store.LockTimeoutQuery, err)
		}
	}
	return context.WithValue(context.WithValue(ctx, "tx", tx), conflictRefusingTxKey{}, &conflictRefusingTx{}), nil
}
func (store *AbstractSqlStore) CommitTransaction(ctx context.Context) error {
	if tx, ok := ctx.Value("tx").(*sql.Tx); ok {
		err := tx.Commit()
		if refusing, ok := ctx.Value(conflictRefusingTxKey{}).(*conflictRefusingTx); ok {
			err = refusing.mark(err, store.ConflictErrorCallback)
		}
		if tables, ok := ctx.Value(txTablesKey{}).(*sync.Map); ok && err == nil {
			tables.Range(func(bucket, _ any) bool {
				// If this fails, the next use of the bucket looks for it again.
				store.findTable(context.WithoutCancel(ctx), bucket.(string), false)
				return true
			})
		}
		return err
	}
	return nil
}
func (store *AbstractSqlStore) RollbackTransaction(ctx context.Context) error {
	if tx, ok := ctx.Value("tx").(*sql.Tx); ok {
		return tx.Rollback()
	}
	return nil
}

// txOf returns the transaction in ctx to run statements through; the writes of
// one begun to refuse conflicts mark the errors the database refused them with.
func (store *AbstractSqlStore) txOf(ctx context.Context, tx *sql.Tx) TxOrDB {
	if refusing, ok := ctx.Value(conflictRefusingTxKey{}).(*conflictRefusingTx); ok {
		return conflictMarkingTx{Tx: tx, isConflict: store.ConflictErrorCallback, refusing: refusing}
	}
	return tx
}

// conflictMarkingTx returns a write the database refused for a concurrent
// transaction as filer.ErrTransactionConflict.
type conflictMarkingTx struct {
	*sql.Tx
	isConflict func(err error) bool
	refusing   *conflictRefusingTx
}

func (tx conflictMarkingTx) ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error) {
	result, err := tx.Tx.ExecContext(ctx, query, args...)
	return result, tx.refusing.mark(err, tx.isConflict)
}

// The key-value reads have their own slice of connection_max_open, so that they
// go on while snapshot scans and transactions hold the store's connections. A
// cap of 1 becomes 2.
func splitPoolForKv(maxOpen int) (mainOpen, kvOpen int) {
	if maxOpen <= 0 {
		return maxOpen, 0
	}
	kvOpen = min(max(maxOpen/4, 1), maxKvPoolSize)
	return max(maxOpen-kvOpen, 1), kvOpen
}

const maxKvPoolSize = 8

// UseConnectionPools sizes the store's pool and, when it is bounded, opens the
// separate pool the key-value reads run on.
func (store *AbstractSqlStore) UseConnectionPools(db *sql.DB, openKv func() (*sql.DB, error), maxIdle, maxOpen, maxLifetimeSeconds int) error {

	lifetime := time.Duration(maxLifetimeSeconds) * time.Second
	mainOpen, kvOpen := splitPoolForKv(maxOpen)

	db.SetMaxIdleConns(maxIdle)
	db.SetMaxOpenConns(mainOpen)
	db.SetConnMaxLifetime(lifetime)
	store.DB = db

	if kvOpen == 0 {
		return nil
	}
	// A scan keeps its connection for as long as its client reads.
	store.scanSlots = make(chan struct{}, max(mainOpen/2, 1))

	kvDB, err := openKv()
	if err != nil {
		return err
	}
	kvDB.SetMaxIdleConns(kvOpen)
	kvDB.SetMaxOpenConns(kvOpen)
	kvDB.SetConnMaxLifetime(lifetime)
	store.KvDB = kvDB

	return nil
}

// errNoTable is for a bucket that nothing was written to yet.
var errNoTable = errors.New("the bucket has no table")

// getTxOrDB returns where fullpath is stored. Only a write makes the table of a
// bucket; the others get errNoTable.
func (store *AbstractSqlStore) getTxOrDB(ctx context.Context, fullpath util.FullPath, isForChildren, isWrite bool) (txOrDB TxOrDB, bucket string, shortPath util.FullPath, err error) {

	shortPath = fullpath
	bucket = DEFAULT_TABLE

	if tx, ok := ctx.Value("tx").(*sql.Tx); ok {
		txOrDB = store.txOf(ctx, tx)
	} else {
		txOrDB = store.DB
	}

	if !store.SupportBucketTable {
		return
	}

	if !strings.HasPrefix(string(fullpath), "/buckets/") {
		return
	}

	// detect bucket
	bucketAndObjectKey := string(fullpath)[len("/buckets/"):]
	t := strings.Index(bucketAndObjectKey, "/")
	if t < 0 && !isForChildren {
		return
	}
	bucket = bucketAndObjectKey
	shortPath = "/"
	if t > 0 {
		bucket = bucketAndObjectKey[:t]
		shortPath = util.FullPath(bucketAndObjectKey[t:])
	}

	// Dot-prefixed entries directly under /buckets (e.g. .system) are internal
	// folders, not S3 buckets; keep them in the default table by full path.
	if strings.HasPrefix(bucket, ".") {
		bucket = DEFAULT_TABLE
		shortPath = fullpath
		return
	}

	if !isValidBucket(bucket) {
		err = fmt.Errorf("%w %s", ErrInvalidBucketName, bucket)
		return
	}
	if store.hasTable(bucket) {
		return
	}
	if store.SkipDDL {
		if err = store.checkTable(ctx, txOrDB, bucket); err == nil {
			store.rememberTable(bucket)
		}
		return
	}
	if ctx.Value("tx") != nil {
		err = store.findTableInTransaction(ctx, txOrDB, bucket, isWrite)
		if tables, ok := ctx.Value(txTablesKey{}).(*sync.Map); ok && err == nil {
			tables.Store(bucket, true)
		}
		return
	}
	err = store.findTable(ctx, bucket, isWrite)
	return
}

// findTable remembers the table of a bucket, which a write makes if need be.
func (store *AbstractSqlStore) findTable(ctx context.Context, bucket string, isWrite bool) (err error) {
	defer store.lockTable(bucket)()
	if store.hasTable(bucket) {
		return nil
	}
	if isWrite {
		err = store.CreateTable(ctx, bucket)
	} else if err = store.probeTable(ctx, store.DB, bucket); isNoTable(err) {
		err = errNoTable
	}
	if err == nil {
		store.rememberTable(bucket)
	}
	return err
}

// findTableInTransaction waits neither for the connections of the transactions
// nor for a holder of lockTable. The commit has the table remembered, as a
// rollback can take it away again.
func (store *AbstractSqlStore) findTableInTransaction(ctx context.Context, tx TxOrDB, bucket string, isWrite bool) error {
	const savepoint = "seaweed_bucket_table"
	// PostgreSQL ends a transaction at a query for a table that is not there.
	if _, err := tx.ExecContext(ctx, "SAVEPOINT "+savepoint); err != nil {
		return err
	}
	err := store.probeTable(ctx, tx, bucket)
	if err != nil {
		if _, rollbackErr := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+savepoint); rollbackErr != nil {
			return errors.Join(err, rollbackErr)
		}
	}
	if _, releaseErr := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+savepoint); releaseErr != nil {
		return errors.Join(err, releaseErr)
	}
	if !isNoTable(err) {
		return err
	}
	if !isWrite {
		return errNoTable
	}
	if store.CreateTableInTransaction {
		return store.createTable(ctx, tx, bucket)
	}
	pool := store.DB
	if store.KvDB != nil { // the pool of the transactions is bounded
		pool = store.KvDB
	}
	return store.createTableFrom(ctx, pool, bucket)
}

func (store *AbstractSqlStore) InsertEntry(ctx context.Context, entry *filer.Entry) (err error) {

	// define the work to be done
	var doInsert func() error
	doInsert = func() error {
		// Refuse a bucket that could not hold an object. A transaction may hold
		// the only connection; there the first object finds out.
		if dir, name := entry.FullPath.DirAndName(); dir == bucketsRoot && entry.IsDirectory() && isValidBucket(name) && ctx.Value("tx") == nil {
			if err := store.checkTable(ctx, store.DB, name); err != nil {
				return fmt.Errorf("insert %s: %w", entry.FullPath, err)
			}
		}

		db, bucket, shortPath, err := store.getTxOrDB(ctx, entry.FullPath, false, true)
		if err != nil {
			return fmt.Errorf("findDB %s : %w", entry.FullPath, err)
		}

		dir, name := shortPath.DirAndName()
		meta, err := entry.EncodeAttributesAndChunks()
		if err != nil {
			return fmt.Errorf("encode %s: %w", entry.FullPath, err)
		}

		if len(entry.GetChunks()) > filer.CountEntryChunksForGzip {
			meta = util.MaybeGzipData(meta)
		}
		key := EntryRowKey(dir, name)
		sqlInsert := "insert"
		sqlText, args := store.GetSqlInsert(bucket, key, meta)
		res, err := db.ExecContext(ctx, sqlText, args...)
		if err != nil && strings.Contains(strings.ToLower(err.Error()), "duplicate entry") {
			// now the insert failed possibly due to duplication constraints
			sqlInsert = "falls back to update"
			glog.V(1).InfofCtx(ctx, "insert %s %s: %v", entry.FullPath, sqlInsert, err)
			sqlText, args = store.GetSqlUpdate(bucket, key, meta)
			res, err = db.ExecContext(ctx, sqlText, args...)
		}
		if err != nil {
			return fmt.Errorf("%s %s: %w", sqlInsert, entry.FullPath, err)
		}

		if err = checkStored(ctx, db, store.SqlGenerator, bucket, key, res); err != nil {
			return fmt.Errorf("%s %s but no rows affected: %w", sqlInsert, entry.FullPath, err)
		}

		return nil
	}

	if store.RetryableErrorCallback != nil {
		if ctx.Value("tx") != nil {
			return doInsert()
		}
		return util.RetryUntil("InsertEntry", doInsert, store.RetryableErrorCallback)
	}
	return doInsert()
}

// checkStored returns ErrRowOfAnotherDirectory if a write that affected no row
// found the key taken. MySQL also counts no row when the value was the same.
func checkStored(ctx context.Context, db TxOrDB, gen SqlGenerator, table string, key RowKey, res sql.Result) error {
	if affected, err := res.RowsAffected(); err != nil || affected > 0 {
		return err
	}
	sqlText, args := gen.GetSqlFind(table, key)
	var found int
	err := db.QueryRowContext(ctx, "SELECT 1 FROM ("+sqlText+") AS t", args...).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrRowOfAnotherDirectory
	}
	return err
}

func (store *AbstractSqlStore) UpdateEntry(ctx context.Context, entry *filer.Entry) (err error) {

	var doUpdate func() error
	doUpdate = func() error {
		db, bucket, shortPath, err := store.getTxOrDB(ctx, entry.FullPath, false, true)
		if err != nil {
			return fmt.Errorf("findDB %s : %w", entry.FullPath, err)
		}

		dir, name := shortPath.DirAndName()
		meta, err := entry.EncodeAttributesAndChunks()
		if err != nil {
			return fmt.Errorf("encode %s: %w", entry.FullPath, err)
		}

		key := EntryRowKey(dir, name)
		sqlText, args := store.GetSqlUpdate(bucket, key, meta)
		res, err := db.ExecContext(ctx, sqlText, args...)
		if err != nil {
			return fmt.Errorf("update %s: %w", entry.FullPath, err)
		}

		err = checkStored(ctx, db, store.SqlGenerator, bucket, key, res)
		if errors.Is(err, ErrRowOfAnotherDirectory) {
			if filer.IsUpdateOnly(ctx) {
				return filer_pb.ErrNotFound
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("update %s but no rows affected: %w", entry.FullPath, err)
		}
		return nil
	}

	if store.RetryableErrorCallback != nil {
		if ctx.Value("tx") != nil {
			return doUpdate()
		}
		return util.RetryUntil("UpdateEntry", doUpdate, store.RetryableErrorCallback)
	}
	return doUpdate()
}

func (store *AbstractSqlStore) FindEntry(ctx context.Context, fullpath util.FullPath) (*filer.Entry, error) {

	db, bucket, shortPath, err := store.getTxOrDB(ctx, fullpath, false, false)
	if errors.Is(err, errNoTable) {
		return nil, filer_pb.ErrNotFound
	}
	if err != nil {
		if errors.Is(err, ErrInvalidBucketName) {
			return nil, filer_pb.ErrNotFound
		}
		return nil, fmt.Errorf("findDB %s : %v", fullpath, err)
	}

	dir, name := shortPath.DirAndName()
	sqlText, args := store.GetSqlFind(bucket, EntryRowKey(dir, name))
	if store.LocksReads && filer.LockedRead(ctx) && ctx.Value("tx") != nil {
		sqlText += " FOR UPDATE"
	}
	row := db.QueryRowContext(ctx, sqlText, args...)

	var data []byte
	if err := row.Scan(&data); err != nil {
		if err == sql.ErrNoRows {
			return nil, filer_pb.ErrNotFound
		}
		return nil, fmt.Errorf("find %s: %v", fullpath, err)
	}

	entry := &filer.Entry{
		FullPath: fullpath,
	}
	if err := entry.DecodeAttributesAndChunks(util.MaybeDecompressData(data)); err != nil {
		return entry, fmt.Errorf("decode %s : %v", entry.FullPath, err)
	}

	return entry, nil
}

func (store *AbstractSqlStore) DeleteEntry(ctx context.Context, fullpath util.FullPath) error {

	var doDelete func() error
	doDelete = func() error {
		db, bucket, shortPath, err := store.getTxOrDB(ctx, fullpath, false, false)
		if errors.Is(err, errNoTable) {
			return nil
		}
		if err != nil {
			if errors.Is(err, ErrInvalidBucketName) {
				return nil
			}
			return fmt.Errorf("findDB %s : %w", fullpath, err)
		}

		dir, name := shortPath.DirAndName()

		sqlText, args := store.GetSqlDelete(bucket, EntryRowKey(dir, name))
		res, err := db.ExecContext(ctx, sqlText, args...)
		if err != nil {
			return fmt.Errorf("delete %s: %w", fullpath, err)
		}

		_, err = res.RowsAffected()
		if err != nil {
			return fmt.Errorf("delete %s but no rows affected: %w", fullpath, err)
		}
		return nil
	}

	if store.RetryableErrorCallback != nil {
		if ctx.Value("tx") != nil {
			return doDelete()
		}
		return util.RetryUntil("DeleteEntry", doDelete, store.RetryableErrorCallback)
	}
	return doDelete()
}

func (store *AbstractSqlStore) DeleteFolderChildren(ctx context.Context, fullpath util.FullPath) error {

	var doDeleteFolderChildren func() error
	doDeleteFolderChildren = func() error {
		db, bucket, shortPath, err := store.getTxOrDB(ctx, fullpath, true, false)
		// It never held anything of the bucket. A transaction can have ended with
		// the failed check, so there the caller has to know.
		if errors.Is(err, errNoTable) || errors.Is(err, errForeignTable) && ctx.Value("tx") == nil {
			return nil
		}
		if err != nil {
			if errors.Is(err, ErrInvalidBucketName) {
				return nil
			}
			return fmt.Errorf("findDB %s : %w", fullpath, err)
		}

		if isValidBucket(bucket) && shortPath == "/" && store.CanDropWholeBucket() {
			if ctx.Value("tx") != nil {
				// The transaction uses the table, so a DROP would wait for it, or
				// end it on MySQL.
				if _, err = db.ExecContext(ctx, store.GetSqlDeleteAll(bucket)); err != nil {
					return fmt.Errorf("deleteFolderChildren %s: %w", fullpath, err)
				}
				return nil
			}
			defer store.lockTable(bucket)()
			if err = store.deleteTable(ctx, bucket); err == nil {
				store.ForgetBucket(bucket)
			}
			return err
		}

		sqlText, args := store.GetSqlDeleteFolderChildren(bucket, string(shortPath))
		glog.V(4).InfofCtx(ctx, "delete %s SQL %s %v", string(shortPath), sqlText, args)
		res, err := db.ExecContext(ctx, sqlText, args...)
		if err != nil {
			return fmt.Errorf("deleteFolderChildren %s: %w", fullpath, err)
		}

		_, err = res.RowsAffected()
		if err != nil {
			return fmt.Errorf("deleteFolderChildren %s but no rows affected: %w", fullpath, err)
		}
		return nil
	}

	if store.RetryableErrorCallback != nil {
		if ctx.Value("tx") != nil {
			return doDeleteFolderChildren()
		}
		return util.RetryUntil("DeleteFolderChildren", doDeleteFolderChildren, store.RetryableErrorCallback)
	}
	return doDeleteFolderChildren()
}

var likeEscaper = strings.NewReplacer("!", "!!", "%", "!%", "_", "!_")

// LikePattern escapes LIKE wildcards so the prefix matches literally;
// '!' pairs with the ESCAPE '!' clause emitted by the SqlGenerators.
func LikePattern(prefix string) string {
	return likeEscaper.Replace(prefix) + "%"
}

func (store *AbstractSqlStore) ListDirectoryPrefixedEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc filer.ListEachEntryFunc) (lastFileName string, err error) {

	db, bucket, shortPath, err := store.getTxOrDB(ctx, dirPath, true, false)
	if errors.Is(err, errNoTable) || errors.Is(err, errForeignTable) && ctx.Value("tx") == nil {
		return lastFileName, nil // as in DeleteFolderChildren
	}
	if err != nil {
		if errors.Is(err, ErrInvalidBucketName) {
			return lastFileName, nil
		}
		return lastFileName, fmt.Errorf("findDB %s : %w", dirPath, err)
	}
	if gen, ok := store.SqlGenerator.(PathListSqlGenerator); ok {
		return store.listDirectoryByPath(ctx, gen, db, bucket, shortPath, startFileName, includeStartFile, limit, prefix, eachEntryFunc)
	}

	getSqlList := store.GetSqlListExclusive
	if includeStartFile {
		getSqlList = store.GetSqlListInclusive
	}
	// The listing hands over limit+1 entries, a bounded batch at a time.
	batch := min(limit, listMaxBatchRows) + 1
	for {
		sqlText, args := getSqlList(bucket, string(shortPath), startFileName, prefix, batch)
		rows, cut, err := readListBatch(ctx, db, sqlText, args, dirPath)
		if err != nil {
			return lastFileName, err
		}
		for _, row := range rows {
			lastFileName = row.name
			more, eachErr := eachEntryFunc(row.entry)
			if eachErr != nil {
				return lastFileName, fmt.Errorf("failed to process eachEntryFunc: %w", eachErr)
			}
			if !more {
				return lastFileName, nil
			}
		}
		read := int64(len(rows))
		if limit -= read; limit < 0 || !cut && read < batch {
			return lastFileName, nil
		}
		getSqlList, startFileName = store.GetSqlListExclusive, lastFileName
		// Closing the rows of a cut batch reads the rest of it, so the next one
		// asks for about twice the rows that fit.
		batch = min(limit, listMaxBatchRows, read*2) + 1
	}
}

// What a listing keeps in memory at once: a batch ends at either bound.
var (
	listMaxBatchRows  int64 = 4096
	listMaxBatchBytes       = 4 << 20
)

// listedRow has the name as it is stored, for the next batch to go on after:
// entry.Name() replaces invalid UTF-8.
type listedRow struct {
	name  string
	entry *filer.Entry
}

// readListBatch returns the rows of one listing query, cut after the one
// that reaches listMaxBatchBytes. The rows are closed when it returns: the
// callback of the listing may need their connection, or wait for a client that
// needs it.
func readListBatch(ctx context.Context, db TxOrDB, sqlText string, args []interface{}, dirPath util.FullPath) (batch []listedRow, cut bool, err error) {
	rows, err := db.QueryContext(ctx, sqlText, args...)
	if err != nil {
		return nil, false, fmt.Errorf("list %s : %v", dirPath, err)
	}
	defer rows.Close()

	size := 0
	decode := filer.ListedEntryDecoder(ctx)
	for !cut && rows.Next() {
		var name string
		var data []byte
		if err = rows.Scan(&name, &data); err != nil {
			glog.V(0).InfofCtx(ctx, "scan %s : %v", dirPath, err)
			return nil, false, fmt.Errorf("scan %s: %v", dirPath, err)
		}
		entry := &filer.Entry{
			FullPath: util.NewFullPath(string(dirPath), name),
		}
		data = util.MaybeDecompressData(data)
		if err = decode(entry, data); err != nil {
			glog.V(0).InfofCtx(ctx, "scan decode %s : %v", entry.FullPath, err)
			return nil, false, fmt.Errorf("scan decode %s : %v", entry.FullPath, err)
		}
		batch = append(batch, listedRow{name, entry})
		size += len(data)
		cut = size >= listMaxBatchBytes
	}
	// rows.Next also returns false when the result set fails partway, for
	// example on a lost connection; that must not read as the end of the
	// directory.
	if err = rows.Err(); err != nil {
		return nil, false, fmt.Errorf("list %s: %w", dirPath, err)
	}
	return batch, cut, nil
}

func (store *AbstractSqlStore) ListDirectoryEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, eachEntryFunc filer.ListEachEntryFunc) (lastFileName string, err error) {
	return store.ListDirectoryPrefixedEntries(ctx, dirPath, startFileName, includeStartFile, limit, "", eachEntryFunc)
}

func (store *AbstractSqlStore) Shutdown() {
	store.DB.Close()
	if store.KvDB != nil {
		store.KvDB.Close()
	}
	if store.ScanDB != nil {
		store.ScanDB.Close()
	}
}

// ErrRowOfAnotherDirectory refuses a write whose row key, the hash of the
// directory and the name, belongs to an entry of another directory.
var ErrRowOfAnotherDirectory = errors.New("the row key belongs to another directory")

// ErrInvalidBucketName refuses a path below a folder of /buckets whose name
// cannot be a bucket: there is no table for it, so nothing is stored there. Reads
// find nothing and deletes have nothing to do, so the folder itself can be deleted.
var ErrInvalidBucketName = errors.New("invalid bucket name")

func isValidBucket(bucket string) bool {
	if s3bucket.VerifyS3BucketName(bucket) != nil {
		return false
	}
	return bucket != DEFAULT_TABLE && bucket != ""
}

func (store *AbstractSqlStore) CreateTable(ctx context.Context, bucket string) error {
	if !store.SupportBucketTable || store.SkipDDL {
		return nil
	}
	return store.createTableFrom(ctx, store.DB, bucket)
}

func (store *AbstractSqlStore) createTableFrom(ctx context.Context, pool *sql.DB, bucket string) error {
	conn, err := pool.Conn(ctx) // for the check as well
	if err != nil {
		return err
	}
	defer conn.Close()
	return store.createTable(ctx, conn, bucket)
}

func (store *AbstractSqlStore) createTable(ctx context.Context, db TxOrDB, bucket string) error {
	sqlText := store.SqlGenerator.GetSqlCreateTable(bucket)
	if sqlText == "" {
		return nil
	}
	if _, err := db.ExecContext(ctx, sqlText); err != nil {
		return err
	}
	return store.checkTable(ctx, db, bucket)
}

func (store *AbstractSqlStore) deleteTable(ctx context.Context, bucket string) error {
	if !store.SupportBucketTable || store.SkipDDL {
		return nil
	}
	conn, err := store.DB.Conn(ctx) // for the check as well
	if err != nil {
		return err
	}
	defer conn.Close()
	// A table already gone stays so: another filer may make one for a new
	// bucket of this name before a DROP would run.
	if err := store.probeTable(ctx, conn, bucket); errors.Is(err, errForeignTable) || isNoTable(err) {
		return nil
	} else if err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, store.SqlGenerator.GetSqlDropTable(bucket))
	return err
}

var errForeignTable = errors.New("the database has a table of this name that is not the filer's")

// checkTable returns errForeignTable if the table with a bucket's name holds
// something else, such as the "users" and "policies" of the postgres
// credential store: it lacks the columns of an entry, all of which a listing
// names.
func (store *AbstractSqlStore) checkTable(ctx context.Context, db TxOrDB, bucket string) error {
	err := store.probeTable(ctx, db, bucket)
	if isNoTable(err) {
		return nil
	}
	return err
}

// isNoTable tells whether probeTable has found no table of the name.
func isNoTable(err error) bool {
	return err != nil && !errors.Is(err, errForeignTable) && isMissingTableError(err)
}

// probeTable is checkTable that also returns the error of a missing table.
func (store *AbstractSqlStore) probeTable(ctx context.Context, db TxOrDB, bucket string) error {
	if !store.SupportBucketTable || bucket == DEFAULT_TABLE {
		return nil
	}
	sqlText, args := store.GetSqlListExclusive(bucket, "/", "", "%", 0)
	rows, err := db.QueryContext(ctx, sqlText, args...)
	if err == nil {
		rows.Next()
		err = rows.Err()
		rows.Close()
	}
	if err != nil && !isMissingTableError(err) && isMissingColumnError(err) {
		return fmt.Errorf("table %q: %w", bucket, errForeignTable)
	}
	return err
}
