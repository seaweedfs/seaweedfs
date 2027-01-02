//go:build (linux || darwin || windows) && sqlite

package sqlite

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/spf13/viper"
)

const (
	createTableSql = `CREATE TABLE IF NOT EXISTS "%s" (dirhash BIGINT, name VARCHAR(1000), directory TEXT, meta BLOB, PRIMARY KEY (dirhash, name)) WITHOUT ROWID;`
	upsertQuerySql = `INSERT INTO "%s"(dirhash,name,directory,meta)VALUES(?,?,?,?) ON CONFLICT(dirhash,name) DO UPDATE SET directory=excluded.directory, meta=excluded.meta;`
)

// A listing reads the hard links in it, and the store has one connection.
func TestListDirectoryOverHardLinkDoesNotDeadlock(t *testing.T) {
	store := &SqliteStore{}
	if err := store.initialize(filepath.Join(t.TempDir(), "filer.db"), createTableSql, upsertQuerySql); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()

	wrapper := filer.NewFilerStoreWrapper(store)
	ctx := context.Background()
	entry := &filer.Entry{
		FullPath:   util.FullPath("/buckets/hlbucket/f0001"),
		Attr:       filer.Attr{Mode: 0644, Mtime: time.Now(), Crtime: time.Now()},
		HardLinkId: filer.HardLinkId("hardlink-00000001"),
	}
	if err := wrapper.InsertEntry(ctx, entry); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := wrapper.ListDirectoryEntries(ctx, util.FullPath("/buckets/hlbucket"), "", true, 10,
			func(*filer.Entry) (bool, error) { return true, nil })
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("list: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("one listing over one hard-linked entry never returned: %+v", store.DB.Stats())
	}
}

// A folder named as the default table does not stop a walk over the buckets, and
// can be deleted.
func TestFolderNamedAsTheDefaultTable(t *testing.T) {
	store := &SqliteStore{}
	if err := store.initialize(filepath.Join(t.TempDir(), "filer.db"), createTableSql, upsertQuerySql); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()

	wrapper := filer.NewFilerStoreWrapper(store)
	ctx := context.Background()
	for _, path := range []util.FullPath{"/other.txt", "/buckets", "/buckets/filemeta", "/buckets/photos", "/buckets/photos/a.jpg"} {
		mode := os.ModeDir | 0755
		if strings.Contains(string(path), ".") {
			mode = 0644
		}
		if err := wrapper.InsertEntry(ctx, &filer.Entry{FullPath: path, Attr: filer.Attr{Mode: mode}}); err != nil {
			t.Fatal(err)
		}
	}
	var walk func(dir util.FullPath) (found []string)
	walk = func(dir util.FullPath) (found []string) {
		if _, err := wrapper.ListDirectoryEntries(ctx, dir, "", true, 10, func(entry *filer.Entry) (bool, error) {
			found = append(found, string(entry.FullPath))
			if entry.IsDirectory() {
				found = append(found, walk(entry.FullPath)...)
			}
			return true, nil
		}); err != nil {
			t.Errorf("list %s: %v", dir, err)
		}
		return found
	}
	if got, want := walk("/"), []string{"/buckets", "/buckets/filemeta", "/buckets/photos", "/buckets/photos/a.jpg", "/other.txt"}; !slices.Equal(got, want) {
		t.Errorf("found %q, want %q", got, want)
	}

	if err := wrapper.DeleteFolderChildren(ctx, "/buckets/filemeta"); err != nil {
		t.Error(err)
	}
	if err := wrapper.DeleteEntry(ctx, "/buckets/filemeta"); err != nil {
		t.Error(err)
	}
	if got, want := walk("/"), []string{"/buckets", "/buckets/photos", "/buckets/photos/a.jpg", "/other.txt"}; !slices.Equal(got, want) {
		t.Errorf("after the delete: found %q, want %q", got, want)
	}
}

// A client may ask for the next directory before it has read all of the last
// one, and the store has one connection for both listings.
func TestListingInsideAListing(t *testing.T) {
	store := &SqliteStore{}
	if err := store.initialize(filepath.Join(t.TempDir(), "filer.db"), createTableSql, upsertQuerySql); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()

	ctx := context.Background()
	for _, path := range []util.FullPath{"/buckets/nested/a", "/buckets/nested/a/x", "/buckets/nested/b"} {
		if err := store.InsertEntry(ctx, &filer.Entry{FullPath: path}); err != nil {
			t.Fatal(err)
		}
	}
	var listed []string
	var list func(dir util.FullPath) error
	list = func(dir util.FullPath) error {
		_, err := store.ListDirectoryEntries(ctx, dir, "", true, 10, func(entry *filer.Entry) (bool, error) {
			if inUse := store.DB.Stats().InUse; inUse != 0 {
				t.Fatalf("%s is handed over with %d connections in use", entry.FullPath, inUse)
			}
			listed = append(listed, string(entry.FullPath))
			return true, list(entry.FullPath)
		})
		return err
	}
	if err := list("/buckets/nested"); err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(listed, " "), "/buckets/nested/a /buckets/nested/a/x /buckets/nested/b"; got != want {
		t.Errorf("listed %s, want %s", got, want)
	}
}

func TestListingLeavesOutChunks(t *testing.T) {
	store := &SqliteStore{}
	if err := store.initialize(filepath.Join(t.TempDir(), "filer.db"), createTableSql, upsertQuerySql); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestListingLeavesOutChunks(t, store, "/chunks")
}

func TestSqliteDSN(t *testing.T) {
	if got, want := sqliteDSN("/data/filer.db"), "/data/filer.db?_pragma=busy_timeout(10000)&_txlock=immediate"; got != want {
		t.Errorf("sqliteDSN = %q, want %q", got, want)
	}
	if got, want := sqliteDSN("file:/data/filer.db?cache=shared"), "file:/data/filer.db?cache=shared&_pragma=busy_timeout(10000)&_txlock=immediate"; got != want {
		t.Errorf("sqliteDSN with options = %q, want %q", got, want)
	}
	memory := sqliteDSN(":memory:")
	if !strings.HasPrefix(memory, "file:seaweedfs") || !strings.Contains(memory, "mode=memory&cache=shared") ||
		!strings.HasSuffix(memory, "&_pragma=busy_timeout(10000)&_txlock=immediate") {
		t.Errorf("sqliteDSN(:memory:) = %q, want a named shared-memory URI carrying the busy timeout", memory)
	}
}

// Both pools have to open the same database: the table is created on one and
// the key-value operations run on the other.
func TestInMemoryStoreSharesOneDatabase(t *testing.T) {
	store := &SqliteStore{}
	if err := store.initialize(":memory:", createTableSql, upsertQuerySql); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()

	ctx := context.Background()
	key := []byte("hardlink-00000001")
	if err := store.KvPut(ctx, key, []byte("value")); err != nil {
		t.Fatalf("KvPut: %v", err)
	}
	value, err := store.KvGet(ctx, key)
	if err != nil {
		t.Fatalf("KvGet: %v", err)
	}
	if string(value) != "value" {
		t.Errorf("KvGet = %q, want value", value)
	}
}

func TestForeignTable(t *testing.T) {
	store := &SqliteStore{}
	if err := store.initialize(filepath.Join(t.TempDir(), "filer.db"), createTableSql, upsertQuerySql); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestForeignTable(t, store, store.DB)
}

func TestBucketEvents(t *testing.T) {
	store_test.TestBucketEvents(t, func(t *testing.T) filer.FilerStore {
		store := &SqliteStore{}
		if err := store.initialize(filepath.Join(t.TempDir(), "filer.db"), createTableSql, upsertQuerySql); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(store.Shutdown)
		return store
	}, func(store filer.FilerStore, bucket string) bool {
		var tables int
		if err := store.(*SqliteStore).DB.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE name = ?", bucket).Scan(&tables); err != nil {
			t.Error(err)
		}
		return tables > 0
	})
	t.Run("shared", func(t *testing.T) {
		path, stores := filepath.Join(t.TempDir(), "filer.db"), [2]SqliteStore{}
		for i := range stores {
			if err := stores[i].initialize(path, createTableSql, upsertQuerySql); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(stores[i].Shutdown)
		}
		store_test.TestBucketEventsOfSharedStore(t, &stores[0], &stores[1])
	})
}

// No key-value write begins between a transaction's reads and its first write,
// which SQLite would then refuse at once.
func TestTransactionLocksOutKvWrites(t *testing.T) {
	store := &SqliteStore{}
	if err := store.initialize(filepath.Join(t.TempDir(), "filer.db"), createTableSql, upsertQuerySql); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	ctx := context.Background()
	entry := &filer.Entry{FullPath: "/dir/f", Attr: filer.Attr{Mode: 0644, Mtime: time.Now(), Crtime: time.Now()}}
	if err := store.InsertEntry(ctx, entry); err != nil {
		t.Fatal(err)
	}
	if _, err := store.KvDB.ExecContext(ctx, "PRAGMA busy_timeout = 0"); err != nil {
		t.Fatal(err)
	}

	txCtx, err := store.BeginTransaction(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer store.RollbackTransaction(txCtx)
	if _, err := store.FindEntry(txCtx, entry.FullPath); err != nil {
		t.Fatal(err)
	}
	if _, err := store.KvDB.ExecContext(ctx, "BEGIN IMMEDIATE"); err == nil || !strings.Contains(err.Error(), "database is locked") {
		t.Errorf("a key-value write began inside the transaction: %v", err)
	}
	if err := store.DeleteEntry(txCtx, entry.FullPath); err != nil {
		t.Fatal(err)
	}
	if err := store.CommitTransaction(txCtx); err != nil {
		t.Fatal(err)
	}
	if err := store.KvPut(ctx, []byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
}

func TestStoreConformance(t *testing.T) {
	config := viper.New()
	config.Set("sqlite.dbFile", filepath.Join(t.TempDir(), "filer.db")+"?_pragma=journal_mode(WAL)")
	store := &SqliteStore{}
	if err := store.Initialize(config, "sqlite."); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestFilerStoreConformance(t, store)
}

func TestInsertKeepsRowOfAnotherDirectory(t *testing.T) {
	config := viper.New()
	config.Set("sqlite.dbFile", filepath.Join(t.TempDir(), "filer.db"))
	store := &SqliteStore{}
	if err := store.Initialize(config, "sqlite."); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestInsertKeepsRowOfAnotherDirectory(t, store, store.DB, true)
}

// In an upsert "excluded" is the new row, also when the bucket has that name.
func TestOverwriteInBucketNamedExcluded(t *testing.T) {
	config := viper.New()
	config.Set("sqlite.dbFile", filepath.Join(t.TempDir(), "filer.db"))
	store := &SqliteStore{}
	if err := store.Initialize(config, "sqlite."); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	ctx := context.Background()
	const path = "/buckets/excluded/file"
	for _, size := range []uint64{1, 2} {
		if err := store.InsertEntry(ctx, &filer.Entry{FullPath: path, Attr: filer.Attr{Mode: 0644, FileSize: size}}); err != nil {
			t.Fatal(err)
		}
		found, err := store.FindEntry(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		if found.FileSize != size {
			t.Fatalf("found size %d after writing %d", found.FileSize, size)
		}
	}
}

func TestBucketTables(t *testing.T) {
	store := &SqliteStore{}
	if err := store.initialize(filepath.Join(t.TempDir(), "filer.db"), createTableSql, upsertQuerySql); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	if _, err := store.DB.Exec("PRAGMA journal_mode=WAL"); err != nil { // for its scan
		t.Fatal(err)
	}
	store_test.TestBucketTables(t, store, store.DB)
}
