package postgres_flat

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
	"github.com/seaweedfs/seaweedfs/weed/filer/postgres"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/pgxutil"
)

func newTestStore(t *testing.T, db pgxutil.DSNOptions) *PostgresFlatStore {
	store := &PostgresFlatStore{}
	if err := store.initialize("", "", true, postgres.Connection{DSNOptions: db, MaxIdle: 10, MaxLifetimeSeconds: 60}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Shutdown)
	return store
}

func TestStoreConformance(t *testing.T) {
	store := newTestStore(t, store_test.NewPostgresTestDatabase(t))
	defer abstract_sql.SetScanPageSizeForTest(abstract_sql.SetScanPageSizeForTest(3))
	store_test.TestFilerStoreConformance(t, store)
	store_test.TestLockedRead(t, store)
}

func TestRowsAreKeyedByObjectKey(t *testing.T) {
	store := newTestStore(t, store_test.NewPostgresTestDatabase(t))
	ctx := context.Background()
	store.OnBucketCreation("photos")
	for _, p := range []string{"/buckets/photos/2026/01/a.jpg", "/topics/t.log"} {
		if err := store.InsertEntry(ctx, &filer.Entry{FullPath: util.FullPath(p)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.KvPut(ctx, []byte("hardlink-id"), []byte("record")); err != nil {
		t.Fatal(err)
	}
	for table, want := range map[string]string{"photos": "/2026/01/a.jpg", abstract_sql.DEFAULT_TABLE: "/topics/t.log"} {
		var path, directory, name string
		if err := store.DB.QueryRow(`SELECT path, directory, name FROM "`+table+`"`).Scan(&path, &directory, &name); err != nil {
			t.Fatalf("%s: %v", table, err)
		}
		if path != want || directory+"/"+name != want {
			t.Errorf("%s row is %q (%q, %q), want %q", table, path, directory, name, want)
		}
	}
	var kvRows int
	if err := store.DB.QueryRow(`SELECT count(*) FROM "` + kvTable + `"`).Scan(&kvRows); err != nil || kvRows != 1 {
		t.Fatalf("%s holds %d rows, %v", kvTable, kvRows, err)
	}
}

func TestRefusesAnotherLayout(t *testing.T) {
	db := store_test.NewPostgresTestDatabase(t)
	old := &abstract_sql.AbstractSqlStore{}
	if err := (postgres.Connection{DSNOptions: db}).Open(old); err != nil {
		t.Fatal(err)
	}
	defer old.Shutdown()
	if _, err := old.DB.Exec(strings.ReplaceAll(postgres.DefaultCreateTableQuery, "%s", abstract_sql.DEFAULT_TABLE)); err != nil {
		t.Fatal(err)
	}
	store := &PostgresFlatStore{}
	err := store.initialize("", "", true, postgres.Connection{DSNOptions: db})
	if err == nil || !strings.Contains(err.Error(), "no path column") {
		t.Fatalf("initialize over a postgres2 table: %v", err)
	}
	store.Shutdown()
}

// TestFindsTheTableAlongTheSearchPath keeps the tables in the second of two
// schemas: the store's queries reach them there, and so must the layout check.
func TestFindsTheTableAlongTheSearchPath(t *testing.T) {
	tables := store_test.NewPostgresTestDatabase(t)
	newTestStore(t, tables)
	opts := tables
	opts.Schema = store_test.NewPostgresTestDatabase(t).Schema + "," + tables.Schema
	store := &PostgresFlatStore{}
	if err := store.initialize("false", "", true, postgres.Connection{DSNOptions: opts}); err != nil {
		t.Fatalf("initialize without DDL, tables second on the search path: %v", err)
	}
	defer store.Shutdown()
	ctx := context.Background()
	entry := &filer.Entry{FullPath: util.FullPath("/dir/k"), Attr: filer.Attr{Mode: 0644}}
	if err := store.InsertEntry(ctx, entry); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FindEntry(ctx, entry.FullPath); err != nil {
		t.Fatal(err)
	}
}

// TestChecksTheOrderOfTheTableAlongTheSearchPath keeps byte-ordered tables in
// the second of two schemas of a locale-ordered database: the ordering check
// must read those columns, not fall back to the database's order.
func TestChecksTheOrderOfTheTableAlongTheSearchPath(t *testing.T) {
	tables := store_test.NewPostgresTestDatabase(t)
	first := newTestStore(t, tables)
	var dbCollate string
	if err := first.DB.QueryRow(`SELECT datcollate FROM pg_database WHERE datname = current_database()`).Scan(&dbCollate); err != nil {
		t.Fatal(err)
	}
	if strings.HasPrefix(strings.ToLower(dbCollate), "c") || strings.EqualFold(dbCollate, "posix") {
		t.Skipf("database collation %q is byte-ordered already", dbCollate)
	}
	opts := tables
	opts.Schema = store_test.NewPostgresTestDatabase(t).Schema + "," + tables.Schema
	store := &PostgresFlatStore{}
	if err := store.initialize("false", "", true, postgres.Connection{DSNOptions: opts}); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	if store.SqlGenerator.(*postgres.SqlGenPostgresFlat).ForceBinaryCollation {
		t.Fatalf("the tables' columns are COLLATE \"C\", but listings sort as if they followed the database's %q", dbCollate)
	}
}

func TestRefusesAMissingTableWithoutDDL(t *testing.T) {
	store := &PostgresFlatStore{}
	err := store.initialize("false", "", true, postgres.Connection{DSNOptions: store_test.NewPostgresTestDatabase(t)})
	if err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("initialize without DDL on an empty schema: %v", err)
	}
	store.Shutdown()
}

func TestLocalePathColumnListsInByteOrder(t *testing.T) {
	store := &PostgresFlatStore{}
	createTable := `CREATE TABLE IF NOT EXISTS "%s" (path TEXT PRIMARY KEY, directory TEXT NOT NULL, name TEXT NOT NULL, meta bytea)`
	conn := postgres.Connection{DSNOptions: store_test.NewPostgresTestDatabase(t), MaxIdle: 10, MaxLifetimeSeconds: 60}
	if err := store.initialize(createTable, "", true, conn); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Shutdown)
	store_test.TestFilerStoreConformance(t, store)
}

// TestListsChildrenBetweenSubtrees lists directories whose children sort
// between the rows of their siblings' subtrees, as versioned objects do.
func TestListsChildrenBetweenSubtrees(t *testing.T) {
	store := newTestStore(t, store_test.NewPostgresTestDatabase(t))
	ctx := context.Background()
	store.OnBucketCreation("bkt")
	children := map[string][]string{}
	add := func(p string) {
		if err := store.InsertEntry(ctx, &filer.Entry{FullPath: util.FullPath(p), Attr: filer.Attr{Mode: 0644}}); err != nil {
			t.Fatal(err)
		}
		dir, name := util.FullPath(p).DirAndName()
		children[dir] = append(children[dir], name)
	}
	for _, dir := range []string{"/d", "/d/", "/buckets/bkt", "/buckets/bkt/k", "/buckets/bkt/k/"} {
		for _, name := range []string{"a", "a-b", "a0", "big", "deep", "f1", "f2", "obj.versions", "obj", "z"} {
			add(dir + "/" + name)
		}
		for i := 0; i < 3; i++ {
			add(fmt.Sprintf("%s/a/x%d", dir, i))
			add(fmt.Sprintf("%s/obj.versions/v%d", dir, i))
		}
		for i := 0; i < 40; i++ {
			add(fmt.Sprintf("%s/big/f%02d", dir, i))
		}
		add(dir + "/deep/x")
		add(dir + "/deep/x/y")
		add(dir + "/deep/x/y/z")
	}
	for dir := range children {
		sort.Strings(children[dir])
	}

	list := func(dir, start string, inclusive bool, limit int64, prefix string) (names []string) {
		_, err := store.ListDirectoryPrefixedEntries(ctx, util.FullPath(dir), start, inclusive, limit, prefix, func(entry *filer.Entry) (bool, error) {
			if _, err := store.FindEntry(ctx, entry.FullPath); err != nil {
				return false, fmt.Errorf("%s: %w", entry.FullPath, err)
			}
			names = append(names, entry.Name())
			return true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return names
	}
	want := func(dir, start string, inclusive bool, limit int64, prefix string) (names []string) {
		for _, name := range children[dir] {
			if (name > start || inclusive && name == start) && strings.HasPrefix(name, prefix) && int64(len(names)) <= limit {
				names = append(names, name)
			}
		}
		return names
	}
	for _, batches := range [][3]int{{1, 4, 3}, {2, 3, 1}, {8, 4096, 64}} {
		prevMin, prevMax, prevSkip := abstract_sql.SetPathListBatchesForTest(int64(batches[0]), int64(batches[1]), batches[2])
		for _, dir := range []string{"/d", "/d/", "/d//", "/d/big", "/d/deep", "/buckets/bkt", "/buckets/bkt/k", "/buckets/bkt/k/", "/buckets/bkt/k//", "/buckets/bkt/obj.versions", "/"} {
			for _, start := range []string{"", "a", "a-b", "big", "obj", "obj.versions", "zz"} {
				for _, prefix := range []string{"", "a", "obj", "f"} {
					for _, limit := range []int64{0, 1, 2, 5, 1000} {
						for _, inclusive := range []bool{false, true} {
							got, expected := list(dir, start, inclusive, limit, prefix), want(dir, start, inclusive, limit, prefix)
							if strings.Join(got, ",") != strings.Join(expected, ",") {
								t.Fatalf("batches %v: list %s from %q (inclusive %v) prefix %q limit %d = %v, want %v", batches, dir, start, inclusive, prefix, limit, got, expected)
							}
						}
					}
				}
			}
		}
		abstract_sql.SetPathListBatchesForTest(prevMin, prevMax, prevSkip)
	}

	// Within a transaction the callback may query on the listing's connection.
	txCtx, err := store.BeginTransaction(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer store.RollbackTransaction(txCtx)
	var names []string
	if _, err = store.ListDirectoryEntries(txCtx, "/d", "", false, 100, func(entry *filer.Entry) (bool, error) {
		if _, err := store.FindEntry(txCtx, entry.FullPath); err != nil {
			return false, err
		}
		names = append(names, entry.Name())
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if strings.Join(names, ",") != strings.Join(children["/d"], ",") {
		t.Fatalf("list in a transaction = %v, want %v", names, children["/d"])
	}
}

func TestDeleteFolderChildrenKeepsTheRestOfTheRange(t *testing.T) {
	store := newTestStore(t, store_test.NewPostgresTestDatabase(t))
	ctx := context.Background()
	paths := []string{"/a", "/a-b", "/a/x", "/a/y", "/a/y/z", "/a0", "/top"}
	for _, p := range paths {
		if err := store.InsertEntry(ctx, &filer.Entry{FullPath: util.FullPath(p), Attr: filer.Attr{Mode: 0644}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.DeleteFolderChildren(ctx, "/a"); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteFolderChildren(ctx, "/"); err != nil {
		t.Fatal(err)
	}
	for _, p := range paths {
		_, err := store.FindEntry(ctx, util.FullPath(p))
		if kept := p == "/a/y/z"; kept != (err == nil) {
			t.Errorf("%s: kept %v, find error %v", p, kept, err)
		}
	}
}

func TestTableHasOnlyThePathIndex(t *testing.T) {
	store := newTestStore(t, store_test.NewPostgresTestDatabase(t))
	store.OnBucketCreation("bkt")
	if err := store.InsertEntry(context.Background(), &filer.Entry{FullPath: "/buckets/bkt/k"}); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{abstract_sql.DEFAULT_TABLE, "bkt"} {
		var indexes int
		if err := store.DB.QueryRow(`SELECT count(*) FROM pg_index WHERE indrelid = to_regclass($1)`, table).Scan(&indexes); err != nil || indexes != 1 {
			t.Fatalf("%s has %d indexes, %v", table, indexes, err)
		}
	}
}

// TestScanFindsEveryBucketTable scans from a store whose bucket cache is
// empty, so every bucket table must come from listing /buckets.
func TestScanFindsEveryBucketTable(t *testing.T) {
	db := store_test.NewPostgresTestDatabase(t)
	writer := newTestStore(t, db)
	ctx := context.Background()
	insert := func(p string, mode os.FileMode) {
		if err := writer.InsertEntry(ctx, &filer.Entry{FullPath: util.FullPath(p), Attr: filer.Attr{Mode: mode}}); err != nil {
			t.Fatal(err)
		}
	}
	var want []string
	for _, bucket := range []string{"abc", "abc-d", "abc.d", "abc0", "abcd", "abe"} {
		writer.OnBucketCreation(bucket)
		insert("/buckets/"+bucket, os.ModeDir|0755)
		insert("/buckets/"+bucket+"/obj", 0644)
		want = append(want, "/buckets/"+bucket, "/buckets/"+bucket+"/obj")
	}
	insert("/buckets/.system/x", 0644)
	insert("/bucketsx", 0644)
	want = append(want, "/buckets/.system/x", "/bucketsx")

	defer abstract_sql.SetScanPageSizeForTest(abstract_sql.SetScanPageSizeForTest(2))
	reader := newTestStore(t, db)
	var got []string
	if err := reader.ScanEntries(ctx, "/", func(ctx context.Context, entry *filer.Entry) error {
		got = append(got, string(entry.FullPath))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	sort.Strings(got)
	sort.Strings(want)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("scan found %v, want %v", got, want)
	}
}

func TestForeignTable(t *testing.T) {
	store := newTestStore(t, store_test.NewPostgresTestDatabase(t))
	store_test.TestForeignTable(t, store, store.DB)
}

func TestBucketTables(t *testing.T) {
	store := &PostgresFlatStore{}
	conn := postgres.Connection{DSNOptions: store_test.NewPostgresTestDatabase(t), MaxIdle: 1, MaxOpen: 1, MaxLifetimeSeconds: 60}
	if err := store.initialize("", "", true, conn); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestBucketTables(t, store, store.DB)
}
