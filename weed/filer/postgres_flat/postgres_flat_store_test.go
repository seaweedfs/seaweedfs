package postgres_flat

import (
	"context"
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
	createTable := `CREATE TABLE IF NOT EXISTS "%s" (path TEXT PRIMARY KEY, directory TEXT COLLATE "C" NOT NULL, name TEXT COLLATE "C" NOT NULL, meta bytea, UNIQUE (directory, name))`
	conn := postgres.Connection{DSNOptions: store_test.NewPostgresTestDatabase(t), MaxIdle: 10, MaxLifetimeSeconds: 60}
	if err := store.initialize(createTable, "", true, conn); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Shutdown)
	store_test.TestFilerStoreConformance(t, store)
}
