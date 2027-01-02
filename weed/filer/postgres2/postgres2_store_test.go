package postgres2

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/command/scaffold"
	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
	"github.com/seaweedfs/seaweedfs/weed/filer/postgres"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/spf13/viper"
)

func TestStoreConformance(t *testing.T) {
	store := &PostgresStore2{}
	conn := postgres.Connection{DSNOptions: store_test.NewPostgresTestDatabase(t), MaxIdle: 10, MaxLifetimeSeconds: 60}
	if err := store.initialize("", "", true, conn); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestFilerStoreConformance(t, store)
	store_test.TestLockedRead(t, store)
}

func TestForeignTable(t *testing.T) {
	store := &PostgresStore2{}
	conn := postgres.Connection{DSNOptions: store_test.NewPostgresTestDatabase(t), MaxIdle: 10, MaxLifetimeSeconds: 60}
	if err := store.initialize("", "", true, conn); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestForeignTable(t, store, store.DB)
}

func TestInsertKeepsRowOfAnotherDirectory(t *testing.T) {
	config := viper.New()
	config.SetConfigType("toml")
	if err := config.ReadConfig(strings.NewReader(scaffold.Filer)); err != nil {
		t.Fatal(err)
	}
	createTable := strings.Replace(postgres.DefaultCreateTableQuery, "meta bytea,", "meta bytea, updated TIMESTAMPTZ,", 1)
	for name, upsertQuery := range map[string]string{
		"default":  "",
		"scaffold": config.GetString("postgres2.upsertQuery"),
		"time":     config.GetString("postgres2.upsertQuery") + ", updated = NOW()",
		"where":    `INSERT INTO "%s" (dirhash,name,directory,meta) VALUES($1,$2,$3,$4) ON CONFLICT (dirhash,name) DO UPDATE SET directory=EXCLUDED.directory, meta=EXCLUDED.meta WHERE true`,
		"disabled": "disabled",
	} {
		t.Run(name, func(t *testing.T) {
			store := &PostgresStore2{}
			conn := postgres.Connection{DSNOptions: store_test.NewPostgresTestDatabase(t), MaxIdle: 10, MaxLifetimeSeconds: 60}
			if err := store.initialize(createTable, upsertQuery, name != "disabled", conn); err != nil {
				t.Fatal(err)
			}
			defer store.Shutdown()
			store_test.TestInsertKeepsRowOfAnotherDirectory(t, store, store.DB, name != "disabled")
		})
	}
}

// In an upsert "excluded" is the new row, also when the table has that name.
func TestInsertIntoTableNamedExcluded(t *testing.T) {
	store := &PostgresStore2{}
	conn := postgres.Connection{DSNOptions: store_test.NewPostgresTestDatabase(t), MaxIdle: 10, MaxLifetimeSeconds: 60}
	if err := store.initialize("", "", true, conn); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	if _, err := store.DB.Exec(store.GetSqlCreateTable("excluded")); err != nil {
		t.Fatal(err)
	}
	for _, write := range []struct {
		directory string
		rows      int64
	}{{"/first", 1}, {"/second", 0}, {"/first", 1}} {
		statement, args := store.GetSqlInsert("excluded", abstract_sql.RowKey{DirHash: 1, Name: "name", Directory: write.directory}, []byte("meta"))
		result, err := store.DB.Exec(statement, args...)
		if err != nil {
			t.Fatal(err)
		}
		if rows, _ := result.RowsAffected(); rows != write.rows {
			t.Fatalf("a write of %s changed %d rows, want %d", write.directory, rows, write.rows)
		}
	}
}

func TestBucketTables(t *testing.T) {
	store := &PostgresStore2{}
	conn := postgres.Connection{DSNOptions: store_test.NewPostgresTestDatabase(t), MaxIdle: 1, MaxOpen: 1, MaxLifetimeSeconds: 60}
	if err := store.initialize("", "", true, conn); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestBucketTables(t, store, store.DB)
}
