package postgres2

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
)

func TestStoreConformance(t *testing.T) {
	db := store_test.NewPostgresTestDatabase(t)
	store := &PostgresStore2{}
	if err := store.initialize("", "", true, db.User, db.Password, db.Hostname, db.Port, db.Database, db.Schema, db.SSLMode, "", "", "", "", false, 10, 0, 60); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestFilerStoreConformance(t, store)
}
