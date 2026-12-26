package postgres2

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer/postgres"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
)

func TestStoreConformance(t *testing.T) {
	store := &PostgresStore2{}
	conn := postgres.Connection{DSNOptions: store_test.NewPostgresTestDatabase(t), MaxIdle: 10, MaxLifetimeSeconds: 60}
	if err := store.initialize("", "", true, conn); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestFilerStoreConformance(t, store)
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
