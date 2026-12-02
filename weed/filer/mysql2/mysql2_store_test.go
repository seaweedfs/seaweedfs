package mysql2

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
)

func TestStoreConformance(t *testing.T) {
	db := store_test.NewMysqlTestDatabase(t)
	store := &MysqlStore2{}
	if err := store.initialize("", "", true, db.User, db.Password, db.Host, db.Port, db.Database, 10, 0, 60, false); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestFilerStoreConformance(t, store)
}
