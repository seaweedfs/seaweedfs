package mysql

import (
	"database/sql"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
)

// A dsn can ask MySQL to count the rows a statement found, not those it changed.
func TestInsertKeepsRowOfAnotherDirectory(t *testing.T) {
	db := store_test.NewMysqlTestDatabase(t)
	dsn := fmt.Sprintf(CONNECTION_URL_PATTERN, db.User, db.Password, db.Host, db.Port, db.Database) + "&clientFoundRows=true"
	conn, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Exec(fmt.Sprintf(DefaultCreateTableQuery, "filemeta")); err != nil {
		t.Fatal(err)
	}
	store := &MysqlStore{}
	if err := store.initialize(dsn, "", true, "", "", "", 0, "", 10, 0, 60, false, false, "", "", "", false, ""); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestInsertKeepsRowOfAnotherDirectory(t, store, store.DB, true)
}
