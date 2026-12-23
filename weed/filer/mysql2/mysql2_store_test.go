package mysql2

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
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

// Another transaction's lock on the gap a new record goes into holds up its
// insert but not the update after it, which finds no row to change. A write
// that gave up waiting has stored nothing, and says so.
func TestKvPutThatGaveUpOnALockFails(t *testing.T) {
	db := store_test.NewMysqlTestDatabase(t)
	store := &MysqlStore2{}
	if err := store.initialize("", "", true, db.User, db.Password, db.Host, db.Port, db.Database, 10, 0, 60, false); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	impatient, err := sql.Open("mysql", fmt.Sprintf(CONNECTION_URL_PATTERN, db.User, db.Password, db.Host, db.Port, db.Database)+"&innodb_lock_wait_timeout=1")
	if err != nil {
		t.Fatal(err)
	}
	defer impatient.Close()
	store.KvDB = impatient

	ctx := context.Background()
	key, value := []byte("hard-link-id"), []byte("record")
	directory, dirHash, name := abstract_sql.GenDirAndName(key)

	other, err := store.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Rollback()
	var held []byte
	if err := other.QueryRowContext(ctx, "SELECT `meta` FROM `filemeta` WHERE `dirhash` = ? AND `name` = ? AND `directory` = ? FOR UPDATE", dirHash, name, directory).Scan(&held); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("lock the gap: %v", err)
	}

	putErr := store.KvPut(ctx, key, value)
	if stored, err := store.KvGet(ctx, key); !errors.Is(err, filer.ErrKvNotFound) {
		t.Fatalf("KvGet = %q, %v; the write went through the lock", stored, err)
	}
	if putErr == nil {
		t.Error("KvPut reported a record as stored that no row holds")
	}

	if err := other.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := store.KvPut(ctx, key, value); err != nil {
		t.Errorf("KvPut once the lock is gone: %v", err)
	}
	if stored, err := store.KvGet(ctx, key); err != nil || string(stored) != string(value) {
		t.Errorf("KvGet = %q, %v, want %q", stored, err, value)
	}
}
