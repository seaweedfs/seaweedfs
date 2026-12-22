package mysql2

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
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

// MySQL gives a statement up when it has waited too long for another
// transaction's lock, or at once to end a deadlock. The write runs again, and
// goes through when the lock is gone.
func TestInsertEntryOutlastsALock(t *testing.T) {
	db := store_test.NewMysqlTestDatabase(t)
	store := &MysqlStore2{}
	if err := store.initialize("", "", true, db.User, db.Password, db.Host, db.Port, db.Database, 10, 0, 60, false); err != nil {
		t.Fatal(err)
	}
	patient := store.DB
	defer patient.Close()
	impatient, err := sql.Open("mysql", fmt.Sprintf(CONNECTION_URL_PATTERN, db.User, db.Password, db.Host, db.Port, db.Database)+"&innodb_lock_wait_timeout=1")
	if err != nil {
		t.Fatal(err)
	}
	store.DB = impatient
	defer store.Shutdown()

	ctx := context.Background()
	other, err := patient.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Rollback()
	if _, err := other.ExecContext(ctx, "SELECT `name` FROM `filemeta` FOR UPDATE"); err != nil {
		t.Fatalf("lock the table's rows and gaps: %v", err)
	}
	retryable := store.RetryableErrorCallback
	if retryable == nil {
		t.Fatal("the store runs no write again")
	}
	gaveUp := false
	store.RetryableErrorCallback = func(err error) bool {
		gaveUp = true
		other.Rollback()
		return retryable(err)
	}

	entry := &filer.Entry{FullPath: "/dir/file", Attr: filer.Attr{Mode: 0o644, Mtime: time.Unix(1700000000, 0)}}
	if err := store.InsertEntry(ctx, entry); err != nil {
		t.Fatalf("InsertEntry gave up: %v", err)
	}
	if !gaveUp {
		t.Fatal("InsertEntry did not wait for the lock")
	}
	if _, err := store.FindEntry(ctx, entry.FullPath); err != nil {
		t.Errorf("FindEntry: %v", err)
	}
}
