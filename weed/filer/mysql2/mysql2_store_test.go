package mysql2

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/command/scaffold"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
	"github.com/seaweedfs/seaweedfs/weed/filer/mysql"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/spf13/viper"
)

func TestStoreConformance(t *testing.T) {
	db := store_test.NewMysqlTestDatabase(t)
	store := &MysqlStore2{}
	if err := store.initialize("", "", true, db.User, db.Password, db.Host, db.Port, db.Database, 10, 0, 60, false); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestFilerStoreConformance(t, store)
	store_test.TestLockedRead(t, store)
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

func TestForeignTable(t *testing.T) {
	db := store_test.NewMysqlTestDatabase(t)
	store := &MysqlStore2{}
	if err := store.initialize("", "", true, db.User, db.Password, db.Host, db.Port, db.Database, 10, 0, 60, false); err != nil {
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
	createTable := strings.Replace(mysql.DefaultCreateTableQuery, "`meta` LONGBLOB,", "`meta` LONGBLOB, `updated` DATETIME(6),", 1)
	for name, upsertQuery := range map[string]string{
		"default":  "",
		"scaffold": config.GetString("mysql2.upsertQuery"),
		"time":     config.GetString("mysql2.upsertQuery") + ", `updated` = NOW(6)",
		"columns":  "INSERT INTO `%s` (`dirhash`,`name`,`directory`,`meta`) VALUES (?,?,?,?) ON DUPLICATE KEY UPDATE `directory` = VALUES(`directory`), `meta` = VALUES(`meta`), updated = CURRENT_TIMESTAMP;",
		"replace":  "REPLACE INTO `%s` (`dirhash`,`name`,`directory`,`meta`) VALUES (?,?,?,?)",
		"disabled": "disabled",
	} {
		t.Run(name, func(t *testing.T) {
			db := store_test.NewMysqlTestDatabase(t)
			store := &MysqlStore2{}
			if err := store.initialize(createTable, upsertQuery, name != "disabled", db.User, db.Password, db.Host, db.Port, db.Database, 10, 0, 60, false); err != nil {
				t.Fatal(err)
			}
			defer store.Shutdown()
			store_test.TestInsertKeepsRowOfAnotherDirectory(t, store, store.DB, true)
		})
	}
}

func TestBucketTables(t *testing.T) {
	db := store_test.NewMysqlTestDatabase(t)
	store := &MysqlStore2{}
	if err := store.initialize("", "", true, db.User, db.Password, db.Host, db.Port, db.Database, 1, 1, 60, false); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestBucketTables(t, store, store.DB)
}
