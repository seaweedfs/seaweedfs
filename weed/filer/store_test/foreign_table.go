package store_test

import (
	"context"
	"database/sql"
	"os"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

// TestForeignTable checks a store that keeps each bucket in a table of its own
// next to a table of another application: a bucket of that name is refused, and
// a request to delete it leaves the table alone.
func TestForeignTable(t *testing.T, store filer.FilerStore, db *sql.DB) {
	ctx := context.Background()
	count := func(table string) (rows int, err error) {
		err = db.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&rows)
		return rows, err
	}
	bucket := func(name string) *filer.Entry {
		return &filer.Entry{FullPath: util.FullPath("/buckets/" + name), Attr: filer.Attr{Mode: os.ModeDir | 0755}}
	}
	remove := func(name string) {
		t.Helper()
		require.NoError(t, store.DeleteFolderChildren(ctx, util.FullPath("/buckets/"+name)))
		store.(filer.BucketAware).OnBucketDeletion(name)
	}

	// It has some of an entry's columns, but no directory.
	_, err := db.Exec("CREATE TABLE policies (path VARCHAR(255) PRIMARY KEY, name VARCHAR(255), meta VARCHAR(255))")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO policies VALUES ('/p1', 'p1', '{}')")
	require.NoError(t, err)

	require.Error(t, store.InsertEntry(ctx, bucket("policies")), "a bucket that cannot hold an object")
	store.(filer.BucketAware).OnBucketCreation("policies")
	_, err = store.ListDirectoryEntries(ctx, "/buckets/policies", "", true, 10, func(*filer.Entry) (bool, error) {
		t.Error("a row of the other application was listed")
		return true, nil
	})
	require.NoError(t, err, "a bucket from before the upgrade can be deleted")
	remove("policies")
	rows, err := count("policies")
	require.NoError(t, err, "the other application's table")
	require.Equal(t, 1, rows)

	require.NoError(t, store.InsertEntry(ctx, bucket("photos")))
	require.NoError(t, store.InsertEntry(ctx, &filer.Entry{FullPath: "/buckets/photos/a.jpg", Attr: filer.Attr{Mode: 0644}}))
	rows, err = count("photos")
	require.NoError(t, err)
	require.Equal(t, 1, rows)
	remove("photos")
	_, err = count("photos")
	require.Error(t, err, "a bucket's own table goes with it")
}
