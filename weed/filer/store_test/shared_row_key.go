package store_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

// TestInsertKeepsRowOfAnotherDirectory checks a store whose rows are keyed by
// the hash of their directory and their name: a write whose key belongs to a
// row of another directory is refused and leaves that row as it is. With
// upserts, one to a row of its own directory replaces it.
func TestInsertKeepsRowOfAnotherDirectory(t *testing.T, store filer.FilerStore, db *sql.DB, upserts bool) {
	ctx := context.Background()
	file := func(path util.FullPath, size uint64) *filer.Entry {
		return &filer.Entry{FullPath: path, Attr: filer.Attr{Mode: 0644, FileSize: size}}
	}
	// hold puts a row of /first at the key.
	hold := func(dirHash int64, name string) (stillHeld func()) {
		t.Helper()
		row := func() (directory string, meta []byte) {
			require.NoError(t, db.QueryRow(fmt.Sprintf("SELECT directory, meta FROM filemeta WHERE dirhash = %d AND name = '%s'", dirHash, name)).Scan(&directory, &meta))
			return
		}
		require.NoError(t, store.InsertEntry(ctx, file(util.NewFullPath("/first", name), 1)))
		_, err := db.Exec(fmt.Sprintf("UPDATE filemeta SET dirhash = %d WHERE name = '%s'", dirHash, name))
		require.NoError(t, err)
		_, before := row()
		return func() {
			t.Helper()
			directory, meta := row()
			require.Equal(t, "/first", directory)
			require.Equal(t, before, meta)
		}
	}

	entryHeld := hold(util.HashStringToLong("/second"), "name")
	err := store.InsertEntry(ctx, file("/second/name", 2))
	require.Error(t, err)
	if upserts {
		require.ErrorIs(t, err, abstract_sql.ErrRowOfAnotherDirectory)
	}
	entryHeld()

	txCtx, err := store.BeginTransaction(ctx)
	require.NoError(t, err)
	require.Error(t, store.InsertEntry(txCtx, file("/second/name", 2)))
	require.NoError(t, store.RollbackTransaction(txCtx))
	entryHeld()

	key := []byte("12345678key")
	_, dirHash, name := abstract_sql.GenDirAndName(key)
	kvHeld := hold(dirHash, name)
	require.Error(t, store.KvPut(ctx, key, []byte("value")))
	kvHeld()
	txCtx, err = store.BeginTransaction(ctx)
	require.NoError(t, err)
	require.Error(t, store.KvPut(txCtx, key, []byte("value")))
	require.NoError(t, store.RollbackTransaction(txCtx))
	kvHeld()

	// MySQL counts a row that gets the value it has as not written.
	for i, size := range []uint64{3, 3, 4} {
		require.NoError(t, store.KvPut(ctx, []byte("12345678other"), []byte{byte(size)}))
		if i > 0 && !upserts {
			continue
		}
		require.NoError(t, store.InsertEntry(ctx, file("/second/other", size)))
		found, err := store.FindEntry(ctx, "/second/other")
		require.NoError(t, err)
		require.Equal(t, size, found.FileSize)
	}
}
