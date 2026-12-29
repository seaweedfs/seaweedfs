//go:build (linux || darwin || windows) && sqlite

package weed_server

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/filer/sqlite"
)

// SQLite keeps each bucket in a table of its own, as the other SQL stores can.
func TestInodeIndexOnSqlite(t *testing.T) {
	store := &sqlite.SqliteStore{}
	require.NoError(t, store.Initialize(testConfig{"dbFile": filepath.Join(t.TempDir(), "filer.db")}, ""))
	t.Cleanup(store.Shutdown)
	_, err := store.DB.Exec("PRAGMA journal_mode=WAL") // for the scan
	require.NoError(t, err)
	testInodeIndex(t, store)
}
