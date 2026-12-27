package leveldb_handle

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/syndtr/goleveldb/leveldb/util"
)

func TestRunKeepsTheLastValueOfAKey(t *testing.T) {
	db, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	defer db.Close()
	s := &Transactions{}
	ctx, err := s.BeginTransaction(context.Background())
	require.NoError(t, err)
	for i := range byte(10) {
		require.NoError(t, s.Write(ctx, db, [][]byte{[]byte("a")}, [][]byte{{i}}))
	}
	runs := s.txnOf(ctx).runs
	require.Len(t, runs, 1)
	require.Len(t, runs[0].writes, 1)
	require.NoError(t, s.CommitTransaction(ctx))
	value, err := db.Get([]byte("a"), nil)
	require.NoError(t, err)
	require.Equal(t, []byte{9}, value)
}

func TestTransactionKeepsItsOwnValues(t *testing.T) {
	db, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	defer db.Close()
	s := &Transactions{}
	ctx, err := s.BeginTransaction(context.Background())
	require.NoError(t, err)
	value := []byte("old")
	require.NoError(t, s.Write(ctx, db, [][]byte{[]byte("a"), []byte("empty"), []byte("gone")}, [][]byte{value, {}, nil}))
	copy(value, "new")
	require.NoError(t, s.CommitTransaction(ctx))
	stored, err := db.Get([]byte("a"), nil)
	require.NoError(t, err)
	require.Equal(t, "old", string(stored))
	_, err = db.Get([]byte("empty"), nil)
	require.NoError(t, err)
}

// Renaming a tree lists each of its directories while the writes pile up.
func BenchmarkScanAmongWrites(b *testing.B) {
	db, err := OpenFile(b.TempDir(), nil)
	require.NoError(b, err)
	defer db.Close()
	s := &Transactions{}
	ctx, err := s.BeginTransaction(context.Background())
	require.NoError(b, err)
	for i := 0; b.Loop(); i++ {
		dir := fmt.Appendf(nil, "%08d/", i)
		require.NoError(b, s.Write(ctx, db, [][]byte{append(dir, 'a')}, [][]byte{{1}}))
		require.NoError(b, s.Scan(ctx, db, util.BytesPrefix(dir), func(key, value []byte) bool { return true }))
	}
}
