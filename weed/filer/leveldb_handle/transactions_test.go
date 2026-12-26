package leveldb_handle

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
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
