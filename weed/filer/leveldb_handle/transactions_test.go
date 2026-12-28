package leveldb_handle

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/util"

	"github.com/seaweedfs/seaweedfs/weed/filer"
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

// What a transaction read in a bucket that was dropped since proves nothing
// about one made again under its name.
func TestCommitIsRefusedOnceADBItReadIsClosed(t *testing.T) {
	dropped, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	again, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	defer again.Close()
	s := &Transactions{}
	ctx, err := s.BeginTransaction(context.Background())
	require.NoError(t, err)
	_, err = s.Get(ctx, dropped, []byte("a"))
	require.ErrorIs(t, err, leveldb.ErrNotFound)
	require.NoError(t, dropped.Close())
	require.NoError(t, s.Write(ctx, again, [][]byte{[]byte("a")}, [][]byte{[]byte("1")}))
	require.ErrorIs(t, s.CommitTransaction(ctx), filer.ErrTransactionConflict)
	_, err = again.Get([]byte("a"), nil)
	require.ErrorIs(t, err, leveldb.ErrNotFound)
}

func TestCommitIsRefusedOnceADBItWroteIsClosed(t *testing.T) {
	kept, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	defer kept.Close()
	dropped, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	s := &Transactions{}
	ctx, err := s.BeginTransaction(context.Background())
	require.NoError(t, err)
	require.NoError(t, s.Write(ctx, kept, [][]byte{[]byte("a")}, [][]byte{[]byte("1")}))
	require.NoError(t, s.Write(ctx, dropped, [][]byte{[]byte("a")}, [][]byte{[]byte("1")}))
	require.NoError(t, dropped.Close())
	require.ErrorIs(t, s.CommitTransaction(ctx), filer.ErrTransactionConflict)
	_, err = kept.Get([]byte("a"), nil)
	require.ErrorIs(t, err, leveldb.ErrNotFound)
}

// A commit stopped by a failed write keeps what it wrote before, as the filer's
// writes did before there were transactions: a new name before the old one goes.
func TestCommitWritesInTheOrderTheyWereMade(t *testing.T) {
	failing, stor := openFailing(t)
	db, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, failing.Put([]byte("old"), []byte("1"), nil))
	s := &Transactions{}
	ctx, err := s.BeginTransaction(context.Background())
	require.NoError(t, err)
	require.NoError(t, s.Write(ctx, db, [][]byte{[]byte("new")}, [][]byte{[]byte("1")}))
	require.NoError(t, s.Write(ctx, failing, [][]byte{[]byte("old")}, [][]byte{nil}))
	stor.fail.Store(true)
	require.Error(t, s.CommitTransaction(ctx))
	expectValue(t, db, "new", "1")
	stor.fail.Store(false)
	expectValue(t, failing, "old", "1")
}

// A bucket dropped while a commit writes to it either takes the whole commit
// first or has the commit refused before any of it is written.
func TestCommitRacingAClose(t *testing.T) {
	for i := 0; i < 50; i++ {
		kept, err := OpenFile(t.TempDir(), nil)
		require.NoError(t, err)
		droppedDir := t.TempDir()
		dropped, err := OpenFile(droppedDir, nil)
		require.NoError(t, err)
		s := &Transactions{}
		ctx, err := s.BeginTransaction(context.Background())
		require.NoError(t, err)
		require.NoError(t, s.Write(ctx, kept, [][]byte{[]byte("a")}, [][]byte{[]byte("1")}))
		require.NoError(t, s.Write(ctx, dropped, [][]byte{[]byte("a")}, [][]byte{[]byte("1")}))
		closed := make(chan error)
		go func() { closed <- dropped.Close() }()
		err = s.CommitTransaction(ctx)
		require.NoError(t, <-closed)
		_, getErr := kept.Get([]byte("a"), nil)
		if err == nil {
			require.NoError(t, getErr)
			reopened, err := OpenFile(droppedDir, nil)
			require.NoError(t, err)
			expectValue(t, reopened, "a", "1")
			require.NoError(t, reopened.Close())
		} else {
			require.ErrorIs(t, err, filer.ErrTransactionConflict)
			require.ErrorIs(t, getErr, leveldb.ErrNotFound)
		}
		require.NoError(t, kept.Close())
	}
}

func TestReadAfterCommit(t *testing.T) {
	read, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	defer read.Close()
	written, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	defer written.Close()
	s := &Transactions{}
	ctx, err := s.BeginTransaction(context.Background())
	require.NoError(t, err)
	_, err = s.Get(ctx, read, []byte("a"))
	require.ErrorIs(t, err, leveldb.ErrNotFound)
	require.NoError(t, s.Write(ctx, written, [][]byte{[]byte("a")}, [][]byte{{1}}))
	require.NoError(t, s.CommitTransaction(ctx))
	_, err = s.Get(ctx, read, []byte("a"))
	require.ErrorIs(t, err, leveldb.ErrNotFound)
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
