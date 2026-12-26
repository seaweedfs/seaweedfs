package leveldb_handle

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/storage"

	"github.com/seaweedfs/seaweedfs/weed/filer"
)

func contents(t *testing.T, db *DB) map[string]string {
	t.Helper()
	iter := db.NewIterator(nil, nil)
	defer iter.Release()
	all := map[string]string{}
	for iter.Next() {
		all[string(iter.Key())] = string(iter.Value())
	}
	require.NoError(t, iter.Error())
	return all
}

func readLog(t *testing.T, db *DB, after uint64) (records []LogRecord) {
	t.Helper()
	require.NoError(t, db.ReadLog(after, func(r LogRecord) bool { records = append(records, r); return true }))
	return records
}

func put(t *testing.T, s *Transactions, ctx context.Context, db *DB, key, value string) {
	t.Helper()
	var v []byte
	if value != "" {
		v = []byte(value)
	}
	require.NoError(t, s.Write(ctx, db, [][]byte{[]byte(key)}, [][]byte{v}))
}

func TestChangeLogMakesTheSameDb(t *testing.T) {
	ctx, s, dir := context.Background(), &Transactions{}, t.TempDir()
	owner, err := OpenFile(dir, nil)
	require.NoError(t, err)
	other, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	defer other.Close()

	require.NoError(t, owner.StartLog(3))
	put(t, s, ctx, owner, "a", "1")
	txCtx, err := s.BeginTransaction(ctx)
	require.NoError(t, err)
	put(t, s, txCtx, owner, "b", "1")
	put(t, s, txCtx, owner, "a", "")
	require.NoError(t, s.CommitTransaction(txCtx))
	require.Len(t, readLog(t, owner, 0), 2, "a transaction is one record")

	// another owner goes on where the log is, over a restart and an idle close
	owner.StopLog()
	require.NoError(t, owner.Close())
	owner, err = OpenFile(dir, nil)
	require.NoError(t, err)
	defer owner.Close()
	require.Error(t, owner.StartLog(2))
	require.NoError(t, owner.StartLog(4))
	put(t, s, ctx, owner, "c", "1")
	owner.CloseIfUnused()
	require.True(t, owner.CloseIfUnused())
	put(t, s, ctx, owner, "d", "1")

	records := readLog(t, owner, 0)
	require.Len(t, records, 4)
	require.Equal(t, []uint64{3, 3, 4, 4}, []uint64{records[0].Term, records[1].Term, records[2].Term, records[3].Term})
	require.ErrorIs(t, other.ApplyLog(records[1], nil), ErrLogGap)
	for _, record := range records {
		require.NoError(t, other.ApplyLog(record, nil))
	}
	require.ErrorIs(t, other.ApplyLog(records[3], nil), ErrLogGap)
	require.ErrorIs(t, other.ApplyLog(LogRecord{Position: 5, Term: 3}, nil), ErrLogGap)
	require.Equal(t, contents(t, owner), contents(t, other))

	require.NoError(t, owner.TrimLog(2))
	require.ErrorIs(t, owner.ReadLog(1, func(LogRecord) bool { return true }), ErrLogTrimmed)
	require.Len(t, readLog(t, owner, 2), 2)
	require.NoError(t, owner.TrimLog(math.MaxUint64))
	last, err := owner.LastLog()
	require.NoError(t, err)
	require.Equal(t, uint64(4), last.Position)
	require.Len(t, readLog(t, owner, 3), 1)
}

func TestChangeLogHasNoGapUnderConcurrentWrites(t *testing.T) {
	ctx, s := context.Background(), &Transactions{}
	db, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.StartLog(1))
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 100 {
				writeCtx := ctx
				if i%2 == 0 {
					writeCtx, _ = s.BeginTransaction(ctx)
				}
				if err := s.Write(writeCtx, db, [][]byte{fmt.Appendf(nil, "%d.%d", w, i)}, [][]byte{{1}}); err != nil {
					t.Error(err)
				}
				if err := s.CommitTransaction(writeCtx); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	for after := uint64(0); after < 800; {
		added, err := db.LogAdded(after)
		require.NoError(t, err)
		<-added
		for _, record := range readLog(t, db, after) {
			after = record.Position
		}
	}
	wg.Wait()
	require.Len(t, readLog(t, db, 0), 800)
}

// A failed write may be in the db all the same.
func TestChangeLogAfterAFailedWrite(t *testing.T) {
	defer func(interval time.Duration) { reopenInterval = interval }(reopenInterval)
	reopenInterval = 0
	ctx, s := filer.WithSyncWrite(context.Background()), &Transactions{}
	for name, failure := range map[string]func(*failingStorage) *atomic.Bool{
		"write": func(st *failingStorage) *atomic.Bool { return &st.fail },
		"sync":  func(st *failingStorage) *atomic.Bool { return &st.failSync },
	} {
		t.Run(name, func(t *testing.T) {
			st := &failingStorage{Storage: storage.NewMemStorage()}
			db, err := Open(st, nil)
			require.NoError(t, err)
			defer db.Close()
			require.NoError(t, db.StartLog(1))
			put(t, s, ctx, db, "a", "1")
			failure(st).Store(true)
			require.Error(t, s.Write(ctx, db, [][]byte{[]byte("b")}, [][]byte{{1}}))
			failure(st).Store(false)
			require.Eventually(t, func() bool { return s.Write(ctx, db, [][]byte{[]byte("c")}, [][]byte{{1}}) == nil }, 5*time.Second, time.Millisecond)

			logged := map[string]bool{}
			for _, record := range readLog(t, db, 0) {
				batch := new(leveldb.Batch)
				require.NoError(t, batch.Load(record.Changes))
				require.NoError(t, batch.Replay(keysOf(logged)))
			}
			stored := map[string]bool{}
			for key := range contents(t, db) {
				if !strings.HasPrefix(key, string(logPrefix)) {
					stored[key] = true
				}
			}
			require.Equal(t, stored, logged)
		})
	}
}

// The first try of a change is in the journal that the retry finds.
func TestApplyLogOverAReopen(t *testing.T) {
	defer func(interval time.Duration) { reopenInterval = interval }(reopenInterval)
	reopenInterval = 0
	st := &failingStorage{Storage: storage.NewMemStorage()}
	db, err := Open(st, nil)
	require.NoError(t, err)
	defer db.Close()
	batch := new(leveldb.Batch)
	batch.Put([]byte("a"), []byte("1"))
	record := LogRecord{Position: 1, Term: 1, Changes: batch.Dump()}
	st.probeStarted, st.probeRelease = make(chan struct{}), make(chan struct{})
	st.failSync.Store(true)
	done := make(chan error, 1)
	go func() { done <- db.ApplyLog(record, syncWriteOptions) }()
	<-st.probeStarted
	st.failSync.Store(false)
	close(st.probeRelease)
	require.NoError(t, <-done)
	require.Len(t, readLog(t, db, 0), 1)
	require.Equal(t, "1", contents(t, db)["a"])
	require.ErrorIs(t, db.ApplyLog(record, nil), ErrLogGap)
}

type keysOf map[string]bool

func (k keysOf) Put(key, _ []byte) { k[string(key)] = true }
func (k keysOf) Delete(key []byte) { delete(k, string(key)) }
