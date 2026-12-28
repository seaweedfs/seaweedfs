package leveldb_handle

import (
	"context"
	"fmt"
	"maps"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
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

// startLog also makes the first record, which other tests read the log after.
func startLog(t *testing.T, db *DB, term uint64) LogRecord {
	t.Helper()
	db.StartLog(term)
	require.NoError(t, db.beginLog())
	last, err := db.LastLog()
	require.NoError(t, err)
	return last
}

func copyOf(t *testing.T, db *DB) (*DB, LogRecord) {
	t.Helper()
	other, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { other.Close() })
	last, err := db.Copy(func(changes []byte) error {
		batch := new(leveldb.Batch)
		require.NoError(t, batch.Load(changes))
		return other.Write(batch, nil)
	})
	require.NoError(t, err)
	require.NoError(t, other.EndCopy(last))
	other.FollowLog()
	return other, last
}

func withoutLog(contents map[string]string) map[string]string {
	maps.DeleteFunc(contents, func(key, _ string) bool { return strings.HasPrefix(key, string(logPrefix)) })
	return contents
}

func readLog(t *testing.T, db *DB, after LogRecord) (records []LogRecord) {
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
	put(t, s, ctx, owner, "before", "1")
	_, err = owner.Copy(nil)
	require.Error(t, err, "a db without a log has no position to go on from")
	owner.StartLog(3)
	other, first := copyOf(t, owner)

	put(t, s, ctx, owner, "a", "1")
	txCtx, err := s.BeginTransaction(ctx)
	require.NoError(t, err)
	put(t, s, txCtx, owner, "b", "1")
	put(t, s, txCtx, owner, "a", "")
	require.NoError(t, s.CommitTransaction(txCtx))
	require.Len(t, readLog(t, owner, first), 2, "a transaction is one record")

	// another owner goes on where the log is, over a restart and an idle close
	owner.StopLog()
	require.NoError(t, owner.Close())
	owner, err = OpenFile(dir, nil)
	require.NoError(t, err)
	defer owner.Close()
	owner.StartLog(4)
	put(t, s, ctx, owner, "c", "1")
	owner.CloseIfUnused()
	require.True(t, owner.CloseIfUnused())
	put(t, s, ctx, owner, "d", "1")

	records := readLog(t, owner, first)
	require.Len(t, records, 4)
	require.Equal(t, []uint64{3, 3, 4, 4}, []uint64{records[0].Term, records[1].Term, records[2].Term, records[3].Term})
	require.ErrorIs(t, other.ApplyLog(records[1], nil), ErrLogGap)
	for _, record := range records {
		require.NoError(t, other.ApplyLog(record, nil))
	}
	last := records[3]
	require.ErrorIs(t, other.ApplyLog(last, nil), ErrLogGap)
	require.ErrorIs(t, other.ApplyLog(LogRecord{Position: last.Position + 1, After: last.Position, Term: 3}, nil), ErrLogGap)
	require.Equal(t, withoutLog(contents(t, owner)), withoutLog(contents(t, other)))
	require.Equal(t, records, readLog(t, other, first), "the copy can hand the log on")

	require.NoError(t, owner.TrimLog(records[1].Position, math.MaxInt64))
	ignore := func(LogRecord) bool { return true }
	require.ErrorIs(t, owner.ReadLog(records[0], ignore), ErrLogTrimmed)
	require.Equal(t, records[2:], readLog(t, owner, records[1]))
	require.NoError(t, owner.TrimLog(math.MaxUint64, math.MaxInt64))
	require.Empty(t, readLog(t, owner, last))
	require.ErrorIs(t, owner.ReadLog(records[2], ignore), ErrLogTrimmed)
}

func TestChangesThatAreNotInTheLog(t *testing.T) {
	ctx, s := context.Background(), &Transactions{}
	owner, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	defer owner.Close()
	first := startLog(t, owner, 1)
	other, _ := copyOf(t, owner)

	// a copy has what the owner has and nothing else
	require.ErrorIs(t, s.Write(ctx, other, [][]byte{[]byte("x")}, [][]byte{{1}}), filer.ErrFollowsLog)
	txCtx, _ := s.BeginTransaction(ctx)
	put(t, s, txCtx, other, "x", "1")
	require.ErrorIs(t, s.CommitTransaction(txCtx), filer.ErrFollowsLog)
	require.Equal(t, withoutLog(contents(t, owner)), withoutLog(contents(t, other)))

	// no copy can go on over them
	owner.StopLog()
	put(t, s, ctx, owner, "a", "1")
	put(t, s, ctx, owner, "b", "1")
	owner.StartLog(2)
	put(t, s, ctx, owner, "c", "1")
	require.ErrorIs(t, owner.ReadLog(first, func(LogRecord) bool { return true }), ErrLogTrimmed)
	other, _ = copyOf(t, owner)
	require.Equal(t, withoutLog(contents(t, owner)), withoutLog(contents(t, other)))
}

// An owner that lost its last records does not use their positions again: a
// copy that has them would take the next ones for its own.
func TestLostRecordsAreNotReplaced(t *testing.T) {
	ctx, s, dir := context.Background(), &Transactions{}, t.TempDir()
	owner, err := OpenFile(dir, nil)
	require.NoError(t, err)
	startLog(t, owner, 1)
	require.NoError(t, owner.Close())
	kept := t.TempDir()
	require.NoError(t, os.CopyFS(kept, os.DirFS(dir)))
	owner, err = OpenFile(dir, nil)
	require.NoError(t, err)
	owner.StartLog(1)
	put(t, s, ctx, owner, "lost", "1")
	other, last := copyOf(t, owner)
	require.NoError(t, owner.Close())

	owner, err = OpenFile(kept, nil)
	require.NoError(t, err)
	defer owner.Close()
	owner.StartLog(1)
	put(t, s, ctx, owner, "a", "1")
	put(t, s, ctx, owner, "b", "1")
	require.ErrorIs(t, owner.ReadLog(last, func(LogRecord) bool { return true }), ErrLogTrimmed)
	require.Contains(t, contents(t, other), "lost")
}

func TestLogKeepsToItsSize(t *testing.T) {
	ctx, s := context.Background(), &Transactions{}
	db, err := OpenFile(t.TempDir(), &opt.Options{WriteBuffer: 64 << 10, Compression: opt.NoCompression, CompactionTableSize: 64 << 10})
	require.NoError(t, err)
	defer db.Close()
	first := startLog(t, db, 1)
	value := strings.Repeat("v", 1000)
	for i := range 2000 {
		put(t, s, ctx, db, fmt.Sprint(i%10), value)
	}
	records := readLog(t, db, first)
	require.NoError(t, db.TrimLog(0, 4<<20))
	require.Equal(t, records, readLog(t, db, first))
	require.NoError(t, db.TrimLog(0, 1<<20))
	require.ErrorIs(t, db.ReadLog(first, func(LogRecord) bool { return true }), ErrLogTrimmed)
	left := readLog(t, db, records[len(records)-200])
	require.Equal(t, records[len(records)-199:], left)
	size := 0
	for i := range records {
		if value, err := db.Get(logKey(records[i].Position), nil); err == nil {
			size += len(value)
		}
	}
	require.Less(t, size, 1<<20)
}

func TestChangeLogHasNoGapUnderConcurrentWrites(t *testing.T) {
	ctx, s := context.Background(), &Transactions{}
	db, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	defer db.Close()
	first, recorded := startLog(t, db, 1), make(chan struct{}, 1)
	db.OnRecord(func(uint64) {
		select {
		case recorded <- struct{}{}:
		default:
		}
	})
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
	for read, after := 0, first; read < 800; {
		<-recorded
		for _, record := range readLog(t, db, after) {
			after, read = record, read+1
		}
	}
	wg.Wait()
	require.Len(t, readLog(t, db, first), 800)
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
			first := startLog(t, db, 1)
			put(t, s, ctx, db, "a", "1")
			failure(st).Store(true)
			require.Error(t, s.Write(ctx, db, [][]byte{[]byte("b")}, [][]byte{{1}}))
			failure(st).Store(false)
			require.Eventually(t, func() bool { return s.Write(ctx, db, [][]byte{[]byte("c")}, [][]byte{{1}}) == nil }, 5*time.Second, time.Millisecond)

			logged := map[string]bool{}
			for _, record := range readLog(t, db, first) {
				batch := new(leveldb.Batch)
				require.NoError(t, batch.Load(record.Changes))
				require.NoError(t, batch.Replay(keysOf(logged)))
			}
			stored := map[string]bool{}
			for key := range contents(t, db) {
				if !strings.HasPrefix(key, string(logPrefix)) && key != string(logBeganKey) {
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
	first := LogRecord{Position: 1, Term: 1}
	require.NoError(t, db.EndCopy(first))
	batch := new(leveldb.Batch)
	batch.Put([]byte("a"), []byte("1"))
	record := LogRecord{Position: 2, After: 1, Term: 1, Changes: batch.Dump()}
	st.probeStarted, st.probeRelease = make(chan struct{}), make(chan struct{})
	st.failSync.Store(true)
	done := make(chan error, 1)
	go func() { done <- db.ApplyLog(record, syncWriteOptions) }()
	<-st.probeStarted
	st.failSync.Store(false)
	close(st.probeRelease)
	require.NoError(t, <-done)
	require.Len(t, readLog(t, db, first), 1)
	require.Equal(t, "1", contents(t, db)["a"])
	require.ErrorIs(t, db.ApplyLog(record, nil), ErrLogGap)
}

type keysOf map[string]bool

func (k keysOf) Put(key, _ []byte) { k[string(key)] = true }
func (k keysOf) Delete(key []byte) { delete(k, string(key)) }

func TestLogLacksWhatOnlyACopyHas(t *testing.T) {
	ctx, s := context.Background(), &Transactions{}
	owner, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	defer owner.Close()
	first := startLog(t, owner, 1)
	behind, _ := copyOf(t, owner)
	put(t, s, ctx, owner, "a", "1")
	put(t, s, ctx, owner, "b", "1")
	records := readLog(t, owner, first)
	require.NoError(t, behind.ApplyLog(records[0], nil))
	lacks := func(db *DB, record LogRecord) bool {
		t.Helper()
		lacks, err := db.Lacks(record)
		require.NoError(t, err)
		return lacks
	}
	require.False(t, lacks(owner, records[0]))
	require.False(t, lacks(owner, records[1]))
	require.False(t, lacks(behind, records[0]))
	require.True(t, lacks(behind, records[1]))

	behind.StartLog(1)
	put(t, s, ctx, behind, "c", "1")
	require.True(t, lacks(behind, records[1]), "a later change does not make up for it")
	require.True(t, lacks(behind, LogRecord{Position: records[0].Position, Term: 2}))

	require.NoError(t, owner.TrimLog(records[1].Position, math.MaxInt64))
	require.False(t, lacks(owner, records[0]), "it was trimmed")

	empty, err := OpenFile(t.TempDir(), nil)
	require.NoError(t, err)
	defer empty.Close()
	require.True(t, lacks(empty, records[1]))
	empty.StartLog(1)
	put(t, s, ctx, empty, "c", "1")
	require.True(t, lacks(empty, records[1]))
}
