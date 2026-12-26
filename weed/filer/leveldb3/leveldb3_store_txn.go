package leveldb

import (
	"bytes"
	"context"
	"fmt"
	"hash/maphash"
	"slices"
	"strings"
	"sync"

	"github.com/syndtr/goleveldb/leveldb"
	leveldb_util "github.com/syndtr/goleveldb/leveldb/util"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb_handle"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var readSeed = maphash.MakeSeed()

// txn holds the writes of a transaction until its commit. A commit is refused
// when a key the transaction read and wrote has another value by then.
type txn struct {
	mu      sync.Mutex
	buckets map[string]*bucketTxn
	sync    bool
	done    bool
}

type bucketTxn struct {
	db     *leveldb_handle.DB
	reads  map[string]readValue
	writes map[string][]byte // nil deletes the key
}

type readValue struct {
	found bool
	hash  uint64
}

func newReadValue(value []byte, found bool) readValue {
	if !found {
		return readValue{}
	}
	return readValue{found: true, hash: maphash.Bytes(readSeed, value)}
}

// txnOf returns the transaction of this store that ctx carries, if any.
func (store *LevelDB3Store) txnOf(ctx context.Context) *txn {
	t, _ := ctx.Value(store).(*txn)
	return t
}

func (t *txn) bucket(name string, db *leveldb_handle.DB) *bucketTxn {
	b, found := t.buckets[name]
	if !found {
		b = &bucketTxn{db: db, reads: make(map[string]readValue), writes: make(map[string][]byte)}
		t.buckets[name] = b
	}
	return b
}

func (b *bucketTxn) noteRead(key, value []byte, found bool) {
	if _, noted := b.reads[string(key)]; !noted {
		b.reads[string(key)] = newReadValue(value, found)
	}
}

func (store *LevelDB3Store) commitLock(bucket string) *sync.RWMutex {
	return &store.commitLocks[store.commitLockIndex(bucket)]
}

func (store *LevelDB3Store) commitLockIndex(bucket string) int {
	return int(util.HashStringToLong(bucket) & int64(len(store.commitLocks)-1))
}

func (store *LevelDB3Store) get(ctx context.Context, db *leveldb_handle.DB, bucket string, key []byte) ([]byte, error) {
	t := store.txnOf(ctx)
	if t == nil {
		return db.Get(key, nil)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	b := t.bucket(bucket, db)
	if value, written := b.writes[string(key)]; written {
		if value == nil {
			return nil, leveldb.ErrNotFound
		}
		return bytes.Clone(value), nil
	}
	value, err := db.Get(key, nil)
	if err == nil || err == leveldb.ErrNotFound {
		b.noteRead(key, value, err == nil)
	}
	return value, err
}

// write puts the values at keys, or deletes the keys whose value is nil.
func (store *LevelDB3Store) write(ctx context.Context, db *leveldb_handle.DB, bucket string, keys, values [][]byte) error {
	if t := store.txnOf(ctx); t != nil {
		t.mu.Lock()
		defer t.mu.Unlock()
		if t.done {
			return fmt.Errorf("transaction has ended")
		}
		t.sync = t.sync || filer.SyncWrite(ctx)
		b := t.bucket(bucket, db)
		for i, key := range keys {
			b.writes[string(key)] = values[i]
		}
		return nil
	}
	lock := store.commitLock(bucket)
	lock.RLock()
	defer lock.RUnlock()
	batch := new(leveldb.Batch)
	for i, key := range keys {
		putOrDelete(batch, key, values[i])
	}
	return db.Write(batch, writeOptions(ctx))
}

func putOrDelete(batch *leveldb.Batch, key, value []byte) {
	if value == nil {
		batch.Delete(key)
	} else {
		batch.Put(key, value)
	}
}

// scan hands each, in key order, the keys of slice until each returns false.
func (store *LevelDB3Store) scan(ctx context.Context, db *leveldb_handle.DB, bucket string, slice *leveldb_util.Range, each func(key, value []byte) bool) error {
	t := store.txnOf(ctx)
	var pending []string
	var writes map[string][]byte
	if t != nil {
		writes = make(map[string][]byte)
		t.mu.Lock()
		for key, value := range t.bucket(bucket, db).writes {
			if key >= string(slice.Start) && (slice.Limit == nil || key < string(slice.Limit)) {
				pending = append(pending, key)
				writes[key] = value
			}
		}
		t.mu.Unlock()
		slices.Sort(pending)
	}
	handOn := func(key string) bool {
		return writes[key] == nil || each([]byte(key), bytes.Clone(writes[key]))
	}

	iter := db.NewIterator(slice, nil)
	defer iter.Release()
	for iter.Next() {
		key := iter.Key()
		for len(pending) > 0 && pending[0] < string(key) {
			next := pending[0]
			pending = pending[1:]
			if !handOn(next) {
				return nil
			}
		}
		if len(pending) > 0 && pending[0] == string(key) {
			pending = pending[1:]
			if !handOn(string(key)) {
				return nil
			}
			continue
		}
		if t != nil {
			t.mu.Lock()
			t.bucket(bucket, db).noteRead(key, iter.Value(), true)
			t.mu.Unlock()
		}
		if !each(key, iter.Value()) {
			return nil
		}
	}
	if err := iter.Error(); err != nil {
		return err
	}
	for _, key := range pending {
		if !handOn(key) {
			break
		}
	}
	return nil
}

var (
	_ filer.IsolatingTransactionStore = (*LevelDB3Store)(nil)
	_ filer.ConflictRefusingStore     = (*LevelDB3Store)(nil)
)

func (store *LevelDB3Store) IsolatesTransactions() bool {
	return true
}

func (store *LevelDB3Store) RefusesConflictingCommits() bool {
	return true
}

func (store *LevelDB3Store) BeginTransaction(ctx context.Context) (context.Context, error) {
	return context.WithValue(ctx, store, &txn{buckets: make(map[string]*bucketTxn)}), nil
}

func (store *LevelDB3Store) RollbackTransaction(ctx context.Context) error {
	store.endTxn(ctx)
	return nil
}

func (store *LevelDB3Store) endTxn(ctx context.Context) *txn {
	t := store.txnOf(ctx)
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return nil
	}
	t.done = true
	return t
}

// CommitTransaction writes each bucket's part in one batch. The parts of several
// buckets are not one write: those that add something go first, so a crash
// between them leaves a renamed file under both names, not under none. The row
// that says where a link record is, in the default db, outlives the record.
func (store *LevelDB3Store) CommitTransaction(ctx context.Context) error {
	t := store.endTxn(ctx)
	if t == nil {
		return nil
	}
	var names []string
	var locks []int
	for name, b := range t.buckets {
		if len(b.writes) > 0 {
			names = append(names, name)
			locks = append(locks, store.commitLockIndex(name))
		}
	}
	slices.Sort(locks)
	for _, i := range slices.Compact(locks) {
		store.commitLocks[i].Lock()
		defer store.commitLocks[i].Unlock()
	}

	for _, name := range names {
		b := t.buckets[name]
		for key := range b.writes {
			read, noted := b.reads[key]
			if !noted {
				continue
			}
			value, err := b.db.Get([]byte(key), nil)
			if err != nil && err != leveldb.ErrNotFound {
				return err
			}
			if newReadValue(value, err == nil) != read {
				return fmt.Errorf("%w in %s", filer.ErrTransactionConflict, name)
			}
		}
	}

	adds := func(name string) int {
		for _, value := range t.buckets[name].writes {
			if value != nil {
				return 0
			}
		}
		return 1
	}
	slices.SortFunc(names, func(a, b string) int {
		if d := adds(a) - adds(b); d != 0 {
			return d
		}
		if (a == DEFAULT) != (b == DEFAULT) {
			if (a == DEFAULT) == (adds(a) == 0) {
				return -1
			}
			return 1
		}
		return strings.Compare(a, b)
	})
	options := writeOptions(ctx)
	if t.sync {
		options = syncWriteOptions
	}
	for _, name := range names {
		b := t.buckets[name]
		batch := new(leveldb.Batch)
		for key, value := range b.writes {
			putOrDelete(batch, []byte(key), value)
		}
		if err := b.db.Write(batch, options); err != nil {
			return fmt.Errorf("commit to %s: %w", name, err)
		}
	}
	return nil
}
