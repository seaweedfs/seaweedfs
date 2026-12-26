package leveldb_handle

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"hash/maphash"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
	leveldb_util "github.com/syndtr/goleveldb/leveldb/util"

	"github.com/seaweedfs/seaweedfs/weed/filer"
)

var (
	_ filer.IsolatingTransactionStore = (*Transactions)(nil)
	_ filer.ConflictRefusingStore     = (*Transactions)(nil)

	readSeed         = maphash.MakeSeed()
	syncWriteOptions = &opt.WriteOptions{Sync: true}
	lastDBId         atomic.Int64
)

// Transactions gives a store on one or more DBs its transactions. The store
// reads and writes through Get, Write and Scan.
type Transactions struct {
	_ byte // its address is the context key
}

// txn holds the writes of a transaction until its commit. A commit is refused
// when a key the transaction read and wrote has another value by then.
type txn struct {
	mu   sync.Mutex
	dbs  []*dbTxn
	sync bool
	done bool

	writtenDBs int
}

type dbTxn struct {
	db     *DB
	reads  map[string]readValue
	writes map[string][]byte // nil deletes the key

	firstWrite int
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

func writeOptions(ctx context.Context) *opt.WriteOptions {
	if filer.SyncWrite(ctx) {
		return syncWriteOptions
	}
	return nil
}

func (s *Transactions) txnOf(ctx context.Context) *txn {
	t, _ := ctx.Value(s).(*txn)
	return t
}

func (t *txn) of(db *DB) *dbTxn {
	for _, b := range t.dbs {
		if b.db == db {
			return b
		}
	}
	b := &dbTxn{db: db, reads: make(map[string]readValue), writes: make(map[string][]byte)}
	t.dbs = append(t.dbs, b)
	return b
}

func (b *dbTxn) noteRead(key, value []byte, found bool) {
	if _, noted := b.reads[string(key)]; !noted {
		b.reads[string(key)] = newReadValue(value, found)
	}
}

func (s *Transactions) Get(ctx context.Context, db *DB, key []byte) ([]byte, error) {
	t := s.txnOf(ctx)
	if t == nil {
		return db.Get(key, nil)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	b := t.of(db)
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

// Write puts the values at keys, or deletes the keys whose value is nil.
func (s *Transactions) Write(ctx context.Context, db *DB, keys, values [][]byte) error {
	if t := s.txnOf(ctx); t != nil {
		t.mu.Lock()
		defer t.mu.Unlock()
		if t.done {
			return fmt.Errorf("transaction has ended")
		}
		t.sync = t.sync || filer.SyncWrite(ctx)
		b := t.of(db)
		if len(b.writes) == 0 && len(keys) > 0 {
			b.firstWrite = t.writtenDBs
			t.writtenDBs++
		}
		for i, key := range keys {
			b.writes[string(key)] = values[i]
		}
		return nil
	}
	db.commitMu.RLock()
	defer db.commitMu.RUnlock()
	batch := new(leveldb.Batch)
	for i, key := range keys {
		putOrDelete(batch, key, values[i])
	}
	return db.writeLogged(batch, writeOptions(ctx))
}

func putOrDelete(batch *leveldb.Batch, key, value []byte) {
	if value == nil {
		batch.Delete(key)
	} else {
		batch.Put(key, value)
	}
}

// Scan hands each, in key order, the keys of slice until each returns false.
func (s *Transactions) Scan(ctx context.Context, db *DB, slice *leveldb_util.Range, each func(key, value []byte) bool) error {
	t := s.txnOf(ctx)
	var pending []string
	var writes map[string][]byte
	if t != nil {
		writes = make(map[string][]byte)
		t.mu.Lock()
		for key, value := range t.of(db).writes {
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
			t.of(db).noteRead(key, iter.Value(), true)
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

func (s *Transactions) IsolatesTransactions() bool {
	return true
}

func (s *Transactions) RefusesConflictingCommits() bool {
	return true
}

func (s *Transactions) BeginTransaction(ctx context.Context) (context.Context, error) {
	return context.WithValue(ctx, s, &txn{}), nil
}

func (s *Transactions) RollbackTransaction(ctx context.Context) error {
	s.endTxn(ctx)
	return nil
}

func (s *Transactions) endTxn(ctx context.Context) *txn {
	t := s.txnOf(ctx)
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

// CommitTransaction writes each db's part in one batch. The parts of several
// dbs are not one write: they go in the order the transaction first wrote to
// the dbs, so a crash between them leaves no more undone than without one.
func (s *Transactions) CommitTransaction(ctx context.Context) error {
	t := s.endTxn(ctx)
	if t == nil {
		return nil
	}
	written := slices.DeleteFunc(t.dbs, func(b *dbTxn) bool { return len(b.writes) == 0 })
	slices.SortFunc(written, func(a, b *dbTxn) int { return cmp.Compare(a.db.id, b.db.id) })
	for _, b := range written {
		b.db.commitMu.Lock()
		defer b.db.commitMu.Unlock()
	}

	for _, b := range written {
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
				return fmt.Errorf("%w in %s", filer.ErrTransactionConflict, b.db.name)
			}
		}
	}

	slices.SortFunc(written, func(a, b *dbTxn) int { return cmp.Compare(a.firstWrite, b.firstWrite) })
	options := writeOptions(ctx)
	if t.sync {
		options = syncWriteOptions
	}
	for _, b := range written {
		batch := new(leveldb.Batch)
		for key, value := range b.writes {
			putOrDelete(batch, []byte(key), value)
		}
		if err := b.db.writeLogged(batch, options); err != nil {
			return fmt.Errorf("commit to %s: %w", b.db.name, err)
		}
	}
	return nil
}
