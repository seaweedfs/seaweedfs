package leveldb_handle

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"hash/maphash"
	"os"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/google/btree"
	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/iterator"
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
	runs []writeRun // the writes in the order they were made
	sync bool
	done bool
}

// writeRun holds writes made one after another to one db.
type writeRun struct {
	db     *DB
	writes map[string][]byte // the last value of each key, nil deletes it
}

type dbTxn struct {
	db     *DB
	reads  map[string]readValue
	writes map[string][]byte     // nil deletes the key
	keys   *btree.BTreeG[string] // of writes, for Scan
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

func (s *Transactions) InTransaction(ctx context.Context) bool {
	return s.txnOf(ctx) != nil
}

func (t *txn) of(db *DB) *dbTxn {
	for _, b := range t.dbs {
		if b.db == db {
			return b
		}
		if b.db.missing && b.db.name == db.name {
			if !db.missing { // made meanwhile, and holds now what was not found before
				b.db = db
			}
			return b
		}
	}
	b := &dbTxn{db: db, reads: make(map[string]readValue), writes: make(map[string][]byte), keys: btree.NewOrderedG[string](32)}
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
		if snapshot := s.snapshotOf(ctx, db); snapshot != nil {
			return db.getAt(snapshot, key)
		}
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
	if db.missing && slices.ContainsFunc(values, func(value []byte) bool { return value != nil }) {
		return db.openErr
	}
	if t := s.txnOf(ctx); t != nil {
		t.mu.Lock()
		defer t.mu.Unlock()
		if t.done {
			return fmt.Errorf("transaction has ended")
		}
		t.sync = t.sync || filer.SyncWrite(ctx)
		b := t.of(db)
		if db.missing { // nothing to delete, but the commit checks the keys
			for _, key := range keys {
				b.writes[string(key)] = nil
				b.keys.ReplaceOrInsert(string(key))
			}
			return nil
		}
		if len(keys) > 0 && (len(t.runs) == 0 || t.runs[len(t.runs)-1].db != db) {
			t.runs = append(t.runs, writeRun{db: db, writes: make(map[string][]byte)})
		}
		for i, key := range keys {
			value := bytes.Clone(values[i])
			b.writes[string(key)] = value
			b.keys.ReplaceOrInsert(string(key))
			t.runs[len(t.runs)-1].writes[string(key)] = value
		}
		return nil
	}
	if db.missing {
		return nil
	}
	db.commitMu.RLock()
	defer db.commitMu.RUnlock()
	batch := new(leveldb.Batch)
	for i, key := range keys {
		if db.isForLog(key) {
			putOrDelete(batch, key, values[i])
		}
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
		b := t.of(db)
		b.keys.AscendGreaterOrEqual(string(slice.Start), func(key string) bool {
			if slice.Limit != nil && key >= string(slice.Limit) {
				return false
			}
			pending = append(pending, key)
			writes[key] = b.writes[key]
			return true
		})
		t.mu.Unlock()
	}
	handOn := func(key string) bool {
		return writes[key] == nil || each([]byte(key), bytes.Clone(writes[key]))
	}

	var iter iterator.Iterator
	if snapshot := s.snapshotOf(ctx, db); snapshot != nil && t == nil {
		iter = db.iteratorAt(snapshot, slice)
	} else {
		iter = db.NewIterator(slice, nil)
	}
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

// CommitTransaction writes the transaction's writes in the order it made them,
// those made one after another to one db in one batch: all of them when they
// went to one db. Across dbs a commit is not one write, and a stop in between
// leaves what the filer's writes left before there were transactions: a renamed
// file under its new name before the old one goes, a name removed before a hard
// link record counts one name less.
func (s *Transactions) CommitTransaction(ctx context.Context) error {
	t := s.endTxn(ctx)
	if t == nil {
		return nil
	}
	var written []*dbTxn
	for _, b := range t.dbs {
		if len(b.writes) > 0 {
			written = append(written, b)
		}
	}
	slices.SortFunc(written, func(a, b *dbTxn) int { return cmp.Compare(a.db.id, b.db.id) })
	for _, b := range written {
		b.db.commitMu.Lock()
		defer b.db.commitMu.Unlock()
	}
	for _, b := range t.dbs {
		if b.db.closed.Load() { // its bucket was dropped, and may have been made again
			return fmt.Errorf("%w: %s was closed", filer.ErrTransactionConflict, b.db.name)
		}
	}

	for _, b := range written {
		for key := range b.writes {
			read, noted := b.reads[key]
			if !noted {
				continue
			}
			if b.db.missing {
				if _, err := os.Lstat(b.db.name); !os.IsNotExist(err) {
					return fmt.Errorf("%w: %s was made", filer.ErrTransactionConflict, b.db.name)
				}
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

	options := writeOptions(ctx)
	if t.sync {
		options = syncWriteOptions
	}
	for _, run := range t.runs {
		batch := new(leveldb.Batch)
		for key, value := range run.writes {
			if run.db.isForLog([]byte(key)) {
				putOrDelete(batch, []byte(key), value)
			}
		}
		if err := run.db.writeLogged(batch, options); err != nil {
			return fmt.Errorf("commit to %s: %w", run.db.name, err)
		}
	}
	return nil
}
