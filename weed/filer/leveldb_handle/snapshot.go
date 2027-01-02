package leveldb_handle

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/iterator"
	leveldb_util "github.com/syndtr/goleveldb/leveldb/util"
)

type snapshotKey struct{ *Transactions }

// WithSnapshot returns a context with which Get and Scan read what the dbs hold now. They
// are all as of one moment: every write of a commit is in it, or none. release ends it.
func (s *Transactions) WithSnapshot(ctx context.Context, dbs []*DB) (snapshotCtx context.Context, release func(), err error) {
	snapshots := make(map[*DB]*leveldb.Snapshot, len(dbs))
	release = func() {
		for _, snapshot := range snapshots {
			snapshot.Release()
		}
	}
	// A commit holds the locks of the dbs it writes, and takes them in this order.
	dbs = slices.SortedFunc(slices.Values(dbs), func(a, b *DB) int { return cmp.Compare(a.id, b.id) })
	for _, db := range dbs {
		db.commitMu.Lock()
		defer db.commitMu.Unlock()
	}
	for _, db := range dbs {
		snapshot, err := db.snapshot()
		if err != nil {
			release()
			return ctx, nil, fmt.Errorf("snapshot of leveldb %s: %w", db.name, err)
		}
		snapshots[db] = snapshot
	}
	return context.WithValue(ctx, snapshotKey{s}, snapshots), release, nil
}

// snapshotOf is the snapshot of db that ctx reads, or nil.
func (s *Transactions) snapshotOf(ctx context.Context, db *DB) *leveldb.Snapshot {
	snapshots, _ := ctx.Value(snapshotKey{s}).(map[*DB]*leveldb.Snapshot)
	return snapshots[db]
}

func (d *DB) snapshot() (*leveldb.Snapshot, error) {
	db, err := d.acquire()
	if err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	return db.GetSnapshot()
}

// getAt is Get from a snapshot. It fails if the database was opened again since.
func (d *DB) getAt(snapshot *leveldb.Snapshot, key []byte) ([]byte, error) {
	if _, err := d.acquire(); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	return snapshot.Get(key, nil)
}

// iteratorAt is NewIterator of a snapshot. It fails if the database was opened again since.
func (d *DB) iteratorAt(snapshot *leveldb.Snapshot, slice *leveldb_util.Range) iterator.Iterator {
	if _, err := d.acquire(); err != nil {
		return iterator.NewEmptyIterator(err)
	}
	return &heldIterator{Iterator: snapshot.NewIterator(slice, nil), unlock: d.mu.RUnlock}
}
