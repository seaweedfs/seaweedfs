// Package leveldb_handle wraps a goleveldb database so a write that fails on
// a storage error or a corrupted table reopens it. goleveldb latches the first
// journal write error, and the first corruption a compaction reads, and
// returns it for every later write until the database is reopened. Corruption
// reopens through leveldb.Recover, which drops the damaged blocks; a plain
// open would load the same table and fail again.
//
// Batches larger than the write buffer go through the journal too, whatever
// the caller's options say. goleveldb otherwise writes such a batch as a
// transaction, and a failed OpenTransaction or Commit keeps the database write
// lock: every later write waits for it until the database is closed, and when
// OpenTransaction failed, so does the Close a reopen begins with. The database
// then stays stuck after the storage recovers.
//
// A journal sync that fails stops the database's writes until the handle has
// reopened it. goleveldb counts a write's sequence numbers only after its
// journal record is written and, if the write asks for it, synced, so after a
// failed sync the record is in the journal and the next write would take the
// same numbers: the journal replay of the next open drops that write as out of
// sequence.
package leveldb_handle

import (
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	leveldb_errors "github.com/syndtr/goleveldb/leveldb/errors"
	"github.com/syndtr/goleveldb/leveldb/iterator"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/storage"
	leveldb_util "github.com/syndtr/goleveldb/leveldb/util"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

var (
	reopenInterval     = time.Second
	busyReopenInterval = 10 * time.Second
	drainTimeout       = time.Second
	reopenWait         = 5 * time.Second
	probeFile          = storage.FileDesc{Type: storage.TypeTemp, Num: 1 << 40}
	probeData          = make([]byte, 64*1024)
)

// DB offers the leveldb.DB methods the filer stores use. Every call holds mu
// shared, an iterator until it is released. A reopen stops admitting calls
// for at most drainTimeout and takes mu with TryLock only, so a call that
// nests another one delays the reopen instead of deadlocking.
type DB struct {
	name        string
	stor        storage.Storage
	ownsStorage bool
	unrepaired  bool // see OpenFileUnrepaired
	opts        *opt.Options
	closed      atomic.Bool
	nextReopen  atomic.Int64
	reopening   chan struct{}
	draining    atomic.Pointer[chan struct{}]
	used        atomic.Bool // since the last CloseIfUnused

	mu      sync.RWMutex
	db      *leveldb.DB
	openErr error
	unused  bool // db was closed by CloseIfUnused

	openFailedAt time.Time // of an unused db

	// damage is the corruption a call ran into, until a repair succeeds. A
	// plain open would load the damaged table again.
	damage atomic.Pointer[error]
}

func OpenFile(path string, o *opt.Options) (*DB, error) {
	return openFile(path, o, false)
}

// OpenFileUnrepaired is OpenFile for a database that only repeats rows kept in
// another file. Damage stays an error, as goleveldb reports it: a repair drops
// the rows of a damaged block, and the caller can build the database again with
// all of them.
func OpenFileUnrepaired(path string, o *opt.Options) (*DB, error) {
	return openFile(path, o, true)
}

func openFile(path string, o *opt.Options, unrepaired bool) (*DB, error) {
	stor, err := storage.OpenFile(path, o.GetReadOnly())
	if err != nil {
		return nil, err
	}
	d, err := openStorage(stor, o, unrepaired)
	if err != nil {
		stor.Close()
		return nil, err
	}
	d.name = path
	d.ownsStorage = true
	return d, nil
}

func Open(stor storage.Storage, o *opt.Options) (*DB, error) {
	return openStorage(stor, o, false)
}

func openStorage(stor storage.Storage, o *opt.Options, unrepaired bool) (d *DB, err error) {
	d = &DB{stor: stor, opts: withoutBatchTransactions(o), unrepaired: unrepaired, reopening: make(chan struct{}, 1)}
	if d.db, err = d.openOrRepair(nil); err != nil {
		return nil, err
	}
	return d, nil
}

// withoutBatchTransactions returns a copy of o that writes large batches
// through the journal; see the package comment.
func withoutBatchTransactions(o *opt.Options) *opt.Options {
	c := opt.Options{}
	if o != nil {
		c = *o
	}
	c.DisableLargeBatchTransaction = true
	return &c
}

func open(stor storage.Storage, o *opt.Options, cause error) (*leveldb.DB, error) {
	if !leveldb_errors.IsCorrupted(cause) {
		db, err := leveldb.Open(&journalGuard{Storage: stor}, o)
		if !leveldb_errors.IsCorrupted(err) {
			return db, err
		}
	}
	if err := rebuildDamagedTables(stor, o); err != nil {
		return nil, err
	}
	return leveldb.Recover(&journalGuard{Storage: stor}, o)
}

func (d *DB) Get(key []byte, ro *opt.ReadOptions) ([]byte, error) {
	db, err := d.acquire()
	if err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	return db.Get(key, ro)
}

func (d *DB) NewIterator(slice *leveldb_util.Range, ro *opt.ReadOptions) iterator.Iterator {
	db, err := d.acquire()
	if err != nil {
		return iterator.NewEmptyIterator(err)
	}
	return &heldIterator{Iterator: db.NewIterator(slice, ro), unlock: d.mu.RUnlock}
}

func (d *DB) Put(key, value []byte, wo *opt.WriteOptions) error {
	return d.write(func(db *leveldb.DB) error { return db.Put(key, value, wo) })
}

func (d *DB) Delete(key []byte, wo *opt.WriteOptions) error {
	return d.write(func(db *leveldb.DB) error { return db.Delete(key, wo) })
}

func (d *DB) Write(batch *leveldb.Batch, wo *opt.WriteOptions) error {
	return d.write(func(db *leveldb.DB) error { return db.Write(batch, wo) })
}

// Close does not wait for in-flight calls, matching leveldb.DB.Close.
func (d *DB) Close() error {
	if d.closed.Swap(true) {
		return leveldb.ErrClosed
	}
	d.mu.RLock()
	db := d.db
	d.mu.RUnlock()
	var err error
	if db != nil {
		err = db.Close()
	}
	if d.ownsStorage {
		if closeErr := d.stor.Close(); err == nil {
			err = closeErr
		}
	}
	return err
}

// IsOpen reports whether the database is open, and not closed until the next
// call. It does not wait for one that is being opened or closed.
func (d *DB) IsOpen() bool {
	if !d.mu.TryRLock() {
		return false
	}
	defer d.mu.RUnlock()
	return d.db != nil && !d.closed.Load()
}

// CloseIfUnused closes the database if no call has used it since the last
// CloseIfUnused, and reports whether it did. The next call opens it again.
func (d *DB) CloseIfUnused() bool {
	if d.used.Swap(false) || !d.mu.TryLock() {
		return false
	}
	defer d.mu.Unlock()
	if d.db == nil || d.closed.Load() || d.used.Load() {
		return false
	}
	if err := d.db.Close(); err != nil {
		glog.Warningf("leveldb %s: close unused: %v", d.name, err)
	}
	d.db, d.unused = nil, true
	return true
}

// openUnused opens the database again after CloseIfUnused. It takes mu with
// TryLock only, as another call may have opened the database already and hold
// it while it nests a call.
func (d *DB) openUnused() error {
	for !d.mu.TryLock() {
		d.mu.RLock()
		opened := !d.unused
		d.mu.RUnlock()
		if opened {
			return nil
		}
		time.Sleep(time.Millisecond)
	}
	defer d.mu.Unlock()
	if !d.unused || d.closed.Load() {
		return nil
	}
	if time.Since(d.openFailedAt) < reopenInterval {
		return d.openErr
	}
	db, err := d.openOrRepair(nil)
	if err != nil {
		glog.Errorf("leveldb %s: open: %v", d.name, err)
		d.openErr, d.openFailedAt = err, time.Now()
		return err
	}
	d.db, d.unused = db, false
	return nil
}

// openOrRepair has mu held.
func (d *DB) openOrRepair(cause error) (*leveldb.DB, error) {
	if d.unrepaired {
		return leveldb.Open(&journalGuard{Storage: d.stor}, d.opts)
	}
	if damage := d.damage.Load(); damage != nil {
		cause = *damage
	}
	db, err := open(d.stor, d.opts, cause)
	if err == nil {
		d.damage.Store(nil)
	}
	return db, err
}

func (d *DB) write(fn func(*leveldb.DB) error) error {
	db, err := d.acquire()
	if err != nil {
		return err
	}
	err = d.call(db, fn)
	if !isStorageError(err) || d.unrepaired && leveldb_errors.IsCorrupted(err) || !d.reopen(db, err) {
		return err
	}
	if db, err = d.acquire(); err != nil {
		return err
	}
	return d.call(db, fn)
}

// call runs fn and lets go of mu. It notes damage before that, so that a repair
// that came since does not look undone.
func (d *DB) call(db *leveldb.DB, fn func(*leveldb.DB) error) error {
	defer d.mu.RUnlock()
	err := fn(db)
	if leveldb_errors.IsCorrupted(err) && !d.unrepaired {
		d.damage.Store(&err)
	}
	return err
}

// acquire returns the open database with mu held shared.
func (d *DB) acquire() (*leveldb.DB, error) {
	if !d.used.Load() {
		d.used.Store(true)
	}
	for attempt := 0; ; attempt++ {
		if draining := d.draining.Load(); draining != nil {
			<-*draining
		}
		d.mu.RLock()
		if d.closed.Load() {
			d.mu.RUnlock()
			return nil, leveldb.ErrClosed
		}
		if d.db != nil {
			return d.db, nil
		}
		err, unused := d.openErr, d.unused
		d.mu.RUnlock()
		if unused {
			if err := d.openUnused(); err != nil {
				return nil, err
			}
			attempt--
			continue
		}
		if attempt > 0 || !d.reopen(nil, err) {
			return nil, err
		}
	}
}

// reopen replaces failed with a freshly opened database once no call holds
// it, unless another caller already did. It waits at most reopenWait for a
// running reopen and reports whether a retry can use an open database.
func (d *DB) reopen(failed *leveldb.DB, cause error) bool {
	select {
	case d.reopening <- struct{}{}:
	case <-time.After(reopenWait):
		return false
	}
	defer func() { <-d.reopening }()
	d.mu.RLock()
	current, unused := d.db, d.unused
	d.mu.RUnlock()
	if current != failed && d.damage.Load() == nil {
		return current != nil || unused
	}
	if d.closed.Load() || time.Now().UnixNano() < d.nextReopen.Load() {
		return false
	}
	d.holdOffReopen(reopenInterval)
	// Reopening on storage that still fails would also lose reads.
	if err := probe(d.stor); err != nil {
		glog.Warningf("leveldb %s: storage still failing, not reopening: %v", d.name, err)
		return false
	}
	if !d.lockWhenIdle() {
		glog.Warningf("leveldb %s: calls still running after %v, not reopening", d.name, drainTimeout)
		d.holdOffReopen(busyReopenInterval)
		return false
	}
	defer d.mu.Unlock()
	if d.closed.Load() {
		return false
	}
	if d.db != failed && d.damage.Load() == nil {
		return d.db != nil || d.unused
	}
	glog.Warningf("leveldb %s: reopening after %v", d.name, cause)
	if d.db != nil {
		d.db.Close()
	}
	d.db, d.openErr = d.openOrRepair(cause)
	d.unused = false
	if d.openErr != nil {
		glog.Errorf("leveldb %s: reopen: %v", d.name, d.openErr)
		return false
	}
	return true
}

func (d *DB) holdOffReopen(interval time.Duration) {
	d.nextReopen.Store(time.Now().Add(interval).UnixNano())
}

// lockWhenIdle holds new calls back while the running ones finish, then
// takes mu, giving up after drainTimeout.
func (d *DB) lockWhenIdle() bool {
	draining := make(chan struct{})
	d.draining.Store(&draining)
	defer func() {
		d.draining.Store(nil)
		close(draining)
	}()
	deadline := time.Now().Add(drainTimeout)
	for !d.mu.TryLock() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
	return true
}

func probe(stor storage.Storage) error {
	w, err := stor.Create(probeFile)
	if err != nil {
		return err
	}
	_, err = w.Write(probeData)
	if err == nil {
		err = w.Sync()
	}
	if closeErr := w.Close(); err == nil {
		err = closeErr
	}
	stor.Remove(probeFile)
	return err
}

func isStorageError(err error) bool {
	var errno syscall.Errno
	return errors.As(err, &errno) || leveldb_errors.IsCorrupted(err)
}

type heldIterator struct {
	iterator.Iterator
	unlock func()
}

func (it *heldIterator) Release() {
	it.Iterator.Release()
	if it.unlock != nil {
		it.unlock()
		it.unlock = nil
	}
}
