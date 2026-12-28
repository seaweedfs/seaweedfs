package storage

import (
	"errors"
	"sync"
	"syscall"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/storage"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

var (
	levelDbReopenInterval = time.Second
	levelDbProbeFile      = storage.FileDesc{Type: storage.TypeTemp, Num: 1 << 40}
)

// levelDbRows is a bare database, or the one of an open map.
type levelDbRows interface {
	Get(key []byte, ro *opt.ReadOptions) ([]byte, error)
	Put(key, value []byte, wo *opt.WriteOptions) error
	Delete(key []byte, wo *opt.WriteOptions) error
	Close() error
}

// reopeningLevelDb is the database of an open map. goleveldb returns the first
// error of its journal for every later write, so after a write had no space, the
// database is opened again once there is some.
type reopeningLevelDb struct {
	files storage.Storage
	opts  *opt.Options

	mu         sync.RWMutex // exclusive while db is opened again
	db         *leveldb.DB
	closed     bool
	nextReopen time.Time
}

func openReopeningLevelDb(path string, opts *opt.Options) (levelDbRows, error) {
	files, err := storage.OpenFile(path, false)
	if err != nil {
		return nil, err
	}
	db, err := leveldb.Open(files, opts)
	if err != nil {
		files.Close()
		return nil, err
	}
	return &reopeningLevelDb{files: files, opts: opts, db: db}, nil
}

func (d *reopeningLevelDb) Get(key []byte, ro *opt.ReadOptions) ([]byte, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.db.Get(key, ro)
}

func (d *reopeningLevelDb) Put(key, value []byte, wo *opt.WriteOptions) error {
	return d.write(func(db *leveldb.DB) error { return db.Put(key, value, wo) })
}

func (d *reopeningLevelDb) Delete(key []byte, wo *opt.WriteOptions) error {
	return d.write(func(db *leveldb.DB) error { return db.Delete(key, wo) })
}

func (d *reopeningLevelDb) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = true
	err := d.db.Close()
	if closeErr := d.files.Close(); err == nil {
		err = closeErr
	}
	return err
}

func (d *reopeningLevelDb) write(store func(*leveldb.DB) error) error {
	d.mu.RLock()
	err := store(d.db)
	d.mu.RUnlock()
	// the last two are what a reopen without space for it leaves
	if !errors.Is(err, syscall.ENOSPC) && !errors.Is(err, leveldb.ErrReadOnly) && !errors.Is(err, leveldb.ErrClosed) {
		return err
	}
	if !d.reopen() {
		return err
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	return store(d.db)
}

// reopen reports whether the database takes writes again.
func (d *reopeningLevelDb) reopen() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || time.Now().Before(d.nextReopen) {
		return false
	}
	d.nextReopen = time.Now().Add(levelDbReopenInterval)
	if d.probe() != nil {
		return false
	}
	d.db.Close()
	db, err := leveldb.Open(d.files, d.opts)
	if err == nil {
		d.db = db
		return true
	}
	glog.Errorf("open leveldb again after a full disk: %v", err)
	readOnly := opt.Options{}
	if d.opts != nil {
		readOnly = *d.opts
	}
	readOnly.ReadOnly = true
	if db, err = leveldb.Open(d.files, &readOnly); err != nil {
		glog.Errorf("open leveldb for reads after a full disk: %v", err)
		return false
	}
	d.db = db
	return false
}

// probe writes as much as opening the database can: the rows of two journals.
func (d *reopeningLevelDb) probe() error {
	file, err := d.files.Create(levelDbProbeFile)
	if err != nil {
		return err
	}
	_, err = file.Write(make([]byte, 2*d.opts.GetWriteBuffer()))
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	d.files.Remove(levelDbProbeFile)
	return err
}
