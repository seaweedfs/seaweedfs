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
	unusable   bool // it could not be opened again, not even for reads
	closed     bool
	nextReopen time.Time
}

// openLevelDb is a variable so that a test can have a full disk.
var openLevelDb = openReopeningLevelDb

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

// openIdleLevelDb opens the database of a map in use. Without space for that it
// is opened for reads, and takes writes once there is some. It returns ENOSPC
// if neither works.
func openIdleLevelDb(path string, opts *opt.Options) (levelDbRows, error) {
	rows, err := openOrRecoverLevelDb(path, opts)
	if !errors.Is(err, syscall.ENOSPC) {
		return rows, err
	}
	glog.Warningf("open %s for reads: %v", path, err)
	files, readErr := storage.OpenFile(path, false)
	if readErr != nil {
		glog.Errorf("open %s for reads: %v", path, readErr)
		return nil, err
	}
	db, readErr := openLevelDbForReads(files, opts)
	if readErr != nil {
		glog.Errorf("open %s for reads: %v", path, readErr)
		files.Close()
		return nil, err
	}
	return &reopeningLevelDb{files: files, opts: opts, db: db}, nil
}

func (d *reopeningLevelDb) Get(key []byte, ro *opt.ReadOptions) (value []byte, err error) {
	err = d.run(func(db *leveldb.DB) (err error) {
		value, err = db.Get(key, ro)
		return err
	})
	return value, err
}

func (d *reopeningLevelDb) Put(key, value []byte, wo *opt.WriteOptions) error {
	return d.run(func(db *leveldb.DB) error { return db.Put(key, value, wo) })
}

func (d *reopeningLevelDb) Delete(key []byte, wo *opt.WriteOptions) error {
	return d.run(func(db *leveldb.DB) error { return db.Delete(key, wo) })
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

func (d *reopeningLevelDb) run(call func(*leveldb.DB) error) error {
	d.mu.RLock()
	failed := d.db
	err := call(failed)
	d.mu.RUnlock()
	// the last two are what a reopen without space for it leaves
	if !errors.Is(err, syscall.ENOSPC) && !errors.Is(err, leveldb.ErrReadOnly) && !errors.Is(err, leveldb.ErrClosed) {
		return err
	}
	d.reopen(failed)
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.db == failed {
		return err
	}
	if again := call(d.db); !errors.Is(again, leveldb.ErrReadOnly) {
		return again
	}
	return err
}

// reopen opens the database that failed again, if only for reads, unless another
// call has done it.
func (d *reopeningLevelDb) reopen(failed *leveldb.DB) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.db != failed || time.Now().Before(d.nextReopen) {
		return
	}
	d.nextReopen = time.Now().Add(levelDbReopenInterval)
	if d.probe() == nil {
		d.db.Close()
		db, err := leveldb.Open(d.files, d.opts)
		if err == nil {
			d.db, d.unusable = db, false
			return
		}
		glog.Errorf("open leveldb again after a full disk: %v", err)
	} else if !d.unusable {
		return
	}
	db, err := openLevelDbForReads(d.files, d.opts)
	d.unusable = err != nil
	if err != nil {
		glog.Errorf("open leveldb for reads after a full disk: %v", err)
		return
	}
	d.db = db
}

func openLevelDbForReads(files storage.Storage, opts *opt.Options) (*leveldb.DB, error) {
	readOnly := opt.Options{}
	if opts != nil {
		readOnly = *opts
	}
	readOnly.ReadOnly = true
	return leveldb.Open(files, &readOnly)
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
