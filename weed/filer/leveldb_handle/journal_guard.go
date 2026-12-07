package leveldb_handle

import (
	"sync/atomic"

	"github.com/syndtr/goleveldb/leveldb/storage"
)

// journalGuard is the storage the handle opens each database on. Once a
// journal sync fails on storage, it fails every later journal write of the
// database with that error, and the creation of a new journal, which goleveldb
// switches to when the memtable is full. goleveldb writes the journal under its
// write lock, so this also stops the writes that were waiting for the lock when
// the sync failed. The failed write's record stays the last one in the journal
// until the handle reopens the database: the replay applies it, as a restart
// would, and the writes after the reopen take numbers past it.
type journalGuard struct {
	storage.Storage
	failed atomic.Pointer[error]
}

func (g *journalGuard) Create(fd storage.FileDesc) (storage.Writer, error) {
	if fd.Type != storage.TypeJournal {
		return g.Storage.Create(fd)
	}
	if err := g.err(); err != nil {
		return nil, err
	}
	w, err := g.Storage.Create(fd)
	if err != nil {
		return nil, err
	}
	return &guardedJournal{Writer: w, guard: g}, nil
}

func (g *journalGuard) err() error {
	if err := g.failed.Load(); err != nil {
		return *err
	}
	return nil
}

type guardedJournal struct {
	storage.Writer
	guard *journalGuard
}

func (w *guardedJournal) Write(p []byte) (int, error) {
	if err := w.guard.err(); err != nil {
		return 0, err
	}
	return w.Writer.Write(p)
}

// Sync stops the writes only on a storage error, which the handle reopens on.
func (w *guardedJournal) Sync() error {
	err := w.Writer.Sync()
	if isStorageError(err) {
		w.guard.failed.CompareAndSwap(nil, &err)
	}
	return err
}
