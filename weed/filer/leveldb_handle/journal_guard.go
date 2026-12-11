package leveldb_handle

import (
	"sync/atomic"

	"github.com/syndtr/goleveldb/leveldb/storage"
)

// journalGuard fails every journal write and the creation of a new journal
// once a journal sync has failed on storage, so the failed write's record
// stays the last one in the journal until the handle reopens the database.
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
