package leveldb

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/storage"
	leveldb_util "github.com/syndtr/goleveldb/leveldb/util"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb_handle"
)

// tableReads counts the bytes leveldb reads from table files.
type tableReads struct {
	storage.Storage
	n atomic.Int64
}

func (s *tableReads) Open(fd storage.FileDesc) (storage.Reader, error) {
	r, err := s.Storage.Open(fd)
	if err != nil || fd.Type != storage.TypeTable {
		return r, err
	}
	return countedReader{r, &s.n}, nil
}

type countedReader struct {
	storage.Reader
	n *atomic.Int64
}

func (r countedReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.n.Add(int64(n))
	return n, err
}

func (r countedReader) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.Reader.ReadAt(p, off)
	r.n.Add(int64(n))
	return n, err
}

// A directory scan must not read the deleted keys that follow the directory.
// The iterator steps over deleted keys without returning them, so a scan that
// relies on the prefix check alone only stops at the next live key, after
// reading every deleted key in between.
func TestDirectoryScanStopsAtDirectoryEnd(t *testing.T) {
	ctx := context.Background()
	stor := &tableReads{Storage: storage.NewMemStorage()}
	// Without a block cache every data block a scan touches is read again.
	opts := &opt.Options{DisableBlockCache: true}
	open := func() *LevelDBStore {
		db, err := leveldb_handle.Open(stor, opts)
		if err != nil {
			t.Fatal(err)
		}
		return &LevelDBStore{db: db}
	}

	store := open()
	// The children of /b sort right after those of /a; deleted, they are the run.
	for i := 0; i < 20000; i++ {
		if err := store.db.Put(genKey("/b", fmt.Sprintf("file%06d", i)), []byte("x"), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.DeleteFolderChildren(ctx, "/b"); err != nil {
		t.Fatal(err)
	}
	// Reopening replays the journal into a table, which the scans below read.
	store.db.Close()
	store = open()
	defer store.db.Close()
	if err := store.InsertEntry(ctx, &filer.Entry{FullPath: "/a/one", Attr: filer.Attr{Mode: 0644}}); err != nil {
		t.Fatal(err)
	}

	// The first run opens the table; the second reads only data blocks.
	readBy := func(scan func() error) int64 {
		if err := scan(); err != nil {
			t.Fatal(err)
		}
		before := stor.n.Load()
		if err := scan(); err != nil {
			t.Fatal(err)
		}
		return stor.n.Load() - before
	}
	whole := readBy(func() error {
		it := store.db.NewIterator(nil, nil)
		for it.Next() {
		}
		it.Release()
		return it.Error()
	})
	if whole < 64*1024 {
		t.Fatalf("the deleted keys take only %d bytes of table data", whole)
	}

	var listed []string
	listRead := readBy(func() error {
		listed = listed[:0]
		_, err := store.ListDirectoryEntries(ctx, "/a", "", false, 100, func(entry *filer.Entry) (bool, error) {
			listed = append(listed, entry.Name())
			return true, nil
		})
		return err
	})
	if len(listed) != 1 || listed[0] != "one" {
		t.Fatalf("listed /a as %v, want [one]", listed)
	}
	purgeRead := readBy(func() error { return store.DeleteFolderChildren(ctx, "/a") })

	t.Logf("table data %d bytes; listing /a read %d, deleting its children %d", whole, listRead, purgeRead)
	if listRead > whole/10 || purgeRead > whole/10 {
		t.Fatalf("listing /a read %d bytes and deleting its children %d bytes of table data; all of it is %d bytes", listRead, purgeRead, whole)
	}

	if _, err := store.ListDirectoryEntries(ctx, "/a", "", false, 100, func(entry *filer.Entry) (bool, error) {
		t.Fatalf("listed %s after deleting its directory's children", entry.FullPath)
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}

	// A start name past the prefix leaves nothing to list.
	if _, err := store.ListDirectoryPrefixedEntries(ctx, "/b", "zzz", false, 10, "file", func(entry *filer.Entry) (bool, error) {
		t.Fatalf("listed %s", entry.FullPath)
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
}

// A start name past the prefix's range must list nothing, even when whole
// tables of a lower level lie between that range and the start name.
func TestListStartPastPrefix(t *testing.T) {
	stor := storage.NewMemStorage()
	opts := &opt.Options{CompactionTableSize: 4 << 10}
	db, err := leveldb.Open(stor, opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2000; i++ {
		if err := db.Put(genKey("/b", fmt.Sprintf("hello%04d", i)), []byte("x"), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.CompactRange(leveldb_util.Range{}); err != nil {
		t.Fatal(err)
	}
	db.Close()

	h, err := leveldb_handle.Open(stor, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	store := &LevelDBStore{db: h}
	if _, err := store.ListDirectoryPrefixedEntries(context.Background(), "/b", "zzz", false, 10, "file", func(entry *filer.Entry) (bool, error) {
		t.Fatalf("listed %s", entry.FullPath)
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
}
