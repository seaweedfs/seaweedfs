package leveldb

import (
	"bytes"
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
	"github.com/seaweedfs/seaweedfs/weed/util"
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
	open := func() *LevelDB2Store {
		db, err := leveldb_handle.Open(stor, opts)
		if err != nil {
			t.Fatal(err)
		}
		return &LevelDB2Store{dbs: []*leveldb_handle.DB{db}, dbCount: 1}
	}

	// Keys start with the directory's hash: the children of upper sort right
	// after those of lower and, deleted, are the run.
	hash := func(dir string) []byte { h, _ := hashToBytes(dir, 1); return h }
	lower, upper := "/a", "/b"
	if bytes.Compare(hash(lower), hash(upper)) > 0 {
		lower, upper = upper, lower
	}

	store := open()
	for i := 0; i < 20000; i++ {
		key, _ := genKey(upper, fmt.Sprintf("file%06d", i), 1)
		if err := store.dbs[0].Put(key, []byte("x"), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.DeleteFolderChildren(ctx, util.FullPath(upper)); err != nil {
		t.Fatal(err)
	}
	// Reopening replays the journal into a table, which the scans below read.
	store.dbs[0].Close()
	store = open()
	defer store.dbs[0].Close()
	if err := store.InsertEntry(ctx, &filer.Entry{FullPath: util.FullPath(lower + "/one"), Attr: filer.Attr{Mode: 0644}}); err != nil {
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
		it := store.dbs[0].NewIterator(nil, nil)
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
		_, err := store.ListDirectoryEntries(ctx, util.FullPath(lower), "", false, 100, func(entry *filer.Entry) (bool, error) {
			listed = append(listed, entry.Name())
			return true, nil
		})
		return err
	})
	if len(listed) != 1 || listed[0] != "one" {
		t.Fatalf("listed %s as %v, want [one]", lower, listed)
	}
	purgeRead := readBy(func() error { return store.DeleteFolderChildren(ctx, util.FullPath(lower)) })

	t.Logf("table data %d bytes; listing %s read %d, deleting its children %d", whole, lower, listRead, purgeRead)
	if listRead > whole/10 || purgeRead > whole/10 {
		t.Fatalf("listing %s read %d bytes and deleting its children %d bytes of table data; all of it is %d bytes", lower, listRead, purgeRead, whole)
	}

	if _, err := store.ListDirectoryEntries(ctx, util.FullPath(lower), "", false, 100, func(entry *filer.Entry) (bool, error) {
		t.Fatalf("listed %s after deleting its directory's children", entry.FullPath)
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}

	// A start name past the prefix leaves nothing to list.
	if _, err := store.ListDirectoryPrefixedEntries(ctx, util.FullPath(upper), "zzz", false, 10, "file", func(entry *filer.Entry) (bool, error) {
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
		key, _ := genKey("/b", fmt.Sprintf("hello%04d", i), 1)
		if err := db.Put(key, []byte("x"), nil); err != nil {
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
	store := &LevelDB2Store{dbs: []*leveldb_handle.DB{h}, dbCount: 1}
	if _, err := store.ListDirectoryPrefixedEntries(context.Background(), "/b", "zzz", false, 10, "file", func(entry *filer.Entry) (bool, error) {
		t.Fatalf("listed %s", entry.FullPath)
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
}
