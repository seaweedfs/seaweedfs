package leveldb

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestCreateAndFind(t *testing.T) {
	testFiler := filer.NewFiler(pb.ServerDiscovery{}, nil, "", "", "", "", "", 255, nil)
	dir := t.TempDir()
	store := &LevelDB2Store{}
	store.initialize(dir, 2)
	testFiler.SetStore(store)

	fullpath := util.FullPath("/home/chris/this/is/one/file1.jpg")

	ctx := context.Background()

	entry1 := &filer.Entry{
		FullPath: fullpath,
		Attr: filer.Attr{
			Mode: 0440,
			Uid:  1234,
			Gid:  5678,
		},
	}

	if err := testFiler.CreateEntry(ctx, entry1, nil, false, false, nil, false, testFiler.MaxFilenameLength); err != nil {
		t.Errorf("create entry %v: %v", entry1.FullPath, err)
		return
	}

	entry, err := testFiler.FindEntry(ctx, fullpath)

	if err != nil {
		t.Errorf("find entry: %v", err)
		return
	}

	if entry.FullPath != entry1.FullPath {
		t.Errorf("find wrong entry: %v", entry.FullPath)
		return
	}

	// checking one upper directory
	entries, _, _ := testFiler.ListDirectoryEntries(ctx, util.FullPath("/home/chris/this/is/one"), "", false, 100, "", "", "")
	if len(entries) != 1 {
		t.Errorf("list entries count: %v", len(entries))
		return
	}

	// checking one upper directory
	entries, _, _ = testFiler.ListDirectoryEntries(ctx, util.FullPath("/"), "", false, 100, "", "", "")
	if len(entries) != 1 {
		t.Errorf("list entries count: %v", len(entries))
		return
	}

}

type fakeConfiguration map[string]interface{}

func (c fakeConfiguration) GetString(key string) string {
	value, _ := c[key].(string)
	return value
}

func (c fakeConfiguration) GetBool(key string) bool {
	value, _ := c[key].(bool)
	return value
}

func (c fakeConfiguration) GetInt(key string) int {
	value, _ := c[key].(int)
	return value
}

func (c fakeConfiguration) GetStringSlice(key string) []string {
	value, _ := c[key].([]string)
	return value
}

func (c fakeConfiguration) SetDefault(key string, value interface{}) {
	if _, found := c[key]; !found {
		c[key] = value
	}
}

func TestInitializeOptions(t *testing.T) {
	store := &LevelDB2Store{}
	if err := store.Initialize(fakeConfiguration{
		"leveldb2.dir":                      t.TempDir(),
		"leveldb2.block_cache_size_mb":      64,
		"leveldb2.write_buffer_size_mb":     32,
		"leveldb2.block_size_kb":            16,
		"leveldb2.compaction_table_size_mb": 8,
	}, "leveldb2."); err != nil {
		t.Fatalf("initialize: %v", err)
	}
	defer store.Shutdown()

	opts := store.buildOptions()
	if opts.BlockCacheCapacity != 64*1024*1024 {
		t.Errorf("block cache %d, want 64MiB", opts.BlockCacheCapacity)
	}
	if opts.WriteBuffer != 32*1024*1024 {
		t.Errorf("write buffer %d, want 32MiB", opts.WriteBuffer)
	}
	if opts.BlockSize != 16*1024 {
		t.Errorf("block size %d, want 16KiB", opts.BlockSize)
	}
	if opts.CompactionTableSize != 8*1024*1024 {
		t.Errorf("compaction table size %d, want 8MiB", opts.CompactionTableSize)
	}
}

func TestInitializeDefaultOptions(t *testing.T) {
	store := &LevelDB2Store{}
	if err := store.Initialize(fakeConfiguration{
		"leveldb2.dir":                  t.TempDir(),
		"leveldb2.block_cache_size_mb":  -1,
		"leveldb2.write_buffer_size_mb": 0,
	}, "leveldb2."); err != nil {
		t.Fatalf("initialize: %v", err)
	}
	defer store.Shutdown()

	opts := store.buildOptions()
	if opts.BlockCacheCapacity != 32*1024*1024 {
		t.Errorf("block cache %d, want the 32MiB default", opts.BlockCacheCapacity)
	}
	if opts.WriteBuffer != 16*1024*1024 {
		t.Errorf("write buffer %d, want the 16MiB default", opts.WriteBuffer)
	}
}

func TestInitializeRejectsOversizedOption(t *testing.T) {
	store := &LevelDB2Store{}
	err := store.Initialize(fakeConfiguration{
		"leveldb2.dir":                  t.TempDir(),
		"leveldb2.write_buffer_size_mb": math.MaxInt/(1<<20) + 1,
	}, "leveldb2.")
	if err == nil || !strings.Contains(err.Error(), "write_buffer_size_mb") {
		t.Fatalf("expected overflow rejection, got %v", err)
	}
}

func TestListDirectoryPrefixedEntries_StartBelowPrefix(t *testing.T) {
	store := &LevelDB2Store{}
	store.initialize(t.TempDir(), 2)
	defer store.Shutdown()

	ctx := context.Background()
	for _, name := range []string{"item-a", "item-a.versions", "item-b.versions"} {
		if err := store.InsertEntry(ctx, &filer.Entry{FullPath: util.FullPath("/d/" + name)}); err != nil {
			t.Fatalf("insert %s: %v", name, err)
		}
	}

	var names []string
	_, err := store.ListDirectoryPrefixedEntries(ctx, util.FullPath("/d"), "item", true, 100, "item-b", func(entry *filer.Entry) (bool, error) {
		names = append(names, entry.Name())
		return true, nil
	})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(names) != 1 || names[0] != "item-b.versions" {
		t.Fatalf("want [item-b.versions], got %v", names)
	}
}

func TestListingLeavesOutChunks(t *testing.T) {
	store := &LevelDB2Store{}
	if err := store.initialize(t.TempDir(), 2); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestListingLeavesOutChunks(t, store, "/chunks")
}

func TestEmptyRoot(t *testing.T) {
	testFiler := filer.NewFiler(pb.ServerDiscovery{}, nil, "", "", "", "", "", 255, nil)
	dir := t.TempDir()
	store := &LevelDB2Store{}
	store.initialize(dir, 2)
	testFiler.SetStore(store)

	ctx := context.Background()

	// checking one upper directory
	entries, _, err := testFiler.ListDirectoryEntries(ctx, util.FullPath("/"), "", false, 100, "", "", "")
	if err != nil {
		t.Errorf("list entries: %v", err)
		return
	}
	if len(entries) != 0 {
		t.Errorf("list entries count: %v", len(entries))
		return
	}

}

func TestUnavailableDatabaseFailsListAndDelete(t *testing.T) {
	dir := t.TempDir()
	store := &LevelDB2Store{}
	if err := store.initialize(dir, 2); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := store.InsertEntry(ctx, &filer.Entry{FullPath: "/dir/file"}); err != nil {
		t.Fatal(err)
	}
	for _, db := range store.dbs {
		db.Close()
	}

	listed := 0
	_, err := store.ListDirectoryEntries(ctx, "/dir", "", true, 10, func(*filer.Entry) (bool, error) {
		listed++
		return true, nil
	})
	if err == nil || listed != 0 {
		t.Fatalf("list on a closed database: %d entries, err %v", listed, err)
	}
	if err := store.DeleteFolderChildren(ctx, "/dir"); err == nil {
		t.Fatal("delete children on a closed database succeeded")
	}
}

// benchChunks is a file's chunk list, long enough that decoding the row a write
// replaces is real work — which is what reading that path twice pays twice.
func benchChunks(n int) []*filer_pb.FileChunk {
	chunks := make([]*filer_pb.FileChunk, 0, n)
	for i := 0; i < n; i++ {
		chunks = append(chunks, &filer_pb.FileChunk{
			FileId:       fmt.Sprintf("3,%08d", i),
			Offset:       int64(i) * 4096,
			Size:         4096,
			ModifiedTsNs: 1700000000000000000 + int64(i),
		})
	}
	return chunks
}

func benchLeveldb2Filer(b *testing.B) *filer.Filer {
	b.Helper()
	store := &LevelDB2Store{}
	if err := store.initialize(b.TempDir(), 2); err != nil {
		b.Fatalf("open store: %v", err)
	}
	// Filer.Shutdown would also stop the workers NewFiler starts, and is the
	// right cleanup for a test. Here it waits out shutdownMetadataLogFlushBudget
	// for the metadata-log windows these writes queue (measured at ~30s per
	// invocation, two benchmarks per run), which a benchmark cannot pay. The
	// store is closed either way, and the workers live only as long as the
	// benchmark process.
	b.Cleanup(store.Shutdown)
	testFiler := filer.NewFiler(pb.ServerDiscovery{}, nil, "", "", "", "", "", 255, nil)
	testFiler.SetStore(store)
	return testFiler
}

// BenchmarkCreateEntryOverwrite measures a create replacing a file: the path is
// read to decide what the write replaces, and was read again by the store
// wrapper to learn the hard link the name left behind.
func BenchmarkCreateEntryOverwrite(b *testing.B) {
	testFiler := benchLeveldb2Filer(b)
	ctx := context.Background()
	path := util.FullPath("/d/f")
	chunks := benchChunks(20)

	seed := &filer.Entry{
		FullPath: path,
		Attr:     filer.Attr{Mode: 0o644, Mtime: time.Unix(1700000000, 0), Crtime: time.Unix(1700000000, 0)},
		Chunks:   chunks,
	}
	if err := testFiler.CreateEntry(ctx, seed, nil, false, false, nil, true, 255); err != nil {
		b.Fatalf("seed: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		entry := &filer.Entry{
			FullPath: path,
			Attr:     filer.Attr{Mode: 0o644, Mtime: time.Unix(1700000001, 0), Crtime: time.Unix(1700000000, 0)},
			Chunks:   chunks,
		}
		if err := testFiler.CreateEntry(ctx, entry, nil, false, false, nil, true, 255); err != nil {
			b.Fatalf("create: %v", err)
		}
	}
}

// BenchmarkCreateEntryNewFile is the other branch of a create: the lookup found
// the path empty, and the write takes that for its answer as well.
func BenchmarkCreateEntryNewFile(b *testing.B) {
	testFiler := benchLeveldb2Filer(b)
	ctx := context.Background()
	chunks := benchChunks(20)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		entry := &filer.Entry{
			FullPath: util.FullPath(fmt.Sprintf("/d/f%d", i)),
			Attr:     filer.Attr{Mode: 0o644, Mtime: time.Unix(1700000001, 0), Crtime: time.Unix(1700000000, 0)},
			Chunks:   chunks,
		}
		if err := testFiler.CreateEntry(ctx, entry, nil, false, false, nil, true, 255); err != nil {
			b.Fatalf("create: %v", err)
		}
	}
}

func TestStoreDirectoryWhoseHashLooksLikeALogKey(t *testing.T) {
	store := &LevelDB2Store{}
	store.initialize(t.TempDir(), 2)
	defer store.Shutdown()
	ctx := context.Background()
	// md5("/d43wox3o") starts with "\x00dir"
	fullpath := util.FullPath("/d43wox3o/file")
	if err := store.InsertEntry(ctx, &filer.Entry{FullPath: fullpath, Attr: filer.Attr{Mode: 0644}}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if _, err := store.FindEntry(ctx, fullpath); err != nil {
		t.Fatalf("find: %v", err)
	}
	if err := store.DeleteEntry(ctx, fullpath); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := store.FindEntry(ctx, fullpath); err != filer_pb.ErrNotFound {
		t.Fatalf("find after delete: %v", err)
	}
}

// An empty key is one like any other. Any client of the filer can send one.
func TestKvWithAnEmptyKey(t *testing.T) {
	store := &LevelDB2Store{}
	if err := store.initialize(t.TempDir(), 2); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	ctx := context.Background()
	for _, key := range [][]byte{nil, {}} {
		if _, err := store.KvGet(ctx, key); err != filer.ErrKvNotFound {
			t.Fatalf("get before put: %v", err)
		}
		if err := store.KvPut(ctx, key, []byte("value")); err != nil {
			t.Fatalf("put: %v", err)
		}
		if value, err := store.KvGet(ctx, key); err != nil || string(value) != "value" {
			t.Fatalf("get: %q %v", value, err)
		}
		if values, err := store.KvBatchGet(ctx, [][]byte{key, []byte("other")}); err != nil || len(values) != 1 || string(values[""]) != "value" {
			t.Fatalf("batch get: %v %v", values, err)
		}
		if err := store.KvDelete(ctx, key); err != nil {
			t.Fatalf("delete: %v", err)
		}
		if _, err := store.KvGet(ctx, key); err != filer.ErrKvNotFound {
			t.Fatalf("get after delete: %v", err)
		}
	}
}
