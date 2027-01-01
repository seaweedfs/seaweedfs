package leveldb

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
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
	store := &LevelDB3Store{}
	store.initialize(dir)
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
	store := &LevelDB3Store{}
	if err := store.Initialize(fakeConfiguration{
		"leveldb3.dir":                      t.TempDir(),
		"leveldb3.block_cache_size_mb":      64,
		"leveldb3.write_buffer_size_mb":     32,
		"leveldb3.block_size_kb":            16,
		"leveldb3.compaction_table_size_mb": 8,
	}, "leveldb3."); err != nil {
		t.Fatalf("initialize: %v", err)
	}
	defer store.Shutdown()

	for _, name := range []string{DEFAULT, "bucket-a"} {
		opts := store.buildOptions(name)
		if opts.BlockCacheCapacity != 64*1024*1024 {
			t.Errorf("%s block cache %d, want 64MiB", name, opts.BlockCacheCapacity)
		}
		if opts.WriteBuffer != 32*1024*1024 {
			t.Errorf("%s write buffer %d, want 32MiB", name, opts.WriteBuffer)
		}
		if opts.BlockSize != 16*1024 {
			t.Errorf("%s block size %d, want 16KiB", name, opts.BlockSize)
		}
		if opts.CompactionTableSize != 8*1024*1024 {
			t.Errorf("%s compaction table size %d, want 8MiB", name, opts.CompactionTableSize)
		}
	}
}

func TestInitializeDefaultOptions(t *testing.T) {
	store := &LevelDB3Store{}
	if err := store.Initialize(fakeConfiguration{
		"leveldb3.dir":                  t.TempDir(),
		"leveldb3.block_cache_size_mb":  -1,
		"leveldb3.write_buffer_size_mb": 0,
	}, "leveldb3."); err != nil {
		t.Fatalf("initialize: %v", err)
	}
	defer store.Shutdown()

	opts := store.buildOptions(DEFAULT)
	if opts.BlockCacheCapacity != 32*1024*1024 {
		t.Errorf("block cache %d, want the 32MiB default", opts.BlockCacheCapacity)
	}
	if opts.WriteBuffer != 16*1024*1024 {
		t.Errorf("write buffer %d, want the 16MiB default", opts.WriteBuffer)
	}

	bucketOpts := store.buildOptions("bucket-a")
	if bucketOpts.BlockCacheCapacity != 16*1024*1024 {
		t.Errorf("bucket block cache %d, want the 16MiB default", bucketOpts.BlockCacheCapacity)
	}
	if bucketOpts.WriteBuffer != 8*1024*1024 {
		t.Errorf("bucket write buffer %d, want the 8MiB default", bucketOpts.WriteBuffer)
	}
}

func TestInitializeRejectsOversizedOption(t *testing.T) {
	store := &LevelDB3Store{}
	err := store.Initialize(fakeConfiguration{
		"leveldb3.dir":                  t.TempDir(),
		"leveldb3.write_buffer_size_mb": math.MaxInt/(1<<20) + 1,
	}, "leveldb3.")
	if err == nil || !strings.Contains(err.Error(), "write_buffer_size_mb") {
		t.Fatalf("expected overflow rejection, got %v", err)
	}
}

func TestListingLeavesOutChunks(t *testing.T) {
	store := &LevelDB3Store{}
	if err := store.initialize(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	store_test.TestListingLeavesOutChunks(t, store, "/chunks")
}

func TestEmptyRoot(t *testing.T) {
	testFiler := filer.NewFiler(pb.ServerDiscovery{}, nil, "", "", "", "", "", 255, nil)
	dir := t.TempDir()
	store := &LevelDB3Store{}
	store.initialize(dir)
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

func TestListDirectoryPrefixedEntries_StartBelowPrefix(t *testing.T) {
	store := &LevelDB3Store{}
	store.initialize(t.TempDir())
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

func TestBucketEventsStayInsideStoreDir(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, "store")
	store := &LevelDB3Store{}
	if err := store.initialize(dir); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()

	sentinel := filepath.Join(parent, "keep")
	if err := os.WriteFile(sentinel, []byte("keep"), 0644); err != nil {
		t.Fatal(err)
	}
	// Checked after each create, before the matching delete could remove the
	// evidence of a db opened in the wrong place.
	assertNothingEscaped := func(bucket string) {
		t.Helper()
		for _, p := range []string{filepath.Join(parent, "outside"), filepath.Join(parent, "CURRENT"), filepath.Join(dir, "x", "y")} {
			if _, err := os.Stat(p); !os.IsNotExist(err) {
				t.Fatalf("bucket %q event created %s: %v", bucket, p, err)
			}
		}
	}
	store.OnBucketCreation("x")
	for _, bucket := range []string{"..", ".", "../outside", "", DEFAULT, "x/../" + DEFAULT, "x/y"} {
		store.OnBucketCreation(bucket)
		assertNothingEscaped(bucket)
		store.OnBucketDeletion(bucket)
	}
	if _, err := os.Stat(sentinel); err != nil {
		t.Fatalf("bucket events removed %s: %v", sentinel, err)
	}
	if _, err := os.Stat(filepath.Join(dir, DEFAULT)); err != nil {
		t.Fatalf("default db folder missing: %v", err)
	}
	ctx := context.Background()
	if err := store.InsertEntry(ctx, &filer.Entry{FullPath: "/a/b"}); err != nil {
		t.Fatalf("default db unusable after bucket events: %v", err)
	}
}

// A folder under /buckets with the name of the default database is a folder
// like any other, not a second path to the root.
func TestFolderNamedLikeTheDefaultDatabase(t *testing.T) {
	store := &LevelDB3Store{}
	if err := store.initialize(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	ctx := context.Background()
	folder := util.FullPath("/buckets/" + DEFAULT)
	list := func(dir util.FullPath) (names []string) {
		t.Helper()
		if _, err := store.ListDirectoryEntries(ctx, dir, "", false, 100, func(entry *filer.Entry) (bool, error) {
			names = append(names, entry.Name())
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		return names
	}

	for path, size := range map[util.FullPath]uint64{"/etc": 1, "/buckets": 0, folder: 0, folder.Child("etc"): 99} {
		if err := store.InsertEntry(ctx, &filer.Entry{FullPath: path, Attr: filer.Attr{FileSize: size}}); err != nil {
			t.Fatal(err)
		}
	}
	if entry, err := store.FindEntry(ctx, "/etc"); err != nil || entry.FileSize != 1 {
		t.Errorf("/etc after a write to %s: %+v, %v", folder.Child("etc"), entry, err)
	}
	if names := list(folder); !slices.Equal(names, []string{"etc"}) {
		t.Errorf("%s holds %v", folder, names)
	}
	// The filer leaves the whole tree of a folder in /buckets to the store.
	for _, dir := range []util.FullPath{folder.Child("a"), folder.Child("a").Child("b")} {
		for _, entry := range []*filer.Entry{{FullPath: dir, Attr: filer.Attr{Mode: os.ModeDir | 0755}}, {FullPath: dir.Child("file")}} {
			if err := store.InsertEntry(ctx, entry); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := store.DeleteFolderChildren(ctx, folder); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []util.FullPath{folder, folder.Child("a"), folder.Child("a").Child("b")} {
		if names := list(dir); len(names) != 0 {
			t.Errorf("%s holds %v after %s was emptied", dir, names, folder)
		}
	}
	if names := list("/"); !slices.Equal(names, []string{"buckets", "etc"}) {
		t.Errorf("the root holds %v after %s was emptied", names, folder)
	}
}

// Where the disk takes another spelling for the folder of the default database,
// a bucket of that name does not stand for the root either.
func TestFolderThatLeadsToTheDefaultDatabase(t *testing.T) {
	for _, bucket := range []string{"_MAIN", "link"} {
		t.Run(bucket, func(t *testing.T) {
			dir := t.TempDir()
			store := &LevelDB3Store{}
			if err := store.initialize(dir); err != nil {
				t.Fatal(err)
			}
			defer func() { store.Shutdown() }()
			if bucket == "link" {
				if err := os.Symlink(DEFAULT, filepath.Join(dir, bucket)); err != nil {
					t.Skipf("symlink: %v", err)
				}
			}
			ctx := context.Background()
			folder := util.FullPath("/buckets/" + bucket)
			assertFound := func(path util.FullPath, want bool) {
				t.Helper()
				if _, err := store.FindEntry(ctx, path); want && err != nil || !want && !errors.Is(err, filer_pb.ErrNotFound) {
					t.Fatalf("find %s: %v, want found %v", path, err, want)
				}
			}
			insert := func(path util.FullPath, mode os.FileMode) {
				t.Helper()
				if err := store.InsertEntry(ctx, &filer.Entry{FullPath: path, Attr: filer.Attr{Mode: mode}}); err != nil {
					t.Fatal(err)
				}
			}

			insert("/etc/conf", 0644)
			assertFound(folder.Child("etc").Child("conf"), false)
			store.OnBucketCreation(bucket)
			insert(folder.Child("a"), os.ModeDir|0755)
			insert(folder.Child("a").Child("b"), 0644)
			assertFound(folder.Child("a").Child("b"), true)
			assertFound("/a/b", false)

			if err := store.DeleteFolderChildren(ctx, folder); err != nil {
				t.Fatal(err)
			}
			store.OnBucketDeletion(bucket)
			assertFound(folder.Child("a").Child("b"), false)
			assertFound("/etc/conf", true)
			if _, err := os.Stat(filepath.Join(dir, DEFAULT, "CURRENT")); err != nil {
				t.Fatalf("the default database after %s was deleted: %v", folder, err)
			}

			// A store that only reads can open one folder twice.
			store.Shutdown()
			store = &LevelDB3Store{ReadOnly: true}
			if err := store.initialize(dir); err != nil {
				t.Fatal(err)
			}
			assertFound("/etc/conf", true)
			assertFound(folder.Child("etc").Child("conf"), false)
		})
	}
}

func TestBucketWithItsOwnFolderStaysABucket(t *testing.T) {
	dir := t.TempDir()
	store := &LevelDB3Store{}
	if err := store.initialize(dir); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	if err := os.Mkdir(filepath.Join(dir, "_Main"), 0755); err != nil {
		t.Skipf("the disk ignores case: %v", err)
	}
	if _, bucket, _, err := store.findDB("/buckets/_Main/a", false, true); err != nil || bucket != "_Main" {
		t.Fatalf("entries of _Main are in %q: %v", bucket, err)
	}
}

func TestUnavailableDatabaseFailsListAndDelete(t *testing.T) {
	dir := t.TempDir()
	store := &LevelDB3Store{}
	if err := store.initialize(dir); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := store.InsertEntry(ctx, &filer.Entry{FullPath: "/dir/file"}); err != nil {
		t.Fatal(err)
	}
	store.dbs[DEFAULT].Close()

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

// leveldb3 keeps each bucket in a database of its own and drops it whole when
// the bucket is deleted. A non-recursive delete of a bucket that still holds
// objects must be refused all the same, as on the other stores, and leave the
// objects where they are.
func TestNonRecursiveDeleteOfNonEmptyBucketIsRefused(t *testing.T) {
	testFiler := filer.NewFiler(pb.ServerDiscovery{}, nil, "", "", "", "", "", 255, nil)
	testFiler.DirBucketsPath = "/buckets"
	store := &LevelDB3Store{}
	store.initialize(t.TempDir())
	testFiler.SetStore(store)
	ctx := context.Background()

	object := util.FullPath("/buckets/photos/2026/cat.jpg")
	if err := testFiler.CreateEntry(ctx, &filer.Entry{FullPath: object, Attr: filer.Attr{Mode: 0644}}, nil, false, false, nil, false, testFiler.MaxFilenameLength); err != nil {
		t.Fatalf("create %s: %v", object, err)
	}

	err := testFiler.DeleteEntryMetaAndData(ctx, "/buckets/photos", false, false, true, false, nil, time.Time{})
	if !errors.Is(err, filer.ErrNonEmptyFolder) {
		t.Fatalf("non-recursive delete of a non-empty bucket = %v, want ErrNonEmptyFolder", err)
	}
	if _, err := testFiler.FindEntry(ctx, object); err != nil {
		t.Fatalf("%s after the refused delete: %v", object, err)
	}
}
