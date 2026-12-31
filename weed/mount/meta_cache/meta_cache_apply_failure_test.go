package meta_cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var errCacheDiskFull = errors.New("write /cache/meta/000001.log: no space left on device")

// fullDiskStore refuses every write while full is set, the way the mount's
// leveldb store does once its cache disk has no space left.
type fullDiskStore struct {
	filer.VirtualFilerStore
	full atomic.Bool
}

func (s *fullDiskStore) refuse() error {
	if s.full.Load() {
		return errCacheDiskFull
	}
	return nil
}

func (s *fullDiskStore) InsertEntry(ctx context.Context, entry *filer.Entry) error {
	if err := s.refuse(); err != nil {
		return err
	}
	return s.VirtualFilerStore.InsertEntry(ctx, entry)
}

func (s *fullDiskStore) UpdateEntry(ctx context.Context, entry *filer.Entry) error {
	if err := s.refuse(); err != nil {
		return err
	}
	return s.VirtualFilerStore.UpdateEntry(ctx, entry)
}

func (s *fullDiskStore) DeleteEntry(ctx context.Context, fullpath util.FullPath) error {
	if err := s.refuse(); err != nil {
		return err
	}
	return s.VirtualFilerStore.DeleteEntry(ctx, fullpath)
}

func (s *fullDiskStore) DeleteFolderChildren(ctx context.Context, fullpath util.FullPath) error {
	if err := s.refuse(); err != nil {
		return err
	}
	return s.VirtualFilerStore.DeleteFolderChildren(ctx, fullpath)
}

func (s *fullDiskStore) KvPut(ctx context.Context, key []byte, value []byte) error {
	if err := s.refuse(); err != nil {
		return err
	}
	return s.VirtualFilerStore.KvPut(ctx, key, value)
}

func (s *fullDiskStore) KvDelete(ctx context.Context, key []byte) error {
	if err := s.refuse(); err != nil {
		return err
	}
	return s.VirtualFilerStore.KvDelete(ctx, key)
}

// newFullDiskMetaCache is a meta cache over a store whose disk can be filled,
// and the listings dropped through SetDropListingFn.
func newFullDiskMetaCache(t *testing.T, cachedDirs ...util.FullPath) (*MetaCache, *fullDiskStore, func() []util.FullPath, *recordedPaths) {
	t.Helper()
	cached := map[util.FullPath]bool{}
	for _, dir := range cachedDirs {
		cached[dir] = true
	}
	mc, _, _, invalidations := newTestMetaCache(t, cached)
	store := &fullDiskStore{VirtualFilerStore: mc.localStore}
	mc.localStore = store

	var mu sync.Mutex
	var dropped []util.FullPath
	mc.SetDropListingFn(func(dir util.FullPath) {
		mu.Lock()
		defer mu.Unlock()
		dropped = append(dropped, dir)
	})
	return mc, store, func() []util.FullPath {
		mu.Lock()
		defer mu.Unlock()
		return append([]util.FullPath(nil), dropped...)
	}, invalidations
}

func fileEntry(name string, mtime int64) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:       name,
		Attributes: &filer_pb.FuseAttributes{Crtime: 1, Mtime: mtime, FileMode: 0100644, FileSize: 3},
	}
}

func dirEntry(name string) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:        name,
		IsDirectory: true,
		Attributes:  &filer_pb.FuseAttributes{Crtime: 1, Mtime: 1, FileMode: 020000000755},
	}
}

func sameDirs(got, want []util.FullPath) bool {
	if len(got) != len(want) {
		return false
	}
	seen := map[util.FullPath]int{}
	for _, dir := range got {
		seen[dir]++
	}
	for _, dir := range want {
		if seen[dir] == 0 {
			return false
		}
		seen[dir]--
	}
	return true
}

// A peer creates a file in a directory this mount has cached while the cache
// disk is full. The event used to fail the subscription, which aborts the
// mount (FatalOnError). It now drops the directory's cached listing, so the
// directory is read from the filer again, and still tells the kernel.
func TestSubscribedEventTheStoreRefusesDropsTheListingItChanges(t *testing.T) {
	mc, store, dropped, invalidations := newFullDiskMetaCache(t, "/", "/d")
	defer mc.Shutdown()
	store.full.Store(true)

	resp := &filer_pb.SubscribeMetadataResponse{
		Directory:         "/d",
		EventNotification: &filer_pb.EventNotification{NewEntry: fileEntry("b", 1)},
		TsNs:              time.Now().UnixNano(),
	}
	if err := applySubscribedEvent(mc, resp); err != nil {
		t.Fatalf("an event the store refused failed the subscription: %v", err)
	}

	if got, want := dropped(), []util.FullPath{"/d"}; !sameDirs(got, want) {
		t.Errorf("dropped listings %v, want %v", got, want)
	}
	mc.WaitForEntryInvalidations()
	if countPath(invalidations.paths(), "/d/b") == 0 {
		t.Errorf("no kernel invalidation for /d/b: %v", invalidations.paths())
	}
}

// A directory moved while the disk is full: the parents it left and entered
// lose their listings, and so does the moved directory under both names, since
// its cached children were never moved.
func TestSubscribedDirectoryMoveTheStoreRefusesDropsEveryListingItChanges(t *testing.T) {
	mc, store, dropped, _ := newFullDiskMetaCache(t, "/", "/d", "/e", "/d/sub")
	defer mc.Shutdown()
	store.full.Store(true)

	resp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/d",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      dirEntry("sub"),
			NewEntry:      dirEntry("sub"),
			NewParentPath: "/e",
		},
		TsNs: time.Now().UnixNano(),
	}
	if err := applySubscribedEvent(mc, resp); err != nil {
		t.Fatalf("an event the store refused failed the subscription: %v", err)
	}
	if got, want := dropped(), []util.FullPath{"/d", "/e", "/d/sub", "/e/sub"}; !sameDirs(got, want) {
		t.Errorf("dropped listings %v, want %v", got, want)
	}
}

// An event the store takes drops nothing.
func TestSubscribedEventTheStoreTakesDropsNothing(t *testing.T) {
	mc, _, dropped, _ := newFullDiskMetaCache(t, "/", "/d")
	defer mc.Shutdown()

	resp := &filer_pb.SubscribeMetadataResponse{
		Directory:         "/d",
		EventNotification: &filer_pb.EventNotification{NewEntry: fileEntry("b", 1)},
		TsNs:              time.Now().UnixNano(),
	}
	if err := applySubscribedEvent(mc, resp); err != nil {
		t.Fatalf("apply: %v", err)
	}
	if got := dropped(); len(got) != 0 {
		t.Errorf("dropped listings %v for an event the store took", got)
	}
	if entry, _, err := mc.FindEntry(context.Background(), "/d/b"); err != nil || entry == nil {
		t.Errorf("/d/b not cached: %v", err)
	}
}

// A closed cache still ends the subscription instead of dropping listings.
func TestSubscribedEventOnAClosedCacheEndsTheSubscription(t *testing.T) {
	mc, _, dropped, _ := newFullDiskMetaCache(t, "/", "/d")
	mc.Shutdown()

	resp := &filer_pb.SubscribeMetadataResponse{
		Directory:         "/d",
		EventNotification: &filer_pb.EventNotification{NewEntry: fileEntry("b", 1)},
		TsNs:              time.Now().UnixNano(),
	}
	if err := applySubscribedEvent(mc, resp); !errors.Is(err, pb.ErrStopFollowing) {
		t.Fatalf("apply on a closed cache = %v, want ErrStopFollowing", err)
	}
	if got := dropped(); len(got) != 0 {
		t.Errorf("dropped listings %v on a closed cache", got)
	}
}

// A file renamed into a directory whose listing is being built, while the
// disk is full: the part of the event that leaves the source is refused, and
// the part for the building directory must still reach its build. Otherwise
// the build publishes a listing taken before the rename, without the file,
// and the file stays hidden after the disk has room again.
func TestRenameIntoABuildingDirectoryIsReplayedAfterTheStoreRefusedIt(t *testing.T) {
	mc, store, dropped, _ := newFullDiskMetaCache(t, "/", "/d")
	defer mc.Shutdown()
	ctx := context.Background()

	if err := mc.InsertEntry(ctx, &filer.Entry{
		FullPath: "/d/x",
		Attr:     filer.Attr{Mode: 0644, Crtime: time.Unix(1, 0), Mtime: time.Unix(1, 0), FileSize: 3},
	}, 0); err != nil {
		t.Fatalf("insert /d/x: %v", err)
	}
	if err := mc.BeginDirectoryBuild(ctx, "/e"); err != nil {
		t.Fatalf("begin build of /e: %v", err)
	}

	store.full.Store(true)
	tsNs := time.Now().UnixNano()
	resp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/d",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      fileEntry("x", 1),
			NewEntry:      fileEntry("x", 2),
			NewParentPath: "/e",
		},
		TsNs: tsNs,
	}
	if err := applySubscribedEvent(mc, resp); err != nil {
		t.Fatalf("an event the store refused failed the subscription: %v", err)
	}
	if got, want := dropped(), []util.FullPath{"/d", "/e"}; !sameDirs(got, want) {
		t.Errorf("dropped listings %v, want %v", got, want)
	}

	store.full.Store(false)
	// The build's listing was taken before the rename.
	if err := mc.CompleteDirectoryBuild(ctx, "/e", tsNs-1, nil); err != nil {
		t.Fatalf("complete build of /e: %v", err)
	}
	if entry, _, err := mc.FindEntry(ctx, "/e/x"); err != nil || entry == nil {
		t.Fatalf("/e/x is missing from the listing the build published: %v", err)
	}
}

// A refused event is handled in the apply step that refused it, before the
// apply returns and so before any request queued after it. Handled later, a
// peer's rename of /d/x to /e/x could be handled after this mount's own create
// of a new /d/x, and the rename's kernel invalidation, which moves the inode
// at /d/x to /e/x, would move the new file.
func TestRefusedEventIsHandledInTheApplyStepThatRefusedIt(t *testing.T) {
	mc, store, dropped, invalidations := newFullDiskMetaCache(t, "/", "/d", "/e")
	defer mc.Shutdown()
	store.full.Store(true)

	resp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/d",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      fileEntry("x", 1),
			NewEntry:      fileEntry("x", 1),
			NewParentPath: "/e",
		},
		TsNs: time.Now().UnixNano(),
	}
	if err := mc.ApplyMetadataResponse(context.Background(), resp, SubscriberMetadataResponseApplyOptions); err == nil {
		t.Fatal("the full store took the rename")
	}
	if got, want := dropped(), []util.FullPath{"/d", "/e"}; !sameDirs(got, want) {
		t.Errorf("listings dropped by the apply: %v, want %v", got, want)
	}
	mc.WaitForEntryInvalidations()
	if got := invalidations.paths(); countPath(got, "/d/x") == 0 || countPath(got, "/e/x") == 0 {
		t.Errorf("kernel invalidations from the apply: %v, want /d/x and /e/x", got)
	}
}

// tombstoneRefusingStore takes everything but the records of removed names.
type tombstoneRefusingStore struct {
	filer.VirtualFilerStore
}

func (s tombstoneRefusingStore) KvPut(ctx context.Context, key []byte, value []byte) error {
	if len(value) > 8 && value[8] == entryVersionTombstone {
		return errCacheDiskFull
	}
	return s.VirtualFilerStore.KvPut(ctx, key, value)
}

// The cache disk is full when a file whose create was never stored is to go. A
// cached listing would go on naming the file, or call the name free although the
// filer may have it: it goes, and the filer is asked.
func TestDropUnstoredOnAFullDiskDropsTheListing(t *testing.T) {
	for _, tc := range []struct {
		name string
		fill func(mc *MetaCache, store *fullDiskStore)
		want []util.FullPath
	}{
		{"room", func(*MetaCache, *fullDiskStore) {}, nil},
		{"no room to delete the entry", func(_ *MetaCache, store *fullDiskStore) { store.full.Store(true) }, []util.FullPath{"/dir"}},
		{"no room for the record of its removal", func(mc *MetaCache, _ *fullDiskStore) {
			mc.localStore = tombstoneRefusingStore{mc.localStore}
		}, []util.FullPath{"/dir"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mc, store, dropped, _ := newFullDiskMetaCache(t, "/dir")
			defer mc.Shutdown()
			created := &filer.Entry{FullPath: "/dir/f", Attr: filer.Attr{Mode: 0644, Inode: 7}}
			if err := mc.InsertEntry(context.Background(), created, 0); err != nil {
				t.Fatal(err)
			}
			tc.fill(mc, store)
			if !mc.DropUnstored(context.Background(), "/dir/f", 7) {
				t.Fatal("the entry of the create was not found")
			}
			if got := dropped(); !sameDirs(got, tc.want) {
				t.Fatalf("dropped the listings %v, want %v", got, tc.want)
			}
		})
	}
}

// Another client renames the directory of a file that no filer has yet. What the cache
// has of the file goes along, and what it has of other files stays: one at the old name
// since, and one that the renamed directory has by the name.
func TestMoveUnstoredMovesThatFileOnly(t *testing.T) {
	const from, to = util.FullPath("/dir.tmp/f"), util.FullPath("/dir/f")
	for name, tc := range map[string]struct {
		cached map[util.FullPath]uint64 // by path, the number of the file there
		want   map[util.FullPath]uint64
	}{
		"the entry of its create":      {map[util.FullPath]uint64{from: 7}, map[util.FullPath]uint64{to: 7}},
		"no entry":                     {nil, map[util.FullPath]uint64{to: 7}},
		"a later file at the old name": {map[util.FullPath]uint64{from: 8}, map[util.FullPath]uint64{from: 8, to: 7}},
		"another file at the new one":  {map[util.FullPath]uint64{from: 7, to: 9}, map[util.FullPath]uint64{to: 9}},
	} {
		t.Run(name, func(t *testing.T) {
			mc, _, _, _ := newFullDiskMetaCache(t, "/dir.tmp", "/dir")
			defer mc.Shutdown()
			entry := func(path util.FullPath, inode uint64) *filer.Entry {
				return &filer.Entry{FullPath: path, Attr: filer.Attr{Mode: 0644, Inode: inode}}
			}
			for path, inode := range tc.cached {
				versionTsNs := int64(5)
				if inode == 7 {
					versionTsNs = 0
				}
				if err := mc.InsertEntry(context.Background(), entry(path, inode), versionTsNs); err != nil {
					t.Fatal(err)
				}
			}
			if err := mc.MoveUnstored(context.Background(), from, entry(to, 7)); err != nil {
				t.Fatal(err)
			}
			for _, path := range []util.FullPath{from, to} {
				var inode uint64
				if found, _, err := mc.FindEntry(context.Background(), path); err == nil && found != nil {
					inode = found.Attr.Inode
				}
				if inode != tc.want[path] {
					t.Errorf("%s has the file %d, want %d", path, inode, tc.want[path])
				}
			}
			if tc.want[to] == 7 && !mc.DropUnstored(context.Background(), to, 7) {
				t.Error("it does not count as a file that no filer has")
			}
		})
	}
}
