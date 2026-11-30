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
