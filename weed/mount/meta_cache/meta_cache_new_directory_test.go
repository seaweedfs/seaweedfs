package meta_cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A directory this mount made is cached from the start, until an event says
// that the cache can be wrong about what it holds.
func TestNewDirectoryStaysCached(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	event := func(tsNs int64, removal bool) *filer_pb.SubscribeMetadataResponse {
		change := &filer_pb.EventNotification{NewEntry: fileEntry("f", 1), NewParentPath: string(dir)}
		if removal {
			change = &filer_pb.EventNotification{OldEntry: fileEntry("f", 1)}
		}
		return &filer_pb.SubscribeMetadataResponse{Directory: string(dir), TsNs: tsNs, EventNotification: change}
	}
	for _, tt := range []struct {
		name    string
		event   *filer_pb.SubscribeMetadataResponse
		options MetadataResponseApplyOptions
		listed  bool
		cached  bool
	}{
		{"a file made in it", event(2000, false), SubscriberMetadataResponseApplyOptions, false, true},
		{"a file made before it", event(500, false), SubscriberMetadataResponseApplyOptions, false, false},
		{"a file removed before it", event(500, true), SubscriberMetadataResponseApplyOptions, false, true},
		{"a file made here, at a filer whose clock is behind", event(500, false), LocalMetadataResponseApplyOptions, false, true},
		{"a file made before it, listed since", event(500, false), SubscriberMetadataResponseApplyOptions, true, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mc, cached, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
			defer mc.Shutdown()
			mc.SetUncacheFn(func(dir util.FullPath) { cached[dir] = false })
			mc.BeginNewDirectory(dir, 1)
			mc.PublishNewDirectory(ctx, dir, 7, 1000, true)
			if tt.listed {
				if err := mc.BeginDirectoryBuild(ctx, dir); err != nil {
					t.Fatal(err)
				}
				if err := mc.CompleteDirectoryBuild(ctx, dir, 1500, nil); err != nil {
					t.Fatal(err)
				}
			}
			if err := mc.ApplyMetadataResponse(ctx, tt.event, tt.options); err != nil {
				t.Fatal(err)
			}
			if got := mc.IsDirectoryCached(dir); got != tt.cached {
				t.Errorf("cached = %v, want %v", got, tt.cached)
			}
		})
	}
}

// The parent of a directory is not cached, and cannot tell that the event of a
// removal is late and of an earlier directory.
func TestRemovalOfADirectoryOfTheName(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	made := func(mc *MetaCache) { mc.PublishNewDirectory(ctx, dir, 7, 1000, true) }
	listedAt := func(snapshotTsNs int64) func(*MetaCache) {
		return func(mc *MetaCache) {
			if err := mc.BeginDirectoryBuild(ctx, dir); err != nil {
				t.Fatal(err)
			}
			if err := mc.CompleteDirectoryBuild(ctx, dir, snapshotTsNs, nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	listed := listedAt(1000)
	for _, tt := range []struct {
		name   string
		have   func(*MetaCache)
		inode  uint64
		tsNs   int64
		stays  bool // what the cache has of the directory
		cached bool
	}{
		{"another than the one made here", made, 6, 500, true, true},
		{"another, by a filer whose clock is ahead", made, 6, 2000, true, true},
		{"another, after the event of an entry in the one made here", func(mc *MetaCache) {
			made(mc)
			if err := mc.ApplyMetadataResponse(ctx, &filer_pb.SubscribeMetadataResponse{Directory: string(dir), TsNs: 1200,
				EventNotification: &filer_pb.EventNotification{NewEntry: fileEntry("g", 1), NewParentPath: string(dir)}}, SubscriberMetadataResponseApplyOptions); err != nil {
				t.Fatal(err)
			}
		}, 6, 2000, true, false},
		{"the one made here", made, 7, 2000, false, false},
		{"the one made here, by a filer whose clock is behind", made, 7, 500, false, false},
		{"one without a number, before the mkdir", made, 0, 500, false, false},
		{"one without a number, after the mkdir", made, 0, 2000, false, false},
		{"before the listing", listed, 6, 500, false, false},
		{"after the listing", listed, 6, 2000, false, false},
		{"a listing without a stamp", listedAt(0), 6, 500, false, false},
		{"another than the one made here, listed since", func(mc *MetaCache) { made(mc); listedAt(1500)(mc) }, 6, 2000, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mc, cached, _, _ := newTestMetaCache(t, map[util.FullPath]bool{})
			defer mc.Shutdown()
			mc.SetUncacheFn(func(dir util.FullPath) { cached[dir] = false })
			tt.have(mc)
			if err := mc.InsertEntry(ctx, filer.FromPbEntry(string(dir), fileEntry("f", 1)), 1500); err != nil {
				t.Fatal(err)
			}
			removed := dirEntry("dir")
			removed.Attributes.Inode = tt.inode
			if err := mc.ApplyMetadataResponse(ctx, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: tt.tsNs,
				EventNotification: &filer_pb.EventNotification{OldEntry: removed}}, SubscriberMetadataResponseApplyOptions); err != nil {
				t.Fatal(err)
			}
			if _, _, err := mc.FindEntry(ctx, dir.Child("f")); (err == nil) != tt.stays {
				t.Errorf("the file in it: %v, stays = %v", err, tt.stays)
			}
			if got := mc.IsDirectoryCached(dir); got != tt.cached {
				t.Errorf("cached = %v, want %v", got, tt.cached)
			}
		})
	}
}

// The event of a removal takes away what a listing of the directory inserted so
// far. The listing is not published without it.
func TestRemovalDuringAListingOfTheDirectory(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{})
	defer mc.Shutdown()
	if err := mc.BeginDirectoryBuild(ctx, dir); err != nil {
		t.Fatal(err)
	}
	if err := mc.InsertEntry(ctx, filer.FromPbEntry(string(dir), fileEntry("f", 1)), 1500); err != nil {
		t.Fatal(err)
	}
	if err := mc.ApplyMetadataResponse(ctx, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: 500,
		EventNotification: &filer_pb.EventNotification{OldEntry: dirEntry("dir")}}, SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatal(err)
	}
	if err := mc.CompleteDirectoryBuild(ctx, dir, 1000, nil); !errors.Is(err, ErrDirectoryBuildDiscarded) {
		t.Errorf("the listing ends with %v, want %v", err, ErrDirectoryBuildDiscarded)
	}
	if mc.IsDirectoryCached(dir) {
		t.Error("cached without the file")
	}
}

// What is noted of a new directory goes with it.
func TestNewDirectoryIsForgotten(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	for name, end := range map[string]func(*MetaCache){
		"not made": func(mc *MetaCache) {
			mc.BeginNewDirectory(dir, 1)
			mc.AbortNewDirectory(dir)
		},
		"left by the kernel": func(mc *MetaCache) { mc.PurgeDirectoryChildren(dir, nil) },
		"wiped":              func(mc *MetaCache) { _ = mc.DeleteFolderChildren(ctx, dir) },
		"removed": func(mc *MetaCache) {
			_ = mc.ApplyMetadataResponse(ctx, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: 2000,
				EventNotification: &filer_pb.EventNotification{OldEntry: dirEntry("dir")}}, SubscriberMetadataResponseApplyOptions)
		},
	} {
		t.Run(name, func(t *testing.T) {
			mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
			defer mc.Shutdown()
			if name != "not made" {
				mc.PublishNewDirectory(ctx, dir, 7, 1000, true)
			}
			end(mc)
			if err := mc.BeginDirectoryBuild(ctx, "/other"); err != nil { // after what the apply loop had to do
				t.Fatal(err)
			}
			mc.Lock()
			defer mc.Unlock()
			if len(mc.newDirs)+len(mc.madeDirs) != 0 {
				t.Errorf("still noted: making %v, made %v", mc.newDirs, mc.madeDirs)
			}
		})
	}
}

// The cache still has a file of an earlier directory, at a version above the
// event of the file another mount makes in the new one while it is made here.
func TestNewDirectoryEventUnderAnEarlierVersion(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	mc, cached, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	mc.SetUncacheFn(func(dir util.FullPath) { cached[dir] = false })
	if err := mc.InsertEntry(ctx, filer.FromPbEntry(string(dir), fileEntry("f", 1)), 900); err != nil {
		t.Fatal(err)
	}
	mc.BeginNewDirectory(dir, 1)
	if err := mc.ApplyMetadataResponse(ctx, &filer_pb.SubscribeMetadataResponse{Directory: string(dir), TsNs: 800,
		EventNotification: &filer_pb.EventNotification{NewEntry: fileEntry("f", 1), NewParentPath: string(dir)}}, SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatal(err)
	}
	mc.PublishNewDirectory(ctx, dir, 7, 1000, true)
	if mc.IsDirectoryCached(dir) {
		t.Error("cached without the file another mount made in it")
	}
}

// A listing of the path in flight when this mount made the directory can be of
// the earlier one: it starts over, and the directory is not cached before.
func TestNewDirectoryDiscardsAListingInFlight(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	mc, cached, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	mc.SetUncacheFn(func(dir util.FullPath) { cached[dir] = false })
	if err := mc.BeginDirectoryBuild(ctx, dir); err != nil {
		t.Fatal(err)
	}
	if err := mc.InsertEntry(ctx, filer.FromPbEntry(string(dir), fileEntry("old", 1)), 900); err != nil {
		t.Fatal(err)
	}
	mc.BeginNewDirectory(dir, 1)
	mc.PublishNewDirectory(ctx, dir, 7, 1000, true)
	if err := mc.CompleteDirectoryBuild(ctx, dir, 950, nil); !errors.Is(err, ErrDirectoryBuildDiscarded) {
		t.Fatalf("completing the listing in flight: %v", err)
	}
	if mc.IsDirectoryCached(dir) {
		t.Fatal("cached with what the earlier directory held")
	}
	if err := mc.AbortDirectoryBuild(ctx, dir); err != nil {
		t.Fatal(err)
	}
	if err := mc.BeginDirectoryBuild(ctx, dir); err != nil {
		t.Fatal(err)
	}
	if err := mc.CompleteDirectoryBuild(ctx, dir, 1200, nil); err != nil {
		t.Fatalf("the listing that started over: %v", err)
	}
	if !mc.IsDirectoryCached(dir) {
		t.Error("not cached after the listing that started over")
	}
}

// A listing of the path that published while this mount made the directory can
// be of the earlier one, or hold what another mount put in the new one: the
// new directory must not be cached without that.
func TestNewDirectoryAfterAListingPublishedMeanwhile(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	mc, cached, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	mc.SetUncacheFn(func(dir util.FullPath) { cached[dir] = false })
	mc.BeginNewDirectory(dir, 1)
	if err := mc.BeginDirectoryBuild(ctx, dir); err != nil {
		t.Fatal(err)
	}
	if err := mc.InsertEntry(ctx, filer.FromPbEntry(string(dir), fileEntry("f", 1)), 1100); err != nil {
		t.Fatal(err)
	}
	if err := mc.CompleteDirectoryBuild(ctx, dir, 1200, nil); err != nil {
		t.Fatal(err)
	}
	mc.PublishNewDirectory(ctx, dir, 7, 1000, true)
	if _, _, err := mc.FindEntry(ctx, dir.Child("f")); err != nil && mc.IsDirectoryCached(dir) {
		t.Errorf("cached without the file the listing took: %v", err)
	}
}

// A listing of the path in flight while the directory is made must not publish
// without what it inserted: its reader would list a directory missing them.
func TestNewDirectoryListingDoesNotPublishWithoutItsRows(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	mc, cached, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	mc.SetUncacheFn(func(dir util.FullPath) { cached[dir] = false })
	if err := mc.BeginDirectoryBuild(ctx, dir); err != nil {
		t.Fatal(err)
	}
	const n = 8 * rebuildWipeBatchSize // a wipe of them takes several holds of the lock
	fillRebuildWipeDir(t, mc, dir, n)
	mc.BeginNewDirectory(dir, 1)
	completed := make(chan error, 1)
	var started sync.Once
	complete := func() {
		started.Do(func() {
			go func() { completed <- mc.CompleteDirectoryBuild(ctx, dir, 1100, nil) }()
		})
	}
	mc.SetPinnedChildFn(func(*filer.Entry) bool {
		complete()
		return false
	})
	mc.PublishNewDirectory(ctx, dir, 7, 1000, true)
	complete()
	if err := <-completed; err == nil {
		if got := len(cachedChildNames(t, mc, dir)); got != n {
			t.Errorf("the listing published with %d of its %d entries", got, n)
		}
	} else if !errors.Is(err, ErrDirectoryBuildDiscarded) {
		t.Fatal(err)
	}
}

// The floor and child versions an earlier directory's listing left must not
// filter the event of a file made in the new one by a filer whose clock is behind.
func TestNewDirectoryLeavesTheVersionsOfAnEarlierOne(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	event := func(tsNs int64, old, new *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
		change := &filer_pb.EventNotification{OldEntry: old, NewEntry: new}
		if new != nil {
			change.NewParentPath = string(dir)
		}
		return &filer_pb.SubscribeMetadataResponse{Directory: string(dir), TsNs: tsNs, EventNotification: change}
	}
	for _, tt := range []struct {
		name, file string
		bounds     []string
		floorTsNs  int64
	}{
		{"a listing floor", "f", nil, 1500},
		{"a tombstone", "gone", nil, 1500},
		{"a section floor", "f", []string{"m"}, 1000},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mc, cached, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
			defer mc.Shutdown()
			mc.SetUncacheFn(func(dir util.FullPath) { cached[dir] = false })
			buildSectionedDir(t, mc, dir, tt.floorTsNs, tt.bounds)
			if tt.bounds != nil {
				refreshSection(t, mc, 1500)
			}
			for _, resp := range []*filer_pb.SubscribeMetadataResponse{
				event(1550, nil, fileEntry("gone", 1)),
				event(1600, fileEntry("gone", 1), nil),
			} {
				if err := mc.ApplyMetadataResponse(ctx, resp, SubscriberMetadataResponseApplyOptions); err != nil {
					t.Fatal(err)
				}
			}
			mc.BeginNewDirectory(dir, 1)
			mc.PublishNewDirectory(ctx, dir, 7, 2000, true)
			if !mc.IsDirectoryCached(dir) {
				t.Fatal("the new directory is not cached")
			}
			if err := mc.ApplyMetadataResponse(ctx, event(1400, nil, fileEntry(tt.file, 1)), SubscriberMetadataResponseApplyOptions); err != nil {
				t.Fatal(err)
			}
			if _, _, err := mc.FindEntry(ctx, dir.Child(tt.file)); err != nil && mc.IsDirectoryCached(dir) {
				t.Errorf("cached without the file made in it: %v", err)
			}
		})
	}
}

// recordKeepingStore fails to delete a version record while keep is set.
type recordKeepingStore struct {
	filer.VirtualFilerStore
	keep atomic.Bool
}

func (s *recordKeepingStore) KvDelete(ctx context.Context, key []byte) error {
	if s.keep.Load() {
		return errCacheDiskFull
	}
	return s.VirtualFilerStore.KvDelete(ctx, key)
}

// A version record the store failed to delete filters the event of its child,
// so the directory is not cached over it.
func TestVersionRecordsThatStayLeaveTheDirectoryUncached(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	event := func(tsNs int64, old, new *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
		change := &filer_pb.EventNotification{OldEntry: old, NewEntry: new}
		if new != nil {
			change.NewParentPath = string(dir)
		}
		return &filer_pb.SubscribeMetadataResponse{Directory: string(dir), TsNs: tsNs, EventNotification: change}
	}
	for _, tt := range []struct {
		name  string
		cache func(*testing.T, *MetaCache)
	}{
		{"a listing without a snapshot", func(t *testing.T, mc *MetaCache) {
			if err := mc.BeginDirectoryBuild(ctx, dir); err != nil {
				t.Fatal(err)
			}
			if err := mc.CompleteDirectoryBuild(ctx, dir, 0, nil); err == nil {
				t.Error("the listing published")
			}
		}},
		{"a new directory", func(t *testing.T, mc *MetaCache) {
			mc.BeginNewDirectory(dir, 1)
			mc.PublishNewDirectory(ctx, dir, 7, 2000, true)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mc, cached, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
			defer mc.Shutdown()
			mc.SetUncacheFn(func(dir util.FullPath) { cached[dir] = false })
			store := &recordKeepingStore{VirtualFilerStore: mc.localStore}
			mc.localStore = store
			buildSectionedDir(t, mc, dir, 1000, nil)
			for _, resp := range []*filer_pb.SubscribeMetadataResponse{
				event(1550, nil, fileEntry("gone", 1)),
				event(1600, fileEntry("gone", 1), nil),
			} {
				if err := mc.ApplyMetadataResponse(ctx, resp, SubscriberMetadataResponseApplyOptions); err != nil {
					t.Fatal(err)
				}
			}
			cached[dir] = false
			store.keep.Store(true)
			tt.cache(t, mc)
			store.keep.Store(false)
			if err := mc.ApplyMetadataResponse(ctx, event(1500, nil, fileEntry("gone", 1)), SubscriberMetadataResponseApplyOptions); err != nil {
				t.Fatal(err)
			}
			if _, _, err := mc.FindEntry(ctx, dir.Child("gone")); err != nil && mc.IsDirectoryCached(dir) {
				t.Errorf("cached without the file: %v", err)
			}
		})
	}
}
