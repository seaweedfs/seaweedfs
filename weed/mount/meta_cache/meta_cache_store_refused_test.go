package meta_cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
)

// fullDiskBatchStore fails a build's batched writes while full is set, the
// way the leveldb store does once the cache disk has no space left. Like the
// store, it writes nothing, and so cannot fail, for an empty batch.
type fullDiskBatchStore struct {
	metaBatchStore
	full atomic.Bool
}

func (s *fullDiskBatchStore) BatchInsertEntries(ctx context.Context, entries []*filer.Entry) error {
	if s.full.Load() && len(entries) > 0 {
		return errCacheDiskFull
	}
	return s.metaBatchStore.BatchInsertEntries(ctx, entries)
}

func (s *fullDiskBatchStore) BatchDeleteEntries(ctx context.Context, paths []util.FullPath) error {
	if s.full.Load() && len(paths) > 0 {
		return errCacheDiskFull
	}
	return s.metaBatchStore.BatchDeleteEntries(ctx, paths)
}

// countingListClient counts the listings a build asks the filer for.
type countingListClient struct {
	buildListClient
	lists atomic.Int32
}

func (c *countingListClient) ListEntries(ctx context.Context, in *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	c.lists.Add(1)
	return c.buildListClient.ListEntries(ctx, in, opts...)
}

func shortStoreRefusalBackoff(t *testing.T, d time.Duration) {
	t.Helper()
	saved := storeRefusalBackoff
	storeRefusalBackoff = d
	t.Cleanup(func() { storeRefusalBackoff = saved })
}

func countChildren(t *testing.T, mc *MetaCache, dir util.FullPath) int {
	t.Helper()
	count := 0
	if _, err := mc.ListDirectoryEntries(context.Background(), dir, "", false, 1000, func(*filer.Entry) (bool, error) {
		count++
		return true, nil
	}); err != nil {
		t.Fatalf("list %s: %v", dir, err)
	}
	return count
}

// A build on a full cache disk used to fail the listing with EIO. It now
// reports a LocalStoreError, which ReadDir answers from the filer; the next
// builds wait out a backoff instead of re-listing the directory only to fail
// at the first insert again; and once the disk has room the directory caches.
func TestEnsureVisitedOnAFullDiskReportsLocalStoreErrorAndBacksOff(t *testing.T) {
	shortStoreRefusalBackoff(t, 200*time.Millisecond)
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	store := &fullDiskBatchStore{metaBatchStore: mc.batchStore}
	mc.batchStore = store
	store.full.Store(true)

	client := &countingListClient{buildListClient: buildListClient{responses: listResponses(3)}}
	accessor := &buildFilerAccessor{client: client}

	err := EnsureVisited(context.Background(), mc, accessor, "/d", 0)
	var refused *LocalStoreError
	if !errors.As(err, &refused) {
		t.Fatalf("EnsureVisited on a full disk = %v, want a LocalStoreError", err)
	}
	if refused.Path != "/d" || !errors.Is(err, errCacheDiskFull) {
		t.Errorf("refusal = %v, want /d refused with the store's error", err)
	}
	if mc.IsDirectoryCached("/d") {
		t.Error("a directory the store refused is reported cached")
	}
	lists := client.lists.Load()

	// Within the backoff no build is tried: not for this directory, not for
	// another one, and the filer is not asked to list either.
	for _, dir := range []util.FullPath{"/d", "/e"} {
		if err := EnsureVisited(context.Background(), mc, accessor, dir, 0); !errors.As(err, &refused) || refused.Path != dir {
			t.Fatalf("EnsureVisited(%s) within the backoff = %v, want a LocalStoreError for it", dir, err)
		}
	}
	if got := client.lists.Load(); got != lists {
		t.Errorf("the filer was asked for %d more listings within the backoff, want none", got-lists)
	}

	// The disk has room again: after the backoff the directory caches.
	store.full.Store(false)
	time.Sleep(250 * time.Millisecond)
	if err := EnsureVisited(context.Background(), mc, accessor, "/d", 0); err != nil {
		t.Fatalf("EnsureVisited after the backoff = %v", err)
	}
	if !mc.IsDirectoryCached("/d") {
		t.Fatal("directory not cached once the store took writes again")
	}
	if n := countChildren(t, mc, "/d"); n != 3 {
		t.Errorf("cached %d children, want 3", n)
	}
}

// A rebuild that cannot wipe the children it is replacing fails on the store
// too, not on the filer.
func TestEnsureVisitedRebuildThatCannotWipeReportsLocalStoreError(t *testing.T) {
	shortStoreRefusalBackoff(t, time.Minute)
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	ctx := context.Background()
	for _, name := range []string{"old1", "old2"} {
		if err := mc.InsertEntry(ctx, &filer.Entry{FullPath: util.FullPath("/d").Child(name), Attr: filer.Attr{Mode: 0o644}}, 0); err != nil {
			t.Fatal(err)
		}
	}
	store := &fullDiskBatchStore{metaBatchStore: mc.batchStore}
	mc.batchStore = store
	store.full.Store(true)

	accessor := &buildFilerAccessor{client: &buildListClient{responses: listResponses(3)}}
	err := EnsureVisited(ctx, mc, accessor, "/d", 0)
	var refused *LocalStoreError
	if !errors.As(err, &refused) {
		t.Fatalf("EnsureVisited = %v, want a LocalStoreError", err)
	}
	if mc.IsDirectoryCached("/d") {
		t.Error("a directory the store refused is reported cached")
	}
}

// The listing fits, but the store refuses the event buffered during it when
// the build completes. That is the store too.
func TestEnsureVisitedRefusedReplayReportsLocalStoreError(t *testing.T) {
	shortStoreRefusalBackoff(t, time.Minute)
	mc, store, _, _ := newFullDiskMetaCache(t, "/")
	defer mc.Shutdown()

	var applyErr error
	accessor := &buildFilerAccessor{client: &buildListClient{
		responses: listResponses(2),
		onFirstRecv: func() {
			// A peer creates a file while the listing streams: the event is
			// buffered for the build, and the disk fills before it completes.
			store.full.Store(true)
			applyErr = mc.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
				Directory: "/d",
				TsNs:      time.Now().Add(time.Hour).UnixNano(),
				EventNotification: &filer_pb.EventNotification{
					NewEntry:      fileEntry("late.txt", 2),
					NewParentPath: "/d",
				},
			}, SubscriberMetadataResponseApplyOptions)
		},
	}}

	err := EnsureVisited(context.Background(), mc, accessor, "/d", 0)
	if applyErr != nil {
		t.Fatalf("buffering the event: %v", applyErr)
	}
	var refused *LocalStoreError
	if !errors.As(err, &refused) {
		t.Fatalf("EnsureVisited = %v, want a LocalStoreError", err)
	}
	if mc.IsDirectoryCached("/d") {
		t.Error("a directory whose replay the store refused is reported cached")
	}
	if mc.storeRefusal() == nil {
		t.Error("a refused replay did not start the backoff")
	}
}

// A listing the filer fails is not the store's doing: no backoff.
func TestEnsureVisitedFilerFailureStartsNoStoreBackoff(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()

	accessor := &buildFilerAccessor{client: failingListClient{err: errors.New("filer exploded")}}
	err := EnsureVisited(context.Background(), mc, accessor, "/d", 0)
	if err == nil {
		t.Fatal("EnsureVisited with a failing filer = nil")
	}
	var refused *LocalStoreError
	if errors.As(err, &refused) {
		t.Fatalf("a filer failure was reported as the store's: %v", err)
	}
	if mc.storeRefusal() != nil {
		t.Error("a filer failure started the store backoff")
	}
}

type failingListClient struct {
	filer_pb.SeaweedFilerClient
	err error
}

func (c failingListClient) ListEntries(context.Context, *filer_pb.ListEntriesRequest, ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	return nil, c.err
}

// A build discarded by a distrust is listed again. That is not the store's
// doing: it starts no backoff.
func TestEnsureVisitedDiscardedBuildStartsNoStoreBackoff(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()

	var discardOnce sync.Once
	accessor := &buildFilerAccessor{client: &buildListClient{
		responses: listResponses(2),
		onFirstRecv: func() {
			discardOnce.Do(func() { mc.DiscardDirectoryBuilds(func() {}) })
		},
	}}
	if err := EnsureVisited(context.Background(), mc, accessor, "/d", 0); err != nil {
		t.Fatalf("EnsureVisited = %v", err)
	}
	if !mc.IsDirectoryCached("/d") {
		t.Error("directory not cached once its discarded build was listed again")
	}
	if mc.storeRefusal() != nil {
		t.Error("a discarded build started the store backoff")
	}
}
