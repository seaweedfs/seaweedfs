package meta_cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
)

func TestDiscardDirectoryBuildsKeepsAnInFlightBuildUnpublished(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()

	dir := util.FullPath("/dir")
	if err := mc.BeginDirectoryBuild(context.Background(), dir); err != nil {
		t.Fatalf("begin build: %v", err)
	}
	insertCacheEntry(t, mc, "/dir/old.txt")

	var resets int32
	mc.DiscardDirectoryBuilds(func() { atomic.AddInt32(&resets, 1) })
	err := mc.CompleteDirectoryBuild(context.Background(), dir, 0, nil)
	if !errors.Is(err, ErrDirectoryBuildDiscarded) {
		t.Fatalf("complete build = %v, want ErrDirectoryBuildDiscarded", err)
	}
	if mc.IsDirectoryCached(dir) {
		t.Fatal("a discarded build must not mark its directory cached")
	}
	if got := atomic.LoadInt32(&resets); got != 1 {
		t.Fatalf("resetFn ran %d times, want once in the apply loop", got)
	}

	// A build that begins after the discard publishes as usual.
	if err := mc.BeginDirectoryBuild(context.Background(), dir); err != nil {
		t.Fatalf("begin second build: %v", err)
	}
	if err := mc.CompleteDirectoryBuild(context.Background(), dir, 0, nil); err != nil {
		t.Fatalf("complete second build: %v", err)
	}
	if !mc.IsDirectoryCached(dir) {
		t.Fatal("a build begun after the discard should be cached")
	}
}

// discardListClient serves a first listing that blocks until released, as one
// read under a grant that is then distrusted, and later listings at once.
type discardListClient struct {
	filer_pb.SeaweedFilerClient
	first, later []*filer_pb.ListEntriesResponse
	entered      chan struct{}
	release      chan struct{}

	mu    sync.Mutex
	calls int
}

func (c *discardListClient) ListEntries(ctx context.Context, _ *filer_pb.ListEntriesRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	c.mu.Lock()
	c.calls++
	call := c.calls
	c.mu.Unlock()
	if call == 1 {
		return &ctxAwareListStream{ctx: ctx, responses: c.first, entered: c.entered, release: c.release}, nil
	}
	open := make(chan struct{})
	close(open)
	return &ctxAwareListStream{ctx: ctx, responses: c.later, entered: make(chan struct{}), release: open}, nil
}

func listedFile(name string) *filer_pb.ListEntriesResponse {
	return &filer_pb.ListEntriesResponse{
		Entry: &filer_pb.Entry{
			Name:       name,
			Attributes: &filer_pb.FuseAttributes{Crtime: 1, Mtime: 1, FileMode: 0100644, FileSize: 3},
		},
		SnapshotTsNs: 100,
	}
}

func TestEnsureVisitedListsAgainAfterItsBuildIsDiscarded(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()

	client := &discardListClient{
		first:   []*filer_pb.ListEntriesResponse{listedFile("old.txt")},
		later:   []*filer_pb.ListEntriesResponse{listedFile("new.txt")},
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	visited := make(chan error, 1)
	go func() {
		visited <- EnsureVisited(context.Background(), mc, &buildFilerAccessor{client: client}, util.FullPath("/dir"), 0)
	}()
	select {
	case <-client.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the build never reached the filer listing")
	}

	// The grant narrows while the first listing is in flight.
	mc.DiscardDirectoryBuilds(nil)
	close(client.release)

	select {
	case err := <-visited:
		if err != nil {
			t.Fatalf("EnsureVisited: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("EnsureVisited did not finish")
	}
	if !mc.IsDirectoryCached("/dir") {
		t.Fatal("/dir should be cached from the second listing")
	}
	if _, _, err := mc.FindEntry(context.Background(), "/dir/old.txt"); err == nil {
		t.Fatal("an entry from the discarded listing survived")
	}
	if _, _, err := mc.FindEntry(context.Background(), "/dir/new.txt"); err != nil {
		t.Fatalf("an entry from the second listing is missing: %v", err)
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	if client.calls != 2 {
		t.Fatalf("listed %d times, want 2", client.calls)
	}
}
