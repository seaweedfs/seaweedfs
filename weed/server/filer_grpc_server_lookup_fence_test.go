package weed_server

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// One lookup reads an object just before it expires; a second finds it
// expired and deletes it. The first must not return the object under a fence
// above that delete, or a client skips the delete as already reflected.
func TestLookupFenceNotAboveAConcurrentExpiryDelete(t *testing.T) {
	fs, store := newTxnTestServer(t, nil)
	const path = "/buckets/bkt/obj"
	live := newFileEntry(path, 1)
	live.TtlSec = 3600
	live.Mtime = time.Now()
	live.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
	store.entries[path] = live

	var first atomic.Bool
	firstRead := make(chan struct{})
	release := make(chan struct{})
	store.afterFind = func(p util.FullPath) {
		if p != path || !first.CompareAndSwap(false, true) {
			return
		}
		// the object expires right after this read
		store.mu.Lock()
		expired := live.ShallowClone()
		expired.Mtime = time.Now().Add(-2 * time.Hour)
		store.entries[path] = expired
		store.mu.Unlock()
		close(firstRead)
		select {
		case <-release:
		case <-time.After(time.Second):
		}
	}

	lookup := func() (*filer_pb.LookupDirectoryEntryResponse, error) {
		return fs.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/bkt", Name: "obj"})
	}
	type result struct {
		resp *filer_pb.LookupDirectoryEntryResponse
		err  error
	}
	firstDone := make(chan result, 1)
	go func() {
		resp, err := lookup()
		firstDone <- result{resp, err}
	}()
	<-firstRead
	secondDone := make(chan result, 1)
	go func() {
		resp, err := lookup()
		close(release)
		secondDone <- result{resp, err}
	}()
	a, b := <-firstDone, <-secondDone

	if !errors.Is(b.err, filer_pb.ErrNotFound) {
		t.Fatalf("second lookup: %v, want the expired object deleted", b.err)
	}
	if _, found := store.entries[path]; found {
		t.Fatal("expired object still stored")
	}
	// The store hands the first lookup its copy before the hook expires the
	// object, so it returns the live object.
	if a.err != nil || a.resp.GetEntry() == nil {
		t.Fatalf("first lookup: err=%v entry=%v, want the live object", a.err, a.resp.GetEntry())
	}
	deletePos := fs.filer.LocalMetaLogBuffer.LastTsNs.Load()
	if a.resp.LogTsNs >= deletePos {
		t.Fatalf("first lookup returned the object under fence %d, at or above its delete at %d", a.resp.LogTsNs, deletePos)
	}
}

// A lookup can miss a write that has its stamp and is not committed yet: one of
// another filer on the same store, or one made here to another name of a
// hard-linked file, which does not share its path lock. Its position stays below
// such a write, or a client drops the event as read, and shows the file as it
// was for as long as it is open.
func TestLookupPositionStaysBelowUncommittedWrites(t *testing.T) {
	fs, store := newTxnTestServer(t, nil)
	const path = "/buckets/bkt/obj"
	store.entries[path] = newFileEntry(path, 1)
	const self, peer = pb.ServerAddress("self:8888"), pb.ServerAddress("peer:8888")
	ma := filer.NewMetaAggregator(fs.filer, self, nil)
	fs.filer.MetaAggregator = ma
	t.Cleanup(ma.Shutdown)
	delivered := time.Now().Add(-time.Second).UnixNano()
	position := func() int64 {
		t.Helper()
		resp, err := fs.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/bkt", Name: "obj"})
		if err != nil {
			t.Fatal(err)
		}
		return resp.LogTsNs
	}

	// This filer's own writes: a lookup has all it committed, delivered or not.
	ma.TrackPeerForTesting(self)
	ma.ReportPeerWatermarksForTesting(self, delivered, delivered)
	stamped := fs.filer.StampMetaLogInflightForTest()
	store.afterFind = func(util.FullPath) { fs.filer.DoneMetaLogInflightForTest(stamped) } // committed once the read missed it
	if got := position(); got >= stamped {
		t.Errorf("position %d, want one below the write the read missed: %d", got, stamped)
	}
	store.afterFind = nil
	if got := position(); got < stamped {
		t.Errorf("position %d leaves out a write committed before the read: %d", got, stamped)
	}

	ma.TrackPeerForTesting(peer)
	ma.ReportPeerWatermarksForTesting(peer, delivered, delivered)
	store.afterFind = func(util.FullPath) {
		now := time.Now().UnixNano()
		ma.ReportPeerWatermarksForTesting(peer, now, now) // may be of a write the read missed
	}
	if got := position(); got != delivered {
		t.Errorf("position %d, want what the other filer had delivered before the read: %d", got, delivered)
	}
	store.afterFind = nil

	committed := time.Now().Add(time.Second).UnixNano()
	store.entries[path].CommitTsNs = committed
	if got := position(); got != committed {
		t.Errorf("position %d, want the commit the entry shows: %d", got, committed)
	}
}

// gatedMissingRemoteClient holds every stat until release closes, then
// answers not found.
type gatedMissingRemoteClient struct {
	remote_storage.RemoteStorageClient
	stats   atomic.Int32
	release chan struct{}
}

func (c *gatedMissingRemoteClient) StatFile(*remote_pb.RemoteStorageLocation) (*filer_pb.RemoteEntry, error) {
	c.stats.Add(1)
	<-c.release
	return nil, remote_storage.ErrRemoteObjectNotFound
}

// Concurrent lookups of a key missing both locally and on the remote mount
// share one remote stat: nothing is imported, so none needs the path to itself.
func TestLookupsOfRemoteMissShareOneStat(t *testing.T) {
	fs, _, _ := newRemoteMountTestServer(t)
	client := &gatedMissingRemoteClient{release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(client.release) }) }
	defer release()
	fs.filer.BuildGuardedRemoteClient = func(context.Context, *remote_pb.RemoteConf, bool) (remote_storage.RemoteStorageClient, error) {
		return client, nil
	}
	const lookups = 8
	errs := make(chan error, lookups)
	for i := 0; i < lookups; i++ {
		go func() {
			_, err := fs.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/b", Name: "missing.bin"})
			errs <- err
		}()
	}
	waitForLazyFetchJoiners(t, lookups-1)
	release()
	for i := 0; i < lookups; i++ {
		if err := <-errs; err == nil || !strings.Contains(err.Error(), filer_pb.ErrNotFound.Error()) {
			t.Fatalf("lookup: %v, want not found", err)
		}
	}
	if got := client.stats.Load(); got != 1 {
		t.Fatalf("%d remote stats for %d concurrent lookups of one missing key, want 1", got, lookups)
	}
}

// A lookup that skips the remote fetch answers a miss under a remote mount
// without a request to the remote, and still finds what the filer holds.
func TestLookupSkipRemoteFetchNeverStatsTheRemote(t *testing.T) {
	fs, store, _ := newRemoteMountTestServer(t)
	client := &gatedMissingRemoteClient{release: make(chan struct{})}
	close(client.release)
	fs.filer.BuildGuardedRemoteClient = func(context.Context, *remote_pb.RemoteConf, bool) (remote_storage.RemoteStorageClient, error) {
		return client, nil
	}
	held := remoteOnlyFileEntry("/buckets/b/held.bin")
	store.entries[string(held.FullPath)] = held
	for _, tc := range []struct {
		name  string
		skip  bool
		stats int32
		found bool
	}{
		{name: "held.bin", skip: true, found: true},
		{name: "missing.bin", skip: true},
		{name: "missing.bin", stats: 1},
	} {
		before := client.stats.Load()
		resp, err := fs.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/b", Name: tc.name, SkipRemoteFetch: tc.skip})
		if tc.found && (err != nil || resp.GetEntry() == nil) {
			t.Fatalf("%+v: entry %v, err %v, want it found", tc, resp.GetEntry(), err)
		}
		if !tc.found && !errors.Is(err, filer_pb.ErrNotFound) {
			t.Fatalf("%+v: err %v, want not found", tc, err)
		}
		if got := client.stats.Load() - before; got != tc.stats {
			t.Fatalf("%+v: %d remote stats", tc, got)
		}
	}
}

// waitForLazyFetchJoiners returns once n goroutines wait on a remote fetch
// another goroutine has in flight.
func waitForLazyFetchJoiners(t *testing.T, n int) {
	t.Helper()
	buf := make([]byte, 4<<20)
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		joined := 0
		for _, g := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
			header, _, _ := strings.Cut(g, "\n")
			if strings.Contains(header, "[sync.WaitGroup.Wait") && strings.Contains(g, "(*Filer).maybeLazyFetchFromRemote(") {
				joined++
			}
		}
		if joined >= n {
			return
		}
	}
	t.Fatalf("fewer than %d lookups joined the in-flight remote stat", n)
}
