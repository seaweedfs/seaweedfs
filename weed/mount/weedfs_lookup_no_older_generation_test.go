//go:build !freebsd

package mount

import (
	"context"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// generationFiler is the filer of a mount whose peer replaces a file again
// and again: it answers lookups from its store, which is ahead of the events
// the test hands the mount.
type generationFiler struct {
	*hardLinkFiler
	lookups atomic.Int32
	// afterRead, when set, runs once after a lookup has read the store and
	// before its answer leaves: what happens while the answer is on its way.
	afterRead func()
	// noCommitTsNs answers as a filer from before entries carried the stamp
	// of their write.
	noCommitTsNs bool
	// listingTaken, when set, is closed once a listing has read the store;
	// the listing is then sent after listingRelease.
	listingTaken, listingRelease chan struct{}
}

// set changes the filer's behavior under its lock: its handlers run on other
// goroutines than the test.
func (s *generationFiler) set(change func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change()
}

func (s *generationFiler) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	s.lookups.Add(1)
	resp, err := s.hardLinkFiler.LookupDirectoryEntry(ctx, r)
	s.mu.Lock()
	noCommitTsNs, afterRead := s.noCommitTsNs, s.afterRead
	s.afterRead = nil
	s.mu.Unlock()
	if resp.GetEntry() != nil && noCommitTsNs {
		resp.Entry.CommitTsNs = 0
	}
	if afterRead != nil {
		afterRead()
	}
	return resp, err
}

func (s *generationFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	s.mu.Lock()
	names := make([]string, 0, len(s.records))
	for name := range s.records {
		names = append(names, name)
	}
	sort.Strings(names)
	listed := make([]*filer_pb.Entry, 0, len(names))
	for _, name := range names {
		listed = append(listed, s.resolve(name))
	}
	snapshotTsNs := s.stamp
	taken, release := s.listingTaken, s.listingRelease
	s.mu.Unlock()
	if taken != nil {
		close(taken)
		<-release
	}
	for i, entry := range listed {
		resp := &filer_pb.ListEntriesResponse{Entry: entry}
		if i == 0 {
			resp.SnapshotTsNs = snapshotTsNs
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
	return nil
}

// generationTest is a mount of "/" whose file f a peer on another filer
// replaces by renaming a new file over it.
type generationTest struct {
	t    *testing.T
	wfs  *WFS
	fake *generationFiler
}

func newGenerationTest(t *testing.T) *generationTest {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	fake := &generationFiler{hardLinkFiler: &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}}
	startFakeFiler(t, wfs, fake)
	return &generationTest{t: t, wfs: wfs, fake: fake}
}

func generationFile(name string, inode, size uint64) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:       name,
		Chunks:     []*filer_pb.FileChunk{linkHandleChunk(inode, 0)},
		Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o644, Uid: 2000, Gid: 20, FileSize: size, Crtime: int64(inode), Mtime: int64(inode), Ctime: int64(inode)},
	}
}

// create stores the first generation of f on the filer and returns it with
// the position a listing taken now is complete through.
func (g *generationTest) create(inode, size uint64) (*filer_pb.Entry, int64) {
	g.fake.mu.Lock()
	defer g.fake.mu.Unlock()
	return g.fake.store(generationFile("f", inode, size)), g.fake.stamp
}

// publishRoot lists "/" into the cache with first in it, as a directory build
// does, so that the directory has its section table.
func (g *generationTest) publishRoot(first *filer_pb.Entry, listedTsNs int64) {
	g.t.Helper()
	ctx := context.Background()
	if err := g.wfs.metaCache.BeginDirectoryBuild(ctx, "/"); err != nil {
		g.t.Fatalf("begin build: %v", err)
	}
	if err := g.wfs.metaCache.InsertEntry(ctx, filer.FromPbEntry("/", first), listedTsNs); err != nil {
		g.t.Fatalf("list f: %v", err)
	}
	if err := g.wfs.metaCache.CompleteDirectoryBuild(ctx, "/", listedTsNs, nil); err != nil {
		g.t.Fatalf("complete build: %v", err)
	}
	if !g.wfs.metaCache.IsDirectoryCached("/") {
		g.t.Fatal("the build did not publish the directory")
	}
}

// peerRenameOver has the peer write a new file and rename it over f. The
// filer's store holds the new generation at once; the two events the rename
// logs are returned for the test to deliver.
func (g *generationTest) peerRenameOver(inode, size uint64) (removal, rename *filer_pb.SubscribeMetadataResponse) {
	g.fake.mu.Lock()
	defer g.fake.mu.Unlock()
	old := g.fake.resolve("f")
	tmp := g.fake.store(generationFile("f.tmp", inode, size))
	next := g.fake.store(generationFile("f", inode, size))
	delete(g.fake.records, "f.tmp")
	g.fake.stamp++
	removal = &filer_pb.SubscribeMetadataResponse{
		Directory: "/", TsNs: g.fake.stamp,
		EventNotification: &filer_pb.EventNotification{OldEntry: old, DeleteChunks: true},
	}
	g.fake.stamp++
	rename = &filer_pb.SubscribeMetadataResponse{
		Directory: "/", TsNs: g.fake.stamp,
		EventNotification: &filer_pb.EventNotification{OldEntry: tmp, NewEntry: next, NewParentPath: "/"},
	}
	return removal, rename
}

func (g *generationTest) deliver(events ...*filer_pb.SubscribeMetadataResponse) {
	for _, event := range events {
		if err := g.wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
			g.t.Errorf("apply the event at %d: %v", event.TsNs, err)
		}
	}
	g.wfs.metaCache.WaitForEntryInvalidations()
}

// wantSize looks f up as the kernel does, and forgets the node again so that
// the next lookup finds no record of the path. The size says which generation
// the lookup answered with.
func (g *generationTest) wantSize(when string, size uint64, filerLookups int32) {
	g.t.Helper()
	before := g.fake.lookups.Load()
	header, out := rootCaller(), &fuse.EntryOut{}
	code := g.wfs.Lookup(make(chan struct{}), &header, "f", out)
	if code == fuse.OK {
		g.wfs.Forget(out.NodeId, 1)
	}
	if code != fuse.OK || out.Attr.Size != size {
		g.t.Fatalf("lookup of f %s: %v with size %d, want OK with size %d", when, code, out.Attr.Size, size)
	}
	// The filer holds uid 2000, which this mount maps to 1000, whether the
	// answer comes from the filer or from the cache.
	if out.Attr.Uid != 1000 {
		g.t.Fatalf("lookup of f %s: uid %d, want the filer's 2000 mapped to 1000", when, out.Attr.Uid)
	}
	if asked := g.fake.lookups.Load() - before; asked != filerLookups {
		g.t.Fatalf("lookup of f %s asked the filer %d times, want %d", when, asked, filerLookups)
	}
}

// cachedSize is the size of the entry the cache holds at f, or -1 for none.
func (g *generationTest) cachedSize() int64 {
	g.t.Helper()
	entry, _, err := g.wfs.metaCache.FindEntry(context.Background(), "/f")
	if err == filer_pb.ErrNotFound {
		return -1
	}
	if err != nil {
		g.t.Fatalf("find f in the cache: %v", err)
	}
	return int64(entry.FileSize)
}

// staleSection makes the section of "/" stale by a burst of a peer's changes
// to another name, and records a refresh that failed moments ago, so that a
// lookup reads through without starting a refresh of its own.
func (g *generationTest) staleSection() {
	g.t.Helper()
	for i := uint64(0); i < 64; i++ {
		peerCreate(g.t, g.wfs, g.fake.hardLinkFiler, generationFile("g", 50, i))
	}
	if g.wfs.metaCache.IsNameFresh("/f") {
		g.t.Fatal("the burst of changes did not make the section stale")
	}
	g.wfs.inodeToPath.MarkSectionRefreshAttempt("/", "", time.Now())
}

// A peer on another filer renames a new file over f again and again. This
// mount gets the peer's events in batches, behind the store its own filer
// reads. A lookup that finds f between the two events of one rename asks the
// filer, which answers with the newest generation; the rest of the batch then
// ends at an earlier one. The lookups after it must not answer with that
// earlier generation.
func TestLookupDoesNotAnswerAnOlderGenerationThanTheFilerDid(t *testing.T) {
	g := newGenerationTest(t)
	first, listedTsNs := g.create(7, 100)
	g.publishRoot(first, listedTsNs)
	g.wantSize("in the cached directory", 100, 0)

	removal2, rename2 := g.peerRenameOver(8, 200)
	removal3, rename3 := g.peerRenameOver(9, 300)

	g.deliver(removal2)
	g.wantSize("between the two events of the first rename, the filer a generation further", 300, 1)
	g.deliver(rename2)
	g.wantSize("after the first rename's event, which is older than the filer's answer", 300, 0)
	g.wantSize("again", 300, 0)

	// The second rename's events are later than the answer and apply: its
	// removal takes the entry out until the rename's own event.
	g.deliver(removal3)
	g.wantSize("between the two events of the second rename", 300, 1)
	g.deliver(rename3)
	g.wantSize("after the second rename's event", 300, 0)

	// A later generation still arrives by its events alone.
	g.deliver(g.peerRenameOver(10, 400))
	g.wantSize("after a third rename's events", 400, 0)
}

// While the filer's answer is on its way the cache moves on, here by the
// events of the rename the filer read and of the one after it. The lookup
// answers with what the cache holds by then, as the lookups after it will.
func TestLookupAnswersWithTheCacheWhenItIsNewerThanTheFilersAnswer(t *testing.T) {
	g := newGenerationTest(t)
	first, listedTsNs := g.create(7, 100)
	g.publishRoot(first, listedTsNs)

	removal2, rename2 := g.peerRenameOver(8, 200)
	g.deliver(removal2)
	g.fake.set(func() {
		g.fake.afterRead = func() {
			// The filer has read the second generation.
			removal3, rename3 := g.peerRenameOver(9, 300)
			g.deliver(rename2, removal3, rename3)
		}
	})
	g.wantSize("answered by the filer with a generation the cache has passed", 300, 1)
	g.wantSize("after it", 300, 0)
}

// The filer reads f, a peer then unlinks it, and the unlink's event is
// applied before the filer's answer arrives. The answer does not put the name
// back into the cache.
func TestLookupAnswerDoesNotBringBackANameRemovedSince(t *testing.T) {
	g := newGenerationTest(t)
	first, listedTsNs := g.create(7, 100)
	g.publishRoot(first, listedTsNs)

	removal2, rename2 := g.peerRenameOver(8, 200)
	g.deliver(removal2)
	g.fake.set(func() {
		g.fake.afterRead = func() {
			unlink := peerDelete(t, g.fake.hardLinkFiler, "f")
			g.deliver(rename2, unlink)
		}
	})
	// The lookup and the unlink overlap: the lookup may still answer with
	// what the filer read.
	g.wantSize("read by the filer before a peer unlinked it", 200, 1)
	if size := g.cachedSize(); size != -1 {
		t.Fatalf("the cache holds f with size %d after its removal was applied, want no entry", size)
	}
	header, out := rootCaller(), &fuse.EntryOut{}
	if code := g.wfs.Lookup(make(chan struct{}), &header, "f", out); code != fuse.ENOENT {
		t.Fatalf("lookup of f after a peer unlinked it: %v, want ENOENT", code)
	}
}

// An entry without the stamp of its write, from a filer older than the stamp,
// has nothing to be ordered by: it is not stored, and events apply as before.
func TestLookupAnswerWithoutACommitStampIsNotCached(t *testing.T) {
	g := newGenerationTest(t)
	g.fake.set(func() { g.fake.noCommitTsNs = true })
	first, listedTsNs := g.create(7, 100)
	g.publishRoot(first, listedTsNs)

	removal2, rename2 := g.peerRenameOver(8, 200)
	g.peerRenameOver(9, 300)
	g.deliver(removal2)
	g.wantSize("between the two events of the first rename", 300, 1)
	if size := g.cachedSize(); size != -1 {
		t.Fatalf("the cache holds f with size %d from an answer without a version, want no entry", size)
	}
	g.deliver(rename2)
	if size := g.cachedSize(); size != 200 {
		t.Fatalf("the cache holds f with size %d after the first rename's event, want 200", size)
	}
}

// A lookup in a directory that is not cached writes nothing. While the
// directory is being built, its listing may have been taken before the
// filer's answer: the answer waits for the build and is stored over the
// listing's older entry when the build publishes.
func TestLookupAnswerIsKeptOverADirectoryBuildListedBeforeIt(t *testing.T) {
	g := newGenerationTest(t)
	ctx := context.Background()
	first, listedTsNs := g.create(7, 100)

	g.wantSize("in a directory that is not cached", 100, 1)
	if size := g.cachedSize(); size != -1 {
		t.Fatalf("the cache holds f with size %d in a directory that is not cached, want no entry", size)
	}

	// The build lists f, and the peer replaces it before the build completes.
	// The rename's events are in a batch that has not arrived.
	if err := g.wfs.metaCache.BeginDirectoryBuild(ctx, "/"); err != nil {
		t.Fatalf("begin build: %v", err)
	}
	if err := g.wfs.metaCache.InsertEntry(ctx, filer.FromPbEntry("/", first), listedTsNs); err != nil {
		t.Fatalf("list f: %v", err)
	}
	removal2, rename2 := g.peerRenameOver(8, 200)
	g.wantSize("while the directory is being built", 200, 1)
	if size := g.cachedSize(); size != 100 {
		t.Fatalf("the store of the directory being built holds f with size %d, want the listing's 100", size)
	}
	if err := g.wfs.metaCache.CompleteDirectoryBuild(ctx, "/", listedTsNs, nil); err != nil {
		t.Fatalf("complete build: %v", err)
	}
	if !g.wfs.metaCache.IsDirectoryCached("/") {
		t.Fatal("the build did not publish the directory")
	}
	g.wantSize("after the build published a listing taken before the filer's answer", 200, 0)

	g.deliver(removal2)
	g.wantSize("between the two events of the rename", 200, 1)
	g.deliver(rename2)
	g.wantSize("after the rename's event", 200, 0)
}

// The section of f is stale, so a lookup reads through. A refresh of the
// section whose listing was taken before the filer's answer then makes the
// section fresh again: it must not put the listing's older entry at f.
func TestLookupAnswerIsKeptOverASectionRefreshListedBeforeIt(t *testing.T) {
	g := newGenerationTest(t)
	first, listedTsNs := g.create(7, 100)
	g.publishRoot(first, listedTsNs)
	g.staleSection()

	g.peerRenameOver(8, 200)
	taken, release := make(chan struct{}), make(chan struct{})
	g.fake.set(func() { g.fake.listingTaken, g.fake.listingRelease = taken, release })
	refreshed := make(chan error, 1)
	go func() {
		refreshed <- meta_cache.EnsureNameFresh(context.Background(), g.wfs.metaCache, g.wfs, util.FullPath("/"), "f")
	}()
	<-taken // with the second generation in it

	g.peerRenameOver(9, 300)
	g.wantSize("in a stale section", 300, 1)

	close(release)
	if err := <-refreshed; err != nil {
		t.Fatalf("refresh the section: %v", err)
	}
	if !g.wfs.metaCache.IsNameFresh("/f") {
		t.Fatal("the refresh did not make the section fresh")
	}
	g.wantSize("after a refresh listed before the filer's answer", 300, 0)
}

// A file this mount created and has not flushed is in the cache as local
// content no log position describes. The filer's entry at the name, an older
// file, does not replace it.
func TestLookupAnswerDoesNotReplaceAnEntryThisMountHasNotFlushed(t *testing.T) {
	g := newGenerationTest(t)
	first, listedTsNs := g.create(7, 100)
	g.publishRoot(first, listedTsNs)
	g.staleSection()

	placeholder := generationFile("f", 30, 555)
	if err := g.wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", placeholder), 0); err != nil {
		t.Fatalf("insert the placeholder: %v", err)
	}
	g.wantSize("read through in a stale section", 100, 1)
	if size := g.cachedSize(); size != 555 {
		t.Fatalf("the cache holds f with size %d, want this mount's unflushed 555", size)
	}
}
