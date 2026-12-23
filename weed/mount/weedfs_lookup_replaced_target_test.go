//go:build !freebsd

package mount

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// lookupCountingFiler counts the lookups that reach the filer.
type lookupCountingFiler struct {
	*hardLinkFiler
	lookups atomic.Int32
}

func (s *lookupCountingFiler) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	s.lookups.Add(1)
	return s.hardLinkFiler.LookupDirectoryEntry(ctx, r)
}

// The same between the two events when the first arrives while the directory
// is being listed again: the build replays it over the listing and publishes
// the directory without the name.
func TestLookupOfANameAPeerRenameIsReplacingDuringARebuild(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	fake := &lookupCountingFiler{hardLinkFiler: &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}}
	startFakeFiler(t, wfs, fake)
	ctx := context.Background()
	file := func(inode, size uint64) *filer_pb.Entry {
		return &filer_pb.Entry{
			Name:       "f",
			Chunks:     []*filer_pb.FileChunk{linkHandleChunk(inode, 0)},
			Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o644, Uid: 2000, Gid: 20, FileSize: size, Crtime: int64(inode), Mtime: int64(inode), Ctime: int64(inode)},
		}
	}

	// The listing reads f before the rename; the removal of the rename's
	// target is logged after the listing's snapshot and arrives before the
	// build completes.
	fake.mu.Lock()
	first := fake.store(file(7, 100))
	listedTsNs := fake.stamp
	fake.store(file(8, 200))
	fake.stamp++
	targetRemovedTsNs := fake.stamp
	fake.mu.Unlock()

	if err := wfs.metaCache.BeginDirectoryBuild(ctx, "/"); err != nil {
		t.Fatalf("begin build: %v", err)
	}
	if err := wfs.metaCache.InsertEntry(ctx, filer.FromPbEntry("/", first), listedTsNs); err != nil {
		t.Fatalf("list f: %v", err)
	}
	removal := &filer_pb.SubscribeMetadataResponse{
		Directory: "/", TsNs: targetRemovedTsNs,
		EventNotification: &filer_pb.EventNotification{OldEntry: first, DeleteChunks: true},
	}
	if err := wfs.metaCache.ApplyMetadataResponse(ctx, removal, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatalf("apply the removal of the rename's target: %v", err)
	}
	if err := wfs.metaCache.CompleteDirectoryBuild(ctx, "/", listedTsNs, nil); err != nil {
		t.Fatalf("complete build: %v", err)
	}
	wfs.metaCache.WaitForEntryInvalidations()
	if !wfs.metaCache.IsDirectoryCached("/") {
		t.Fatal("the build did not publish the directory")
	}

	header, out := rootCaller(), &fuse.EntryOut{}
	if code := wfs.Lookup(make(chan struct{}), &header, "f", out); code != fuse.OK || out.Attr.Size != 200 {
		t.Fatalf("lookup of f after the rebuild, before the rename's event: %v with size %d, want OK with size 200", code, out.Attr.Size)
	}
	if asked := fake.lookups.Load(); asked != 1 {
		t.Fatalf("the lookup asked the filer %d times, want 1", asked)
	}
}

// A rename over an existing file reaches a subscriber as two events: the
// removal of the file that had the name, then the rename that puts the new
// one there. The filer holds the name the whole time. Between the two events
// the cached directory has no entry at the name, and a lookup that the kernel
// no longer answers itself used to report ENOENT from the cache alone, for as
// long as the second event took to arrive.
//
// The cache still answers for a name that is gone: the filer is asked once
// about a name an event removed, and not again.
func TestLookupOfANameAPeerRenameIsReplacing(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	fake := &lookupCountingFiler{hardLinkFiler: &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}}
	startFakeFiler(t, wfs, fake)

	file := func(name string, inode, size uint64) *filer_pb.Entry {
		return &filer_pb.Entry{
			Name:       name,
			Chunks:     []*filer_pb.FileChunk{linkHandleChunk(inode, 0)},
			Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o644, Uid: 2000, Gid: 20, FileSize: size, Crtime: int64(inode), Mtime: int64(inode), Ctime: int64(inode)},
		}
	}
	apply := func(what string, event *filer_pb.SubscribeMetadataResponse) {
		t.Helper()
		if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
			t.Fatalf("apply %s: %v", what, err)
		}
		wfs.metaCache.WaitForEntryInvalidations()
	}
	// lookup is the kernel's LOOKUP of a name in the root; the node it gets is
	// forgotten again at once, so that the next lookup finds no record of the
	// path, as after the FORGET that follows a dropped kernel lookup.
	lookup := func(name string) (fuse.Status, uint64) {
		t.Helper()
		header, out := rootCaller(), &fuse.EntryOut{}
		code := wfs.Lookup(make(chan struct{}), &header, name, out)
		if code == fuse.OK {
			wfs.Forget(out.NodeId, 1)
		}
		return code, out.Attr.Size
	}
	wantFound := func(when string, size uint64, filerLookups int32) {
		t.Helper()
		before := fake.lookups.Load()
		if code, got := lookup("f"); code != fuse.OK || got != size {
			t.Fatalf("lookup of f %s: %v with size %d, want OK with size %d", when, code, got, size)
		}
		if asked := fake.lookups.Load() - before; asked != filerLookups {
			t.Fatalf("lookup of f %s asked the filer %d times, want %d", when, asked, filerLookups)
		}
	}
	wantGone := func(name, when string, filerLookups int32) {
		t.Helper()
		before := fake.lookups.Load()
		if code, _ := lookup(name); code != fuse.ENOENT {
			t.Fatalf("lookup of %s %s: %v, want ENOENT", name, when, code)
		}
		if asked := fake.lookups.Load() - before; asked != filerLookups {
			t.Fatalf("lookup of %s %s asked the filer %d times, want %d", name, when, asked, filerLookups)
		}
	}

	// The directory is listed and cached with f in it.
	fake.mu.Lock()
	first := fake.store(file("f", 7, 100))
	listedTsNs := fake.stamp
	fake.mu.Unlock()
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", first), listedTsNs); err != nil {
		t.Fatalf("cache f: %v", err)
	}
	wfs.inodeToPath.MarkChildrenCached("/")
	wantFound("in the cached directory", 100, 0)
	wantGone("nosuch", "which the listing did not have", 0)

	// Another mount writes f.tmp and renames it over f. The filer replaces the
	// entry at f with one store write and logs two events.
	fake.mu.Lock()
	tmp := fake.store(file("f.tmp", 8, 200))
	second := fake.store(file("f", 8, 200))
	delete(fake.records, "f.tmp")
	fake.stamp++
	targetRemovedTsNs := fake.stamp
	fake.stamp++
	renamedTsNs := fake.stamp
	fake.mu.Unlock()

	apply("the removal of the rename's target", &filer_pb.SubscribeMetadataResponse{
		Directory: "/", TsNs: targetRemovedTsNs,
		EventNotification: &filer_pb.EventNotification{OldEntry: first, DeleteChunks: true},
	})
	// The rename's own event has not arrived. The filer has f.
	wantFound("between the two events of the rename over it", 200, 1)
	wantFound("between the two events of the rename over it, again", 200, 1)

	apply("the rename", &filer_pb.SubscribeMetadataResponse{
		Directory: "/", TsNs: renamedTsNs,
		EventNotification: &filer_pb.EventNotification{OldEntry: tmp, NewEntry: second, NewParentPath: "/"},
	})
	wantFound("after the rename's event", 200, 0)

	// The name the rename took away is gone from the filer too: it says so
	// once, and the cache answers from then on.
	wantGone("f.tmp", "after the rename moved it", 1)
	wantGone("f.tmp", "after the filer confirmed it gone", 0)

	// So with a name another mount unlinks,
	peerUnlink(t, wfs, fake.hardLinkFiler, "f")
	wantGone("f", "after a peer unlinked it", 1)
	wantGone("f", "after the filer confirmed it gone", 0)

	// each time it does.
	peerCreate(t, wfs, fake.hardLinkFiler, file("f", 9, 300))
	wantFound("after a peer created it again", 300, 0)
	peerUnlink(t, wfs, fake.hardLinkFiler, "f")
	wantGone("f", "after a peer unlinked it again", 1)
	wantGone("f", "after the filer confirmed it gone again", 0)
}
