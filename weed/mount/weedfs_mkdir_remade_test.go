package mount

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// stampingFiler answers each create with the event it stored it with.
type stampingFiler struct {
	*exclusiveCreateFiler
	tsNs atomic.Int64
	// made runs when a create is stored, before its answer goes out.
	made func(p util.FullPath)
}

func (s *stampingFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	resp, err := s.exclusiveCreateFiler.CreateEntry(ctx, r)
	if err == nil && resp.Error == "" {
		resp.MetadataEvent = metadataCreateEvent(r.Directory, r.Entry)
		resp.MetadataEvent.TsNs = s.tsNs.Add(1000)
		if s.made != nil {
			s.made(util.NewFullPath(r.Directory, r.Entry.Name))
		}
	}
	return resp, err
}

// remove takes a name away, as another mount does, and returns the event of it.
func (s *stampingFiler) remove(p util.FullPath) *filer_pb.SubscribeMetadataResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	dir, name := p.DirAndName()
	event := metadataDeleteEvent(dir, name, true)
	if stored := s.entries[p]; stored != nil {
		event.EventNotification.OldEntry = stored
	}
	delete(s.entries, p)
	event.TsNs = s.tsNs.Add(1000)
	return event
}

func mkdirAt(t *testing.T, wfs *WFS, parent uint64, name string) uint64 {
	t.Helper()
	in := &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: parent}, Mode: 0o755}
	out := &fuse.EntryOut{}
	if st := wfs.Mkdir(nil, in, name, out); st != fuse.OK {
		t.Fatalf("mkdir %s = %v", name, st)
	}
	return out.NodeId
}

func lookupAt(wfs *WFS, parent uint64, name string) fuse.Status {
	return wfs.Lookup(nil, &fuse.InHeader{NodeId: parent}, name, &fuse.EntryOut{})
}

// Another mount removes a directory with all it holds, and this one makes it
// anew before it hears of that: the new directory is empty.
func TestMkdirAfterPeerRemovedTheDirectoryStartsEmpty(t *testing.T) {
	fake := &stampingFiler{exclusiveCreateFiler: newExclusiveCreateFiler()}
	wfs, _ := newCreateTestWFS(t)
	startFakeFiler(t, wfs, fake)
	dir := mkdirAt(t, wfs, 1, "dir")
	mkdirAt(t, wfs, dir, "sub")
	late := []*filer_pb.SubscribeMetadataResponse{fake.remove("/dir/sub"), fake.remove("/dir")}

	dir = mkdirAt(t, wfs, 1, "dir")
	if st := lookupAt(wfs, dir, "sub"); st != fuse.ENOENT {
		t.Errorf("sub in the new directory: %v, want ENOENT", st)
	}
	mkdirAt(t, wfs, dir, "sub")
	for _, event := range late {
		if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
			t.Fatal(err)
		}
	}
	if st := lookupAt(wfs, dir, "sub"); st != fuse.OK {
		t.Errorf("sub after the events of the removal: %v", st)
	}
}

// The event of the removal of the earlier directory arrives after this mount
// filled the new one. The parent is not cached and has no record of either.
func TestMkdirOutlivesTheRemovalOfAnEarlierDirectory(t *testing.T) {
	fake := &stampingFiler{exclusiveCreateFiler: newExclusiveCreateFiler()}
	peer, _ := newCreateTestWFS(t)
	startFakeFiler(t, peer, fake)
	wfs, _ := newCreateTestWFS(t)
	startFakeFiler(t, wfs, fake)
	wfs.inodeToPath.UncacheChildren("/")
	mkdirAt(t, peer, 1, "dir")
	late := fake.remove("/dir")

	mkdirAt(t, wfs, mkdirAt(t, wfs, 1, "dir"), "sub")
	if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), late, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatal(err)
	}
	if !wfs.metaCache.IsDirectoryCached("/dir") {
		t.Error("the new directory is not cached")
	}
	if _, _, err := wfs.metaCache.FindEntry(context.Background(), "/dir/sub"); err != nil {
		t.Errorf("sub in the listing: %v", err)
	}
}

// The events of what the directory held before arrive after it was made anew.
func TestMkdirIsNotFilledByEarlierEvents(t *testing.T) {
	fake := &stampingFiler{exclusiveCreateFiler: newExclusiveCreateFiler()}
	peer, _ := newCreateTestWFS(t)
	startFakeFiler(t, peer, fake)
	wfs, _ := newCreateTestWFS(t)
	startFakeFiler(t, wfs, fake)
	mkdirAt(t, peer, mkdirAt(t, peer, 1, "dir"), "sub")
	made := metadataCreateEvent("/dir", fake.stored("/dir/sub"))
	made.TsNs = fake.tsNs.Load()
	fake.remove("/dir/sub")
	fake.remove("/dir")

	dir := mkdirAt(t, wfs, 1, "dir")
	if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), made, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatal(err)
	}
	if st := lookupAt(wfs, dir, "sub"); st != fuse.ENOENT {
		t.Errorf("sub in the new directory: %v, want ENOENT", st)
	}
	if wfs.inodeToPath.ShouldRebuildExpiredDir("/dir", 0) {
		t.Error("a lookup in it lists it, and its parents with it")
	}
}

// Another mount puts a file into the directory as soon as it is there, and its
// event is here before the answer to mkdir.
func TestMkdirKeepsWhatAPeerPutInMeanwhile(t *testing.T) {
	for name, before := range map[string]bool{"first of its name": false, "made before": true} {
		t.Run(name, func(t *testing.T) {
			fake := &stampingFiler{exclusiveCreateFiler: newExclusiveCreateFiler()}
			wfs, _ := newCreateTestWFS(t)
			startFakeFiler(t, wfs, fake)
			if before {
				mkdirAt(t, wfs, 1, "dir")
				fake.remove("/dir")
			}
			fake.made = func(p util.FullPath) {
				if p != "/dir" {
					return
				}
				entry := &filer_pb.Entry{Name: "peer", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Crtime: 1, Mtime: 1, Inode: 77}}
				fake.mu.Lock()
				fake.entries["/dir/peer"] = entry
				fake.mu.Unlock()
				event := metadataCreateEvent("/dir", entry)
				event.TsNs = fake.tsNs.Add(1000)
				if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
					t.Error(err)
				}
			}
			dir := mkdirAt(t, wfs, 1, "dir")
			if st := lookupAt(wfs, dir, "peer"); st != fuse.OK {
				t.Errorf("the peer's file: %v, want OK", st)
			}
		})
	}
}

// The removal of the earlier directory has the kernel drop its listing of the
// one made since, which can list a row the event took out of the cache.
func TestRemovalOfAnEarlierDirectoryDropsTheKernelListingOfTheNewOne(t *testing.T) {
	fake := &stampingFiler{exclusiveCreateFiler: newExclusiveCreateFiler()}
	peer, _ := newCreateTestWFS(t)
	startFakeFiler(t, peer, fake)
	wfs, _ := newCreateTestWFS(t)
	startFakeFiler(t, wfs, fake)
	mkdirAt(t, peer, 1, "dir")
	late := fake.remove("/dir")
	dir := mkdirAt(t, wfs, 1, "dir")

	var mu sync.Mutex
	var notified []uint64
	oldEntry, oldInode := kernelEntryNotify, kernelInodeNotify
	kernelEntryNotify = func(*fuse.Server, uint64, string) fuse.Status { return fuse.OK }
	kernelInodeNotify = func(_ *fuse.Server, inode uint64, _, _ int64) fuse.Status {
		mu.Lock()
		defer mu.Unlock()
		notified = append(notified, inode)
		return fuse.OK
	}
	t.Cleanup(func() { kernelEntryNotify, kernelInodeNotify = oldEntry, oldInode })
	wfs.fuseServer = &fuse.Server{}

	wfs.onEntryInvalidation(meta_cache.EntryInvalidation{
		Path:         "/dir",
		Deleted:      true,
		WasDirectory: true,
		Inode:        late.EventNotification.OldEntry.GetAttributes().GetInode(),
	})
	mu.Lock()
	defer mu.Unlock()
	if !slices.Contains(notified, dir) {
		t.Errorf("kernel listings dropped %v, want the new directory %d among them", notified, dir)
	}
}
