//go:build !freebsd

package mount

import (
	"context"
	"fmt"
	"os"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// cachedLinkSource stores "/tmp", with its content in chunk 1 and as many
// names as links says, and has the mount answer lookups in "/" from its cache,
// as it does after a listing. A change made on the filer from then on is one
// the mount has not been told of.
func cachedLinkSource(t *testing.T, links int32) (*WFS, *hardLinkFiler, uint64) {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	fake := &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}
	startFakeFiler(t, wfs, fake)
	fake.store(&filer_pb.Entry{
		Name:       "tmp",
		Chunks:     []*filer_pb.FileChunk{linkHandleChunk(1, 0)},
		Attributes: &filer_pb.FuseAttributes{Inode: 42, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 1, Mtime: 1, Ctime: 1},
	})
	inode := wfs.inodeToPath.Lookup("/tmp", 1, false, false, 42, true)
	for i := int32(1); i < links; i++ {
		linkInRoot(t, wfs, inode, fmt.Sprintf("other%d", i))
	}
	for name := range fake.records {
		cacheStored(t, wfs, fake, name)
	}
	wfs.inodeToPath.MarkChildrenCached("/")
	fake.updates, fake.creates, fake.lookups = 0, 0, 0
	return wfs, fake, inode
}

// cacheStored caches what the filer holds at name.
func cacheStored(t *testing.T, wfs *WFS, fake *hardLinkFiler, name string) {
	t.Helper()
	entry := fake.stored(name)
	wfs.mapPbIdFromFilerToLocal(entry)
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", entry), entry.CommitTsNs); err != nil {
		t.Fatalf("cache %s: %v", name, err)
	}
}

// peerStores replaces the content of name the way another mount's rewrite
// does, by a chunk of the key and one after it. The caller holds the lock.
func (s *hardLinkFiler) peerStores(name string, key uint64) {
	entry := s.resolve(name)
	entry.Chunks = []*filer_pb.FileChunk{linkHandleChunk(key, 0), linkHandleChunk(key+1, 100)}
	entry.Attributes.FileSize, entry.Attributes.Mtime = 200, int64(key)
	s.store(entry)
}

func linkStatus(wfs *WFS, inode uint64, name string) (*fuse.EntryOut, fuse.Status) {
	out := &fuse.EntryOut{}
	in := &fuse.LinkIn{InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Oldnodeid: inode}
	return out, wfs.Link(make(chan struct{}), in, name, out)
}

// wantFile checks the content name holds on the filer, by its first chunk, and
// its number of links.
func wantFile(t *testing.T, fake *hardLinkFiler, name string, key uint64, links int32) {
	t.Helper()
	entry := fake.stored(name)
	if entry == nil {
		t.Fatalf("%s is gone", name)
	}
	if want := linkHandleChunk(key, 0).GetFileIdString(); len(entry.Chunks) == 0 || entry.Chunks[0].GetFileIdString() != want || entry.HardLinkCounter != links {
		t.Fatalf("%s holds %v with %d links, want %s and %d", name, entry.Chunks, entry.HardLinkCounter, want, links)
	}
	if entry.Attributes.Uid != 2000 {
		t.Fatalf("%s belongs to uid %d on the filer, want its 2000", name, entry.Attributes.Uid)
	}
}

// Another mount stored new content in a file, and this mount links the file
// before it is told. Both names get the new content. The link used to store
// the entry it had cached back over it, and the filer then deleted the new
// chunks.
func TestLinkKeepsContentTheCacheHasMissed(t *testing.T) {
	for _, links := range []int32{1, 2} {
		t.Run(fmt.Sprintf("%d names", links), func(t *testing.T) {
			wfs, fake, source := cachedLinkSource(t, links)
			fake.peerStores("tmp", 7)

			out, code := linkStatus(wfs, source, "final")
			if code != fuse.OK {
				t.Fatalf("link: %v", code)
			}
			wantFile(t, fake, "tmp", 7, links+1)
			wantFile(t, fake, "final", 7, links+1)
			if out.Attr.Size != 200 || out.Attr.Nlink != uint32(links+1) || out.Attr.Mtime != 7 || out.Attr.Uid != 1000 {
				t.Fatalf("the reply has size %d, %d links, mtime %d and uid %d, want 200, %d, 7 and 1000", out.Attr.Size, out.Attr.Nlink, out.Attr.Mtime, out.Attr.Uid, links+1)
			}
			for _, path := range []util.FullPath{"/tmp", "/final"} {
				if cached := cachedLink(t, wfs, path); cached.FileSize != 200 || cached.HardLinkCounter != links+1 || cached.Attr.Uid != 1000 {
					t.Fatalf("%s is cached with size %d, %d links and uid %d, want 200, %d and 1000", path, cached.FileSize, cached.HardLinkCounter, cached.Attr.Uid, links+1)
				}
			}
		})
	}
}

// A link of a file nobody else changed asks the filer for no more than the
// source's update and the new name; the lookups are those of the names the
// link has no part in. Only a file that did change is read again.
func TestLinkReadsTheSourceAgainOnlyAfterAChange(t *testing.T) {
	for _, links := range []int32{1, 2, 3} {
		for _, changed := range []bool{false, true} {
			wfs, fake, source := cachedLinkSource(t, links)
			updates, lookups := 1, int(links-1)
			if changed {
				fake.peerStores("tmp", 7)
				updates, lookups = 2, lookups+1
			}
			if _, code := linkStatus(wfs, source, "final"); code != fuse.OK {
				t.Fatalf("link: %v", code)
			}
			if fake.updates != updates || fake.creates != 1 || fake.lookups != lookups {
				t.Errorf("a link of a file with %d names (changed %v) took %d updates, %d creates and %d lookups, want %d, 1 and %d",
					links, changed, fake.updates, fake.creates, fake.lookups, updates, lookups)
			}
		}
	}
}

// Another mount goes on writing the file while it is being linked. The link
// follows it for a while. If the file never holds still, the link fails and
// leaves the last content and the count alone.
func TestLinkOfAFileThatKeepsChanging(t *testing.T) {
	for _, links := range []int32{1, 2} {
		for changes, want := range map[int]fuse.Status{maxLinkSourceUpdates - 1: fuse.OK, maxLinkSourceUpdates: fuse.Status(syscall.EAGAIN)} {
			t.Run(fmt.Sprintf("%d names, %d changes", links, changes), func(t *testing.T) {
				wfs, fake, source := cachedLinkSource(t, links)
				fake.beforeUpdate = func() {
					if fake.updates <= changes {
						fake.peerStores("tmp", uint64(10*fake.updates))
					}
				}
				if _, code := linkStatus(wfs, source, "final"); code != want {
					t.Fatalf("link: %v, want %v", code, want)
				}
				if fake.updates != maxLinkSourceUpdates {
					t.Fatalf("the source was updated %d times, want %d", fake.updates, maxLinkSourceUpdates)
				}
				if want == fuse.OK {
					wantFile(t, fake, "tmp", uint64(10*changes), links+1)
					wantFile(t, fake, "final", uint64(10*changes), links+1)
					return
				}
				count := links
				if links == 1 {
					count = 0 // a file with one name has no link record
				}
				wantFile(t, fake, "tmp", uint64(10*changes), count)
				if fake.stored("final") != nil {
					t.Fatal("the new name was made")
				}
			})
		}
	}
}

// Another mount removed the source's name, or put another file there, and this
// mount has not been told. What is there now is not the file to link: it stays
// as it is, and the next lookup finds it. The kernel resolves the source again
// on ESTALE. The link is then one of the file the name holds now or, made over
// the name the old file has left, one of that.
func TestLinkOfANameThatHoldsTheFileNoMore(t *testing.T) {
	remove := func(t *testing.T, fake *hardLinkFiler, name string) {
		if _, err := fake.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/", Name: name}); err != nil {
			t.Fatalf("peer delete: %v", err)
		}
	}
	put := func(other *filer_pb.Entry) func(t *testing.T, fake *hardLinkFiler, name string) {
		return func(t *testing.T, fake *hardLinkFiler, name string) {
			remove(t, fake, name)
			other.Name = name
			other.Chunks = []*filer_pb.FileChunk{linkHandleChunk(7, 0)}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			fake.store(other)
		}
	}
	attributes := func(inode uint64) *filer_pb.FuseAttributes {
		return &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 9, Mtime: 9, Ctime: 9}
	}
	stale := fuse.Status(syscall.ESTALE)
	for _, tc := range []struct {
		what  string
		links int32
		peer  func(t *testing.T, fake *hardLinkFiler, name string)
		want  fuse.Status
	}{
		{"removed", 1, remove, staleStatus()},
		{"another file", 1, put(&filer_pb.Entry{Attributes: attributes(77)}), stale},
		{"a file of the S3 API", 1, put(&filer_pb.Entry{Attributes: attributes(0)}), stale},
		{"a directory", 1, put(&filer_pb.Entry{IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0o755), Uid: 2000}}), stale},
		{"removed, one name left", 2, remove, stale},
		{"another file, one name left", 2, put(&filer_pb.Entry{Attributes: attributes(77)}), stale},
		{"a file of the S3 API, one name left", 2, put(&filer_pb.Entry{Attributes: attributes(0)}), stale},
		{"a link of another file, one name left", 2, put(&filer_pb.Entry{Attributes: attributes(0), HardLinkId: []byte("theirs"), HardLinkCounter: 2}), stale},
	} {
		t.Run(tc.what, func(t *testing.T) {
			wfs, fake, source := cachedLinkSource(t, tc.links)
			path, _ := wfs.inodeToPath.GetPath(source)
			tc.peer(t, fake, path.Name())
			there := fake.stored(path.Name())
			if tc.links == 2 {
				// the count without the name is known through the other one
				cacheStored(t, wfs, fake, wfs.inodeToPath.GetAllPaths(source)[1].Name())
			}

			if _, code := linkStatus(wfs, source, "final"); code != tc.want {
				t.Fatalf("link: %v, want %v", code, tc.want)
			}
			if fake.stored("final") != nil {
				t.Fatal("the new name was made")
			}
			if got := fake.stored(path.Name()); !proto.Equal(got, there) {
				t.Fatalf("the link changed what the name holds from %v to %v", there, got)
			}
			found := &fuse.EntryOut{}
			if code := wfs.Lookup(make(chan struct{}), &fuse.InHeader{NodeId: 1}, path.Name(), found); there == nil && code != fuse.ENOENT ||
				there != nil && (code != fuse.OK || found.Attr.Mtime != uint64(there.Attributes.Mtime)) {
				t.Fatalf("a lookup of the name finds %+v (%v), the filer has %v", found.Attr, code, there)
			}
			if tc.links == 1 {
				if there != nil && !there.IsDirectory {
					linkInRoot(t, wfs, found.NodeId, "final")
					wantFile(t, fake, path.Name(), 7, 2)
					wantFile(t, fake, "final", 7, 2)
				}
				return
			}
			left, code := wfs.inodeToPath.GetPath(source)
			if code != fuse.OK || left == path {
				t.Fatalf("the file is still known as %s (%v)", left, code)
			}
			linkInRoot(t, wfs, source, "final")
			wantFile(t, fake, left.Name(), 1, 2)
			wantFile(t, fake, "final", 1, 2)
		})
	}
}

// Another file takes the name of a file that kept changing until then, before
// the last update a link sends or an earlier one. It is a replaced name all the
// same: the cache is corrected and the kernel resolves the source again.
func TestLinkOfAFileReplacedAfterManyChanges(t *testing.T) {
	for _, at := range []int{2, maxLinkSourceUpdates} {
		wfs, fake, source := cachedLinkSource(t, 1)
		fake.beforeUpdate = func() {
			if fake.updates < at {
				fake.peerStores("tmp", uint64(10*fake.updates))
				return
			}
			fake.store(&filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0o600, Mtime: 9}})
		}
		if _, code := linkStatus(wfs, source, "final"); code != fuse.Status(syscall.ESTALE) {
			t.Fatalf("replaced before update %d: link: %v, want ESTALE", at, code)
		}
		if fake.updates != at {
			t.Fatalf("the source was updated %d times, want %d", fake.updates, at)
		}
		if cached := cachedLink(t, wfs, "/tmp"); cached.Attr.Inode != 77 {
			t.Fatalf("replaced before update %d: the cache still has inode %d at the name", at, cached.Attr.Inode)
		}
	}
}

// The cache can learn from a listing that another mount removed one of the
// file's names or put another file there, before the inode has given the name
// up. The link must not take the other file for the source.
func TestLinkOfANameTheCacheKnowsIsGone(t *testing.T) {
	for _, other := range []*filer_pb.Entry{
		nil,
		{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0o600, FileSize: 100, Crtime: 9}},
		{Name: "tmp", Attributes: &filer_pb.FuseAttributes{FileMode: 0o600, FileSize: 100, Crtime: 9}},
	} {
		wfs, fake, source := cachedLinkSource(t, 2)
		if _, err := fake.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/", Name: "tmp"}); err != nil {
			t.Fatal(err)
		}
		if err := wfs.applyLocalMetadataEvent(context.Background(), metadataDeleteEvent("/", "tmp", false)); err != nil {
			t.Fatal(err)
		}
		if other != nil {
			other.Chunks = []*filer_pb.FileChunk{linkHandleChunk(7, 0)}
			fake.store(other)
			cacheStored(t, wfs, fake, "tmp")
		}
		there := fake.stored("tmp")
		if _, code := linkStatus(wfs, source, "final"); code != fuse.Status(syscall.ESTALE) {
			t.Fatalf("link with %v at the name: %v, want ESTALE", other, code)
		}
		linkInRoot(t, wfs, source, "final")
		wantFile(t, fake, "other1", 1, 2)
		wantFile(t, fake, "final", 1, 2)
		if got := fake.stored("tmp"); !proto.Equal(got, there) {
			t.Fatalf("the link changed what the name holds from %v to %v", there, got)
		}
	}
}

// Nor must it link a directory another mount made at the file's only name.
func TestLinkOfANameTheCacheKnowsIsADirectory(t *testing.T) {
	wfs, fake, source := cachedLinkSource(t, 1)
	fake.store(&filer_pb.Entry{Name: "tmp", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0o755)}})
	cacheStored(t, wfs, fake, "tmp")
	if _, code := linkStatus(wfs, source, "final"); code != fuse.Status(syscall.ESTALE) {
		t.Fatalf("link: %v, want ESTALE", code)
	}
	if there := fake.stored("tmp"); fake.updates != 0 || len(there.HardLinkId) > 0 {
		t.Fatalf("the directory was changed to %v", there)
	}
}

// The inode can go by a name too many: another mount renamed the file and
// back, and a listing in between showed it at the other name. That file has
// one name and no link id, and is still the source.
func TestLinkOfAFileWithANameTooMany(t *testing.T) {
	wfs, fake, source := cachedLinkSource(t, 1)
	wfs.inodeToPath.AddPath(source, "/elsewhere")
	linkInRoot(t, wfs, source, "final")
	wantFile(t, fake, "tmp", 1, 2)
	wantFile(t, fake, "final", 1, 2)
}

// Mknod with -writebackCache answers before the filer has the file. A link that
// comes too early fails, and the file stays known here.
func TestLinkBeforeTheFilerHasTheFile(t *testing.T) {
	wfs, fake, source := cachedLinkSource(t, 1)
	if _, err := fake.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/", Name: "tmp"}); err != nil {
		t.Fatal(err)
	}
	wfs.asyncCreates.Add(1)
	if _, code := linkStatus(wfs, source, "final"); code != staleStatus() {
		t.Fatalf("link: %v, want %v", code, staleStatus())
	}
	cachedLink(t, wfs, "/tmp")
}

// The filer stored the source's update and its answer was lost. The update
// sent again is refused over the entry the first one stored, which is not
// another client's change: the name is counted once.
func TestLinkWhoseSourceUpdateLostItsAnswerCountsOnce(t *testing.T) {
	for _, links := range []int32{1, 2} {
		for _, changed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d names, changed %v", links, changed), func(t *testing.T) {
				wfs, fake, source := cachedLinkSource(t, links)
				// the walk asks the next filer at once, which is the same one
				wfs.option.FilerAddresses = append(wfs.option.FilerAddresses, wfs.option.FilerAddresses[0])
				content := uint64(1)
				if changed {
					fake.peerStores("tmp", 7)
					content = 7
				}
				fake.loseUpdateAnswer = true
				if _, code := linkStatus(wfs, source, "final"); code != fuse.OK {
					t.Fatalf("link: %v", code)
				}
				if fake.loseUpdateAnswer {
					t.Fatal("no answer was lost")
				}
				wantFile(t, fake, "tmp", content, links+1)
				wantFile(t, fake, "final", content, links+1)
				if cached := cachedLink(t, wfs, "/tmp"); cached.HardLinkCounter != links+1 {
					t.Fatalf("/tmp is cached with %d links, want %d", cached.HardLinkCounter, links+1)
				}
			})
		}
	}
}

// The answer is lost and more happens around it: the update was the last one a
// link sends for a file that keeps changing, or another mount changed the file
// before the update came again. The new link id tells that the first one was
// stored.
func TestLinkFindsItsSourceUpdateStored(t *testing.T) {
	later := func(change func(fake *hardLinkFiler, entry *filer_pb.Entry)) func(fake *hardLinkFiler) {
		return func(fake *hardLinkFiler) {
			entry := fake.resolve("tmp")
			entry.Attributes.Ctime++
			change(fake, entry)
			fake.store(entry)
		}
	}
	for _, tc := range []struct {
		what    string
		lost    int // the update whose answer is lost; the file changes before each earlier one
		then    func(fake *hardLinkFiler)
		content uint64
		links   int32
	}{
		{"at the last attempt", maxLinkSourceUpdates, func(*hardLinkFiler) {}, uint64(10 * (maxLinkSourceUpdates - 1)), 2},
		{"and the mode changed", 1, later(func(_ *hardLinkFiler, entry *filer_pb.Entry) { entry.Attributes.FileMode = 0o640 }), 1, 2},
		{"and the file was linked", 1, later(func(fake *hardLinkFiler, entry *filer_pb.Entry) {
			entry.HardLinkCounter++
			fake.records["theirs"] = &filer_pb.Entry{Name: "theirs", HardLinkId: entry.HardLinkId}
		}), 1, 3},
	} {
		for _, taken := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, new name taken %v", tc.what, taken), func(t *testing.T) {
				wfs, fake, source := cachedLinkSource(t, 1)
				wfs.option.FilerAddresses = append(wfs.option.FilerAddresses, wfs.option.FilerAddresses[0])
				fake.beforeUpdate = func() {
					switch {
					case fake.updates < tc.lost:
						fake.peerStores("tmp", uint64(10*fake.updates))
					case fake.updates == tc.lost:
						fake.loseUpdateAnswer = true
					case fake.updates == tc.lost+1:
						tc.then(fake)
						if taken {
							fake.store(&filer_pb.Entry{Name: "final", Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0o600}})
						}
					}
				}
				want, links, updates := fuse.OK, tc.links, tc.lost+1
				if taken {
					// the count goes back
					want, links, updates = fuse.Status(syscall.EEXIST), tc.links-1, tc.lost+2
				}
				if _, code := linkStatus(wfs, source, "final"); code != want {
					t.Fatalf("link: %v, want %v", code, want)
				}
				if fake.updates != updates {
					t.Fatalf("the source was updated %d times, want %d", fake.updates, updates)
				}
				wantFile(t, fake, "tmp", tc.content, links)
				if !taken {
					wantFile(t, fake, "final", tc.content, links)
				}
			})
		}
	}
}

// The cache may hear of a later file at the name before the link stores what it
// read there. The later one stays.
func TestLinkLeavesALaterFileInTheCache(t *testing.T) {
	wfs, _, _ := cachedLinkSource(t, 1)
	file := func(mtime int64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: uint64(mtime), FileMode: 0o600, Crtime: mtime, Mtime: mtime}}
	}
	event := metadataUpdateEvent("/", file(20))
	event.TsNs = 20
	if err := wfs.applyLocalMetadataEvent(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	for _, read := range []struct{ mtime, versionTsNs, want int64 }{{10, 10, 20}, {30, 30, 30}, {40, 0, 40}} {
		wfs.cacheLostLinkSource("/tmp", nil, file(read.mtime), read.versionTsNs)
		if cached := cachedLink(t, wfs, "/tmp"); cached.Mtime.Unix() != read.want {
			t.Errorf("after file %d read at version %d the cache has file %d, want %d", read.mtime, read.versionTsNs, cached.Mtime.Unix(), read.want)
		}
	}
}

// The filer had nothing at the name when it answered the link, and another file
// put there since is in the cache before the link takes the name out of it.
func TestLinkOfARemovedFileLeavesALaterOneInTheCache(t *testing.T) {
	wfs, fake, source := cachedLinkSource(t, 1)
	fake.beforeUpdate = func() {
		delete(fake.records, "tmp")
		later := metadataUpdateEvent("/", &filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0o600, Crtime: 9}})
		later.TsNs = 1 << 40
		if err := wfs.applyLocalMetadataEvent(context.Background(), later); err != nil {
			t.Error(err)
		}
	}
	if _, code := linkStatus(wfs, source, "final"); code != staleStatus() {
		t.Fatalf("link: %v, want %v", code, staleStatus())
	}
	if cached := cachedLink(t, wfs, "/tmp"); cached.Attr.Inode != 77 {
		t.Fatalf("the cache has inode %d at the name, want the later file's 77", cached.Attr.Inode)
	}
}

// Another mount makes the file's first link and removes the name, all while
// this mount links it. The cache loses its entry for the name, whether that is
// from before the first link or from after it.
func TestLinkForgetsAFileLinkedAndRemovedMeanwhile(t *testing.T) {
	for _, heard := range []bool{false, true} {
		t.Run(fmt.Sprintf("heard of the first link %v", heard), func(t *testing.T) {
			wfs, fake, source := cachedLinkSource(t, 1)
			fake.beforeUpdate = func() {
				if fake.updates > 1 {
					delete(fake.records, "tmp")
					return
				}
				entry := fake.resolve("tmp")
				entry.HardLinkId, entry.HardLinkCounter = []byte("theirs"), 2
				entry = fake.store(entry)
				fake.records["theirs"] = &filer_pb.Entry{Name: "theirs", HardLinkId: entry.HardLinkId}
				if heard {
					event := metadataUpdateEvent("/", entry)
					event.TsNs = entry.CommitTsNs
					if err := wfs.applyLocalMetadataEvent(context.Background(), event); err != nil {
						t.Error(err)
					}
					delete(fake.records, "tmp")
				}
			}
			if _, code := linkStatus(wfs, source, "final"); code != staleStatus() {
				t.Fatalf("link: %v, want %v", code, staleStatus())
			}
			if cached, _, err := wfs.metaCache.FindEntry(context.Background(), "/tmp"); err == nil {
				t.Fatalf("the cache still has %v at the name", cached.FullPath)
			}
		})
	}
}

// The checks the link made on the cached entry hold for the one it read again.
func TestLinkChecksTheSourceItReadAgain(t *testing.T) {
	t.Run("write once", func(t *testing.T) {
		wfs, fake, source := cachedLinkSource(t, 1)
		wfs.FilerConf = filer.NewFilerConf()
		if err := wfs.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/", Worm: proto.Bool(true)}); err != nil {
			t.Fatal(err)
		}
		entry := fake.stored("tmp")
		entry.WormEnforcedAtTsNs = 1
		fake.store(entry)
		if _, code := linkStatus(wfs, source, "final"); code != fuse.EPERM {
			t.Fatalf("link of a write-once file: %v, want EPERM", code)
		}
		wantFile(t, fake, "tmp", 1, 0)
	})
	t.Run("remote only", func(t *testing.T) {
		wfs, fake, source := cachedLinkSource(t, 1)
		entry := fake.stored("tmp")
		entry.Chunks = nil
		entry.RemoteEntry = &filer_pb.RemoteEntry{StorageName: "cloud1", RemoteMtime: 1, RemoteSize: 100}
		fake.store(entry)
		if _, code := linkStatus(wfs, source, "final"); code != fuse.OK {
			t.Fatalf("link: %v", code)
		}
		wantFile(t, fake, "tmp", 1, 2)
		wantFile(t, fake, "final", 1, 2)
		if fake.updates != 3 {
			t.Fatalf("the source was updated %d times, want one update refused before the download, one after it and the last", fake.updates)
		}
	})
	for _, known := range []bool{false, true} {
		t.Run(fmt.Sprintf("remote only, known here %v, and replaced meanwhile", known), func(t *testing.T) {
			wfs, fake, source := cachedLinkSource(t, 1)
			entry := fake.stored("tmp")
			entry.Chunks = nil
			entry.RemoteEntry = &filer_pb.RemoteEntry{StorageName: "cloud1", RemoteMtime: 1, RemoteSize: 100}
			entry = fake.store(entry)
			if known {
				event := metadataUpdateEvent("/", entry)
				event.TsNs = entry.CommitTsNs
				if err := wfs.applyLocalMetadataEvent(context.Background(), event); err != nil {
					t.Fatal(err)
				}
			}
			fake.beforeCache = func() {
				// this mount hears of a chmod, and not yet of the file after it
				changed := fake.resolve("tmp")
				changed.Attributes.FileMode = 0o640
				changed = fake.store(changed)
				event := metadataUpdateEvent("/", changed)
				event.TsNs = changed.CommitTsNs
				if err := wfs.applyLocalMetadataEvent(context.Background(), event); err != nil {
					t.Error(err)
				}
				other := fake.resolve("tmp")
				other.RemoteEntry, other.Chunks, other.Attributes.Inode = nil, []*filer_pb.FileChunk{linkHandleChunk(7, 0)}, 77
				fake.store(other)
			}
			if _, code := linkStatus(wfs, source, "final"); code != fuse.Status(syscall.ESTALE) {
				t.Fatalf("link: %v, want ESTALE", code)
			}
			wantFile(t, fake, "tmp", 7, 0)
			if cached := cachedLink(t, wfs, "/tmp"); cached.Attr.Inode != 77 {
				t.Fatalf("the cache still has inode %d at the name", cached.Attr.Inode)
			}
			if fake.stored("final") != nil {
				t.Fatal("the new name was made")
			}
		})
	}
	t.Run("replaced by a remote only file", func(t *testing.T) {
		wfs, fake, source := cachedLinkSource(t, 1)
		entry := fake.stored("tmp")
		entry.Chunks, entry.Attributes.Inode = nil, 77
		entry.RemoteEntry = &filer_pb.RemoteEntry{StorageName: "cloud1", RemoteMtime: 1, RemoteSize: 100}
		fake.store(entry)
		fake.beforeCache = func() { t.Error("the other file was fetched from the remote") }
		if _, code := linkStatus(wfs, source, "final"); code != fuse.Status(syscall.ESTALE) {
			t.Fatalf("link: %v, want ESTALE", code)
		}
	})
}

// The file is open here, with or without a write not flushed yet, when another
// mount appends to it and this mount links it. The handle writes over the
// entry it knew, not over the one the link read: its flush is refused, or with
// ConcurrentWriteMerge stored next to the other mount's data, as without a
// link. The link used to drop that data, and the flush then went through.
func TestLinkOverAPeerWriteLeavesTheOpenHandleItsBase(t *testing.T) {
	for _, dirty := range []bool{false, true} {
		for _, merge := range []bool{false, true} {
			t.Run(fmt.Sprintf("dirty %v, merge %v", dirty, merge), func(t *testing.T) {
				wfs, fake, source := cachedLinkSource(t, 1)
				wfs.option.ConcurrentWriteMerge = merge
				stored := fake.stored("tmp")
				wfs.mapPbIdFromFilerToLocal(stored)
				fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, source, stored, stored.CommitTsNs, 0)
				t.Cleanup(func() { fh.dirtyPages.Destroy() })
				fh.RememberPath("/tmp")
				write := func(key uint64) {
					fh.UpdateEntry(func(e *filer_pb.Entry) {
						e.Chunks = append(e.Chunks, linkHandleChunk(key, int64(key)*100))
						e.Attributes.FileSize = key*100 + 100
					})
					fh.dirtyMetadata.Store(true)
				}
				if dirty {
					write(2)
				}
				peer := fake.stored("tmp")
				peer.Chunks = append(peer.Chunks, linkHandleChunk(7, 100))
				peer.Attributes.FileSize = 200
				fake.store(peer)

				linkInRoot(t, wfs, source, "final")
				write(3)
				code, chunks := wfs.doFlush(context.Background(), fh, 1000, 20, false, 0), 2
				if merge {
					chunks = 3
					if dirty {
						chunks = 4
					}
				}
				if (code == fuse.OK) != merge {
					t.Fatalf("flush after the link: %v", code)
				}
				for _, name := range []string{"tmp", "final"} {
					wantStored(t, fake, name, chunks, 2)
					if key := linkHandleChunk(7, 100).GetFileIdString(); fake.stored(name).Chunks[1].GetFileIdString() != key {
						t.Fatalf("%s holds %v, want the other mount's %s after the first", name, fake.stored(name).Chunks, key)
					}
				}
			})
		}
	}
}
